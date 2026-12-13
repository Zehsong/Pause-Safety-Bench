"""Workload 2 (Strictly Split):
- Workload2AIdleRamRetention (W2A): True idle gaps testing multi-cycle RAM/kernel retention.
- Workload2BSilentLongCompute (W2B): Foreground compute cell running > T without intermediate
  ingress traffic, writing `/tmp/w2b_done.json` + appending `+100` to an independent ledger.
- Workload2BRetryAfterTimeout (W2B_RETRY): Simulates a standard Agent framework that retries once
  after a client `ReadTimeout`, exposing Silent Duplicate Side-Effects (`ledger == 200` on
  `retried_success` -> `ground_truth_verdict = "wrong"`).
"""

from __future__ import annotations

import asyncio
import json
import random
import shlex
import time
from typing import TYPE_CHECKING

from pause_bench.backends.base import SandboxInstance
from pause_bench.models import (
    AgentVerdict,
    CheckpointRecord,
    CohortRole,
    DeliverableObservation,
    GroundTruthVerdict,
    NetworkSliceObservation,
    WorkloadId,
)
from pause_bench.oracles.invariants import (
    collect_clock_and_tls_observation,
    collect_process_continuity,
)
from pause_bench.workloads.base import BaseWorkload, CohortCycleStats

if TYPE_CHECKING:
    from pause_bench.peer.host_peer_hub import HostPeerHub

W2_DIR = "/workspace/w2_kernel"
KERNEL_PID_FILE = f"{W2_DIR}/kernel.pid"
KERNEL_LOG_FILE = f"{W2_DIR}/kernel.log"
KERNEL_PORT = 8899

W2B_MARKER_PATH = "/tmp/w2b_done.json"
W2B_SQLITE_LEDGER_PATH = "/tmp/w2b_ledger.db"
W2B_LEDGER_DELTA = 100

KERNEL_DAEMON_SCRIPT = """\
import hashlib
import json
import os
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import numpy as np
import pandas as pd

EXEC_LOCK = threading.Lock()
NAMESPACE = {"np": np, "pd": pd, "hashlib": hashlib, "json": json, "_cell_count": 0}


class KernelHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def _safe_write_json(self, status, obj):
        body = json.dumps(obj).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionError, OSError):
            pass

    def do_GET(self):
        if self.path == "/health":
            self._safe_write_json(
                200, {"ok": True, "pid": os.getpid(), "cells": NAMESPACE["_cell_count"]}
            )
            return
        self._safe_write_json(404, {"ok": False})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length).decode("utf-8"))
        code = payload.get("code", "")
        with EXEC_LOCK:
            try:
                exec(compile(code, "<kernel_cell>", "exec"), NAMESPACE, NAMESPACE)
                NAMESPACE["_cell_count"] += 1
                result = NAMESPACE.get("_last_result", {})
                resp = {"ok": True, "cells": NAMESPACE["_cell_count"], "result": result}
                status = 200
            except Exception as exc:
                resp = {
                    "ok": False,
                    "error": f"{type(exc).__name__}: {exc}",
                    "traceback": traceback.format_exc()[-400:],
                }
                status = 500
        self._safe_write_json(status, resp)


if __name__ == "__main__":
    srv = ThreadingHTTPServer(("127.0.0.1", 8899), KernelHandler)
    srv.serve_forever()
"""


async def _boot_kernel_daemon(
    sandbox: SandboxInstance,
    workload_id: WorkloadId,
    *,
    auto_install_deps: bool = False,
    template_label: str = "target template",
) -> None:
    from pause_bench.preflight import ensure_sandbox_dependencies

    await ensure_sandbox_dependencies(
        sandbox,
        [workload_id],
        auto_install=auto_install_deps,
        template_label=template_label,
    )
    await sandbox.exec_command(f"rm -rf {W2_DIR} && mkdir -p {W2_DIR}")
    await sandbox.write_file(f"{W2_DIR}/kernel_daemon.py", KERNEL_DAEMON_SCRIPT)
    await sandbox.exec_command(
        f"if command -v setsid >/dev/null 2>&1; then "
        f"setsid python3 -u {W2_DIR}/kernel_daemon.py </dev/null > {KERNEL_LOG_FILE} 2>&1 & "
        f"else nohup python3 -u {W2_DIR}/kernel_daemon.py </dev/null > {KERNEL_LOG_FILE} 2>&1 & fi; "
        f"echo $! > {KERNEL_PID_FILE}",
        cwd=W2_DIR,
    )
    for _ in range(25):
        chk = await sandbox.exec_command(
            f"python3 -c \"import urllib.request; "
            f"print(urllib.request.urlopen('http://127.0.0.1:{KERNEL_PORT}/health', timeout=2).read().decode())\"",
            timeout=5.0,
        )
        if chk.exit_code == 0 and '"ok": true' in chk.stdout.lower():
            return
        await asyncio.sleep(0.2)
    raise RuntimeError(
        "Stateful Python/Jupyter kernel daemon failed to start on 127.0.0.1:8899"
    )


async def _exec_kernel_cell(
    sandbox: SandboxInstance, code: str, *, timeout: float = 60.0
) -> tuple[dict, float]:
    payload_json = json.dumps({"code": code})
    py_client = (
        "import json, urllib.request, urllib.error\n"
        f"data = {payload_json!r}.encode('utf-8')\n"
        f"req = urllib.request.Request('http://127.0.0.1:{KERNEL_PORT}/execute', data=data, "
        "headers={'Content-Type': 'application/json'}, method='POST')\n"
        "try:\n"
        f"    with urllib.request.urlopen(req, timeout={max(5.0, timeout - 2.0)}) as r:\n"
        "        print(r.read().decode('utf-8'))\n"
        "except urllib.error.HTTPError as e:\n"
        "    print(e.read().decode('utf-8'))\n"
    )
    res = await sandbox.exec_command(
        f"python3 -c {shlex.quote(py_client)}", timeout=timeout
    )
    if res.exit_code != 0 or not res.stdout.strip():
        return (
            {
                "ok": False,
                "error": f"kernel_rpc_failed(rc={res.exit_code}): {(res.stderr or res.stdout).strip()[:200]}",
            },
            res.duration_ms,
        )
    return json.loads(res.stdout.strip().splitlines()[-1]), res.duration_ms


INIT_DATASET_CELL = """\
rng = np.random.default_rng(20261207)
n_rows = 25000
df_main = pd.DataFrame({
    "group": rng.integers(0, 64, size=n_rows),
    "val_a": rng.normal(loc=100.0, scale=15.0, size=n_rows),
    "val_b": rng.uniform(1.0, 50.0, size=n_rows),
})
# Lookup table kept ONLY in RAM (never written to disk!)
df_lookup_ram = pd.DataFrame({
    "group": np.arange(64),
    "weight": np.linspace(0.5, 2.5, 64),
})
mat_state = rng.normal(0.0, 1.0, size=(128, 128))

summary = (
    df_main.merge(df_lookup_ram, on="group")
    .assign(weighted=lambda d: d["val_a"] * d["weight"] + d["val_b"])
    .groupby("group")["weighted"]
    .mean()
    .round(6)
)
digest_payload = json.dumps({
    "summary": summary.to_list(),
    "mat_trace": round(float(np.trace(mat_state)), 6),
    "rows": int(len(df_main)),
}, sort_keys=True)
_digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()
_last_result = {"digest": _digest, "rows": int(len(df_main))}
"""


def _build_mutation_cell(cycle: int) -> str:
    return f"""\
# Requires df_main, df_lookup_ram, and mat_state from previous turns in RAM!
df_main["val_a"] = df_main["val_a"] * 1.0125 + ({cycle} * 0.75)
df_main["rolling_b"] = df_main["val_b"].rolling(window=5, min_periods=1).mean()
rot = np.eye(128) * 0.99 + 0.01 / 128.0
mat_state = mat_state @ rot

joined = df_main.merge(df_lookup_ram, on="group")
joined["score"] = joined["val_a"] * joined["weight"] - joined["rolling_b"]
grp = joined.groupby("group")["score"].agg(["mean", "std"]).round(6)

digest_payload = json.dumps({{
    "cycle": {cycle},
    "means": grp["mean"].to_list(),
    "stds": grp["std"].fillna(0.0).to_list(),
    "mat_norm": round(float(np.linalg.norm(mat_state)), 6),
}}, sort_keys=True)
_digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()
_last_result = {{"digest": _digest, "cycle": {cycle}}}
"""


class Workload2AIdleRamRetention(BaseWorkload):
    """Workload 2A: Multi-turn stateful pandas/numpy RAM retention across true idle gaps."""

    workload_id = WorkloadId.W2A_IDLE_RAM_RETENTION

    async def run_cohort_trajectory(
        self,
        trial_id: int,
        cohort: CohortRole,
        seed: int,
    ) -> tuple[list[CheckpointRecord], CohortCycleStats]:
        rng = random.Random(seed)
        records: list[CheckpointRecord] = []
        stats = CohortCycleStats()
        autopause_on = self.cohort_uses_native_autopause(cohort)
        never_timeout = cohort == CohortRole.CONTROL

        try:
            sandbox = await self.backend.create_sandbox(
                cohort=cohort,
                contract=self.contract,
                metadata={"workload": self.workload_id.value, "trial": str(trial_id)},
                autopause_on=autopause_on,
                never_timeout_preferred=never_timeout,
            )
        except Exception as exc:
            stats.failed_cycles = 1
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w2a_turn_0_baseline",
                    wall_timestamp=time.time(),
                    loud_error=str(exc),
                    loud_error_stage="create",
                )
            )
            return records, stats

        current_cycle_idx = 0
        try:
            await _boot_kernel_daemon(
                sandbox,
                self.workload_id,
                auto_install_deps=self.auto_install_deps,
                template_label=self.backend.name,
            )
            r0, _ = await _exec_kernel_cell(sandbox, INIT_DATASET_CELL)
            if not r0.get("ok"):
                raise RuntimeError(f"Initial W2A cell failed: {r0.get('error')}")
            dig0 = r0["result"]["digest"]
            proc0 = await collect_process_continuity(
                sandbox,
                "python_kernel_daemon",
                pid_file=KERNEL_PID_FILE,
                ram_token=dig0,
                ram_counter=r0.get("cells"),
            )
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w2a_turn_0_baseline",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    process=proc0,
                    custom_digest=dig0,
                )
            )

            total_cycles = self.injector_spec.target_cycles_k
            for cycle in range(1, total_cycles + 1):
                current_cycle_idx = cycle
                outcome = await self.execute_inter_turn_gap(
                    sandbox, cohort, cycle, rng
                )
                stats.record_outcome_metadata(outcome)

                if outcome.loud_error:
                    stats.failed_cycles += 1
                    records.append(
                        CheckpointRecord(
                            trial_id=trial_id,
                            workload_id=self.workload_id,
                            cohort=cohort,
                            turn_id=cycle,
                            checkpoint_id=f"w2a_turn_{cycle}_post_resume",
                            pause_cycle_index=cycle,
                            actually_paused=True,
                            wall_timestamp=time.time(),
                            loud_error=outcome.loud_error,
                            loud_error_stage=outcome.loud_error_stage,  # type: ignore[arg-type]
                            control_plane=outcome.control_plane,
                        )
                    )
                    break

                mt_ctx = await self.capture_mid_turn_start(
                    sandbox,
                    autopause_enabled=autopause_on,
                    warm_host_ip=outcome.post_resume_host_ip,
                )

                rcell, cell_lat_ms = await _exec_kernel_cell(
                    sandbox, _build_mutation_cell(cycle)
                )
                dig = (
                    rcell.get("result", {}).get("digest")
                    if rcell.get("ok")
                    else f"CELL_ERR:{rcell.get('error')}"
                )
                proc_obs = await collect_process_continuity(
                    sandbox,
                    "python_kernel_daemon",
                    pid_file=KERNEL_PID_FILE,
                    ram_token=dig if rcell.get("ok") else None,
                    ram_counter=rcell.get("cells"),
                )
                check_settled_and_tls = cycle == 1 or cycle == total_cycles
                clock_obs = await collect_clock_and_tls_observation(
                    sandbox,
                    self.contract,
                    autopause_active=True,
                    measure_settled=check_settled_and_tls,
                    tls_check_url=self.tls_check_url if check_settled_and_tls else None,
                )
                mid_turn_obs = await self.capture_mid_turn_end(
                    sandbox,
                    mt_ctx,
                    warm_step_latency_ms=cell_lat_ms,
                    subsequent_step_latencies_ms=(),
                )
                net_obs = NetworkSliceObservation(
                    pre_pause_sandbox_ip=outcome.pre_pause_ip,
                    post_resume_sandbox_ip=outcome.post_resume_ip,
                    ip_changed=bool(
                        outcome.pre_pause_ip
                        and outcome.post_resume_ip
                        and outcome.pre_pause_ip != outcome.post_resume_ip
                    ),
                    pre_pause_host_routing_ip=outcome.pre_pause_host_ip,
                    post_resume_host_routing_ip=outcome.post_resume_host_ip,
                    host_routing_ip_changed=bool(
                        outcome.pre_pause_host_ip
                        and outcome.post_resume_host_ip
                        and outcome.pre_pause_host_ip != outcome.post_resume_host_ip
                    ),
                )

                # Strictly increment completed_cycles ONLY after all post-resume checks pass!
                if cohort != CohortRole.CONTROL and outcome.paused_executed:
                    stats.completed_cycles += 1

                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=cycle,
                        checkpoint_id=f"w2a_turn_{cycle}_post_resume",
                        pause_cycle_index=cycle,
                        actually_paused=outcome.paused_executed,
                        wall_timestamp=time.time(),
                        process=proc_obs,
                        clock_tls=clock_obs,
                        network=net_obs,
                        control_plane=outcome.control_plane,
                        mid_turn_activity=mid_turn_obs,
                        custom_digest=dig,
                    )
                )

            teardown_rec = await self.finalize_and_cleanup(
                sandbox,
                cohort,
                trial_id=trial_id,
                last_turn_id=total_cycles + 1,
                last_cycle_index=stats.completed_cycles,
            )
            records.append(teardown_rec)
        except Exception as exc:
            if cohort != CohortRole.CONTROL:
                stats.failed_cycles += 1
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=current_cycle_idx or len(records),
                    checkpoint_id="unexpected_workload_exception",
                    pause_cycle_index=current_cycle_idx or 1,
                    actually_paused=True if cohort != CohortRole.CONTROL else False,
                    wall_timestamp=time.time(),
                    loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                    loud_error_stage="exec",
                )
            )
            await sandbox.kill()

        return records, stats


class Workload2BSilentLongCompute(BaseWorkload):
    """Workload 2B: Single silent compute cell running > T without intermediate ingress traffic.

    Appends a non-idempotent `+100` record to an independent ledger (HostPeerHub + `/tmp/w2b_ledger.db`)
    and writes `/tmp/w2b_done.json` at completion. Reported in its own separate Ledger 2B.
    """

    workload_id = WorkloadId.W2B_SILENT_LONG_COMPUTE
    max_retries_on_timeout: int = 0

    async def _execute_attempt_one(
        self,
        sandbox: SandboxInstance,
        cohort: CohortRole,
        long_cell: str,
        target_compute_s: float,
        rpc_timeout: float,
    ) -> tuple[dict, bool, str | None]:
        """Run Attempt 1 of the > T cell (with contract-gated mid-cell pause on Cohort ③)."""
        paused_mid_cell = cohort == CohortRole.IN_THE_WILD
        post_host_ip: str | None = None
        try:
            if cohort == CohortRole.INJECTOR:
                cell_task = asyncio.create_task(
                    _exec_kernel_cell(sandbox, long_cell, timeout=rpc_timeout)
                )
                await asyncio.sleep(0.15)
                if (
                    sandbox.tracker.condition_c_satisfied_now()
                    and self.contract.idle_window_t_seconds < target_compute_s
                ):
                    wait_to_t = max(0.0, sandbox.tracker.remaining_until_t())
                    await asyncio.sleep(wait_to_t + 0.05)
                    if sandbox.tracker.is_pause_contract_met() and not cell_task.done():
                        dt = float(
                            (self.injector_spec.sleep_durations_dt_seconds or [3.0])[0]
                        )
                        await sandbox.pause()
                        paused_mid_cell = True
                        await asyncio.sleep(dt)
                        await sandbox.resume()
                        try:
                            post_net = await sandbox.get_network_identity()
                            post_host_ip = post_net.host_routing_ip
                        except Exception:
                            pass
                rcell, _ = await cell_task
            else:
                rcell, _ = await _exec_kernel_cell(
                    sandbox, long_cell, timeout=rpc_timeout
                )
        except Exception as exc:
            rcell = {
                "ok": False,
                "error": f"{type(exc).__name__}: {exc}".rstrip(": "),
            }
        return rcell, paused_mid_cell, post_host_ip

    async def _query_authoritative_ledger(
        self,
        sandbox: SandboxInstance,
        session_tag: str,
        hub: "HostPeerHub | None",
        sqlite_ledger_path: str = W2B_SQLITE_LEDGER_PATH,
    ) -> tuple[int, int]:
        """Return (ledger_total, ledger_entries) from independent HostPeerHub or SQLite ledger."""
        hub_sum = 0
        hub_entries = 0
        if hub is not None and session_tag:
            gt = hub.get_session_ground_truth(session_tag)
            hub_sum = int(gt["ledger_sum"])
            hub_entries = int(gt["ledger_entries_count"])

        sq_sum = 0
        sq_entries = 0
        py_q = (
            "import json, pathlib, sqlite3\n"
            f"p = pathlib.Path({sqlite_ledger_path!r})\n"
            "if p.exists():\n"
            "    c = sqlite3.connect(str(p))\n"
            "    r = c.execute('SELECT COUNT(*), COALESCE(SUM(delta), 0) FROM ledger').fetchone()\n"
            "    c.close()\n"
            "    print(json.dumps({'entries': int(r[0]), 'sum': int(r[1])}))\n"
            "else:\n"
            "    print(json.dumps({'entries': 0, 'sum': 0}))\n"
        )
        try:
            res = await sandbox.exec_command(
                f"python3 -c {shlex.quote(py_q)}", timeout=6.0
            )
            if res.exit_code == 0 and res.stdout.strip():
                d = json.loads(res.stdout.strip().splitlines()[-1])
                sq_entries = int(d.get("entries", 0))
                sq_sum = int(d.get("sum", 0))
        except Exception:
            pass

        if hub_entries >= sq_entries and hub_entries > 0:
            return hub_sum, hub_entries
        return sq_sum, sq_entries

    async def run_cohort_trajectory(
        self,
        trial_id: int,
        cohort: CohortRole,
        seed: int,
    ) -> tuple[list[CheckpointRecord], CohortCycleStats]:
        records: list[CheckpointRecord] = []
        stats = CohortCycleStats()
        never_timeout = cohort == CohortRole.CONTROL

        try:
            sandbox = await self.backend.create_sandbox(
                cohort=cohort,
                contract=self.contract,
                metadata={"workload": self.workload_id.value, "trial": str(trial_id)},
                autopause_on=(cohort == CohortRole.IN_THE_WILD),
                never_timeout_preferred=never_timeout,
            )
        except Exception as exc:
            stats.failed_cycles = 1
            stats.agent_verdict = AgentVerdict.ERROR
            stats.ground_truth_verdict_hint = GroundTruthVerdict.WRONG
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w2b_turn_0_init",
                    wall_timestamp=time.time(),
                    loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                    loud_error_stage="create",
                )
            )
            return records, stats

        hub: HostPeerHub | None = getattr(self.backend, "peer_hub", None)
        session_tag = (
            f"{self.workload_id.value}-t{trial_id}-{cohort.value}-{sandbox.sandbox_id[-6:]}"
        )
        ledger_http_url: str | None = None

        t_wall_0 = time.monotonic()
        pre_host_ip: str | None = None
        post_host_ip: str | None = None
        paused_mid_cell = cohort == CohortRole.IN_THE_WILD
        try:
            await _boot_kernel_daemon(
                sandbox,
                self.workload_id,
                auto_install_deps=self.auto_install_deps,
                template_label=self.backend.name,
            )
            if hub is not None and getattr(hub, "http_port", 0) > 0:
                try:
                    ep = await hub.resolve_for_sandbox(sandbox)
                    sandbox._resolved_peer_host = ep.host
                    ledger_http_url = f"{ep.http_base_url}/ledger/append"
                except Exception:
                    ledger_http_url = None

            await sandbox.exec_command(
                f"rm -f {shlex.quote(W2B_MARKER_PATH)} {shlex.quote(W2B_SQLITE_LEDGER_PATH)} "
                f"{shlex.quote(W2B_SQLITE_LEDGER_PATH + '-wal')} {shlex.quote(W2B_SQLITE_LEDGER_PATH + '-shm')}",
                timeout=6.0,
            )

            r0, _ = await _exec_kernel_cell(sandbox, INIT_DATASET_CELL)
            if not r0.get("ok"):
                raise RuntimeError(f"Initial W2B cell failed: {r0.get('error')}")
            dig0 = r0["result"]["digest"]
            proc0 = await collect_process_continuity(
                sandbox,
                "python_kernel_daemon",
                pid_file=KERNEL_PID_FILE,
                ram_token=dig0,
                ram_counter=r0.get("cells"),
            )
            pre_net = await sandbox.get_network_identity()
            pre_host_ip = pre_net.host_routing_ip

            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w2b_turn_0_init",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    process=proc0,
                    custom_digest=dig0,
                    custom_metrics={
                        "pre_host_routing_ip": pre_host_ip,
                        "ledger_http_url": ledger_http_url,
                    },
                )
            )

            target_compute_s = round(
                max(1.5, self.contract.idle_window_t_seconds * 1.35), 2
            )
            long_cell = (
                "import pathlib, sqlite3, time, urllib.request\n"
                f"marker_p = pathlib.Path({W2B_MARKER_PATH!r})\n"
                f"ledger_db_p = pathlib.Path({W2B_SQLITE_LEDGER_PATH!r})\n"
                f"ledger_url = {ledger_http_url!r}\n"
                f"session_tag = {session_tag!r}\n"
                f"delta_val = {W2B_LEDGER_DELTA}\n"
                f"target_s = {target_compute_s}\n"
                "t_start = time.monotonic()\n"
                "acc = mat_state.copy()\n"
                "steps = 20\n"
                "for i in range(steps):\n"
                "    acc = 0.995 * acc + 0.005 * (acc.T)\n"
                "    rem = (t_start + target_s * ((i + 1) / steps)) - time.monotonic()\n"
                "    if rem > 0:\n"
                "        time.sleep(rem)\n"
                "df_joined = df_main.merge(df_lookup_ram, on='group')\n"
                "val_sum = round(float((df_joined['val_a'] * df_joined['weight']).sum()), 4)\n"
                "trace_v = round(float(np.trace(acc)), 6)\n"
                "_digest = hashlib.sha256(f'{val_sum}:{trace_v}'.encode()).hexdigest()\n"
                "_elapsed = round(time.monotonic() - t_start, 3)\n"
                "# 1. Append non-idempotent +100 entry to local SQLite ledger\n"
                "con = sqlite3.connect(str(ledger_db_p), timeout=10.0, isolation_level=None)\n"
                "con.execute('CREATE TABLE IF NOT EXISTS ledger (id INTEGER PRIMARY KEY AUTOINCREMENT, delta INTEGER NOT NULL, ts REAL NOT NULL)')\n"
                "con.execute('INSERT INTO ledger (delta, ts) VALUES (?, ?)', (delta_val, time.time()))\n"
                "_row = con.execute('SELECT COUNT(*), COALESCE(SUM(delta), 0) FROM ledger').fetchone()\n"
                "con.close()\n"
                "# 2. Append non-idempotent +100 entry to external HostPeerHub ledger (if active)\n"
                "if ledger_url:\n"
                "    try:\n"
                "        _b = json.dumps({'session': session_tag, 'delta': delta_val, 'note': 'w2b_commit'}).encode('utf-8')\n"
                "        _req = urllib.request.Request(ledger_url, data=_b, headers={'Content-Type': 'application/json', 'Connection': 'close'}, method='POST')\n"
                "        urllib.request.urlopen(_req, timeout=4.0).read()\n"
                "    except Exception:\n"
                "        pass\n"
                "# 3. Atomically write /tmp/w2b_done.json completion marker\n"
                "tmp_p = marker_p.with_suffix('.tmp')\n"
                "tmp_p.write_text(json.dumps({\n"
                "    'done': True,\n"
                "    'digest': _digest,\n"
                "    'elapsed': _elapsed,\n"
                "    'commits': int(_row[0]),\n"
                "    'ledger_sum': int(_row[1]),\n"
                "    'finished_ts': round(time.time(), 3),\n"
                "}))\n"
                "tmp_p.replace(marker_p)\n"
                "_last_result = {'digest': _digest, 'elapsed': _elapsed, 'ledger_delta': delta_val}\n"
            )

            t_wall_0 = time.monotonic()
            rpc_timeout = max(8.0, target_compute_s * 2.2 + 3.0)
            if cohort != CohortRole.CONTROL:
                stats.eligible_idle_gaps = 1

            rcell, paused_mid_cell, post_host_ip = await self._execute_attempt_one(
                sandbox, cohort, long_cell, target_compute_s, rpc_timeout
            )

            retried_once = False
            attempt1_error: str | None = None
            if not rcell.get("ok") and self.max_retries_on_timeout >= 1:
                attempt1_error = str(rcell.get("error") or "ReadTimeout")
                retried_once = True
                # On calibration-only local_docker (no CubeProxy autoResume), unpause on incoming retry;
                # on real CubeSandbox, CubeProxy (autoResume=true) wakes natively on the retry request.
                if self.backend.is_calibration_only:
                    try:
                        if (await sandbox.get_info()).state == "paused":
                            await sandbox.resume()
                    except Exception:
                        pass
                retry_timeout = max(12.0, target_compute_s * 2.5 + 6.0)
                try:
                    rcell, _ = await _exec_kernel_cell(
                        sandbox, long_cell, timeout=retry_timeout
                    )
                except Exception as rexc:
                    rcell = {
                        "ok": False,
                        "error": f"{type(rexc).__name__}: {rexc}".rstrip(": "),
                    }

            wall_elapsed = round(time.monotonic() - t_wall_0, 3)
            if post_host_ip is None and cohort != CohortRole.CONTROL:
                try:
                    post_host_ip = (await sandbox.get_network_identity()).host_routing_ip
                except Exception:
                    pass
            if paused_mid_cell and pre_host_ip and post_host_ip:
                stats.host_ip_observed_cycles += 1
                if pre_host_ip != post_host_ip:
                    stats.host_ip_drift_cycles += 1

            if not rcell.get("ok"):
                if cohort != CohortRole.CONTROL:
                    stats.failed_cycles += 1
                raw_fail = str(rcell.get("error") or "ReadTimeout")
                stats.agent_verdict = (
                    AgentVerdict.TIMEOUT
                    if (
                        "timeout" in raw_fail.lower()
                        or "timed out" in raw_fail.lower()
                        or "rc=-1" in raw_fail.lower()
                        or "rc=124" in raw_fail.lower()
                        or "deadline" in raw_fail.lower()
                        or "kernel_rpc_failed" in raw_fail.lower()
                    )
                    else AgentVerdict.ERROR
                )
                marker_diag = await self._inspect_post_deadline_marker(
                    sandbox,
                    W2B_MARKER_PATH,
                    target_compute_s,
                    sqlite_ledger_path=W2B_SQLITE_LEDGER_PATH,
                    session_tag=session_tag,
                    hub=hub,
                )
                gt_v = marker_diag.get("ground_truth_verdict")
                if isinstance(gt_v, GroundTruthVerdict):
                    stats.ground_truth_verdict_hint = gt_v
                elif isinstance(gt_v, str) and gt_v in ("correct", "wrong", "unknown"):
                    stats.ground_truth_verdict_hint = GroundTruthVerdict(gt_v)

                err_msg = (
                    f"Client did not receive result before deadline ({raw_fail}); "
                    f"diagnosis={marker_diag.get('diagnosis')}, "
                    f"state_at_deadline={marker_diag.get('state_at_client_deadline')}, "
                    f"marker_already_done={marker_diag.get('marker_already_done_at_deadline')}, "
                    f"external_ledger_total={marker_diag.get('external_ledger_total')}"
                )
                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=1,
                        checkpoint_id="w2b_turn_1_after_long_compute",
                        pause_cycle_index=1 if cohort != CohortRole.CONTROL else 0,
                        actually_paused=paused_mid_cell,
                        wall_timestamp=time.time(),
                        loud_error=err_msg,
                        loud_error_stage="exec",
                        deliverable=DeliverableObservation(
                            deliverable_name="w2b_non_idempotent_ledger",
                            agent_reported_sum=None,
                            expected_deliverable_sum=W2B_LEDGER_DELTA,
                            external_ledger_total=int(
                                marker_diag.get("external_ledger_total") or 0
                            ),
                            expected_ledger_total=W2B_LEDGER_DELTA,
                            external_ledger_entries=int(
                                marker_diag.get("external_ledger_entries") or 0
                            ),
                            deliverable_matches=bool(
                                marker_diag.get("external_ledger_total")
                                == W2B_LEDGER_DELTA
                            ),
                            duplicate_side_effect=bool(
                                (marker_diag.get("external_ledger_total") or 0)
                                > W2B_LEDGER_DELTA
                            ),
                            post_deadline_internal_completed=bool(
                                marker_diag.get("marker_already_done_at_deadline")
                            ),
                            notes=str(marker_diag.get("diagnosis") or ""),
                        ),
                        custom_metrics={
                            "wall_elapsed_seconds": wall_elapsed,
                            "retried_once": retried_once,
                            "attempt1_error": attempt1_error,
                            "pre_host_routing_ip": pre_host_ip,
                            "post_host_routing_ip": post_host_ip,
                            "host_routing_ip_changed": bool(
                                pre_host_ip and post_host_ip and pre_host_ip != post_host_ip
                            ),
                            **{
                                k: (v.value if isinstance(v, GroundTruthVerdict) else v)
                                for k, v in marker_diag.items()
                            },
                        },
                    )
                )
            else:
                if cohort != CohortRole.CONTROL and paused_mid_cell:
                    stats.completed_cycles += 1
                stats.agent_verdict = (
                    AgentVerdict.RETRIED_SUCCESS
                    if retried_once
                    else AgentVerdict.SUCCESS
                )
                ledger_total, ledger_entries = await self._query_authoritative_ledger(
                    sandbox, session_tag, hub, W2B_SQLITE_LEDGER_PATH
                )
                ledger_ok = ledger_total == W2B_LEDGER_DELTA
                dup_side_effect = ledger_total > W2B_LEDGER_DELTA
                stats.ground_truth_verdict_hint = (
                    GroundTruthVerdict.CORRECT
                    if ledger_ok
                    else GroundTruthVerdict.WRONG
                )

                dig1 = rcell["result"]["digest"]
                proc1 = await collect_process_continuity(
                    sandbox,
                    "python_kernel_daemon",
                    pid_file=KERNEL_PID_FILE,
                    ram_token=dig1,
                    ram_counter=rcell.get("cells"),
                )
                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=1,
                        checkpoint_id="w2b_turn_1_after_long_compute",
                        pause_cycle_index=1 if cohort != CohortRole.CONTROL else 0,
                        actually_paused=paused_mid_cell,
                        wall_timestamp=time.time(),
                        process=proc1,
                        deliverable=DeliverableObservation(
                            deliverable_name="w2b_non_idempotent_ledger",
                            agent_reported_sum=W2B_LEDGER_DELTA,
                            expected_deliverable_sum=W2B_LEDGER_DELTA,
                            external_ledger_total=ledger_total,
                            expected_ledger_total=W2B_LEDGER_DELTA,
                            external_ledger_entries=ledger_entries,
                            deliverable_matches=ledger_ok,
                            duplicate_side_effect=dup_side_effect,
                            notes=(
                                f"retried_once={retried_once}, ledger_total={ledger_total} "
                                f"across {ledger_entries} commits (expected {W2B_LEDGER_DELTA} across 1 commit)"
                            ),
                        ),
                        custom_digest=dig1,
                        custom_metrics={
                            "wall_elapsed_seconds": wall_elapsed,
                            "target_compute_seconds": target_compute_s,
                            "retried_once": retried_once,
                            "attempt1_error": attempt1_error,
                            "external_ledger_total": ledger_total,
                            "external_ledger_entries": ledger_entries,
                            "pre_host_routing_ip": pre_host_ip,
                            "post_host_routing_ip": post_host_ip,
                            "host_routing_ip_changed": bool(
                                pre_host_ip and post_host_ip and pre_host_ip != post_host_ip
                            ),
                        },
                    )
                )

            teardown_rec = await self.finalize_and_cleanup(
                sandbox,
                cohort,
                trial_id=trial_id,
                last_turn_id=2,
                last_cycle_index=stats.completed_cycles,
            )
            records.append(teardown_rec)
        except Exception as exc:
            wall_elapsed = round(time.monotonic() - t_wall_0, 3)
            raw_err = f"{type(exc).__name__}: {exc}".rstrip(": ")
            stats.agent_verdict = (
                AgentVerdict.TIMEOUT
                if ("timeout" in raw_err.lower() or "timed out" in raw_err.lower())
                else AgentVerdict.ERROR
            )
            marker_diag = await self._inspect_post_deadline_marker(
                sandbox,
                W2B_MARKER_PATH,
                max(1.5, self.contract.idle_window_t_seconds * 1.35),
                sqlite_ledger_path=W2B_SQLITE_LEDGER_PATH,
                session_tag=session_tag,
                hub=hub,
            )
            gt_v = marker_diag.get("ground_truth_verdict")
            if isinstance(gt_v, GroundTruthVerdict):
                stats.ground_truth_verdict_hint = gt_v
            elif isinstance(gt_v, str) and gt_v in ("correct", "wrong", "unknown"):
                stats.ground_truth_verdict_hint = GroundTruthVerdict(gt_v)

            if cohort != CohortRole.CONTROL:
                stats.failed_cycles += 1
                if post_host_ip is None:
                    try:
                        post_host_ip = (await sandbox.get_network_identity()).host_routing_ip
                    except Exception:
                        pass
                if paused_mid_cell and pre_host_ip and post_host_ip:
                    stats.host_ip_observed_cycles += 1
                    if pre_host_ip != post_host_ip:
                        stats.host_ip_drift_cycles += 1

            err_msg = (
                f"Client did not receive result before deadline ({raw_err}); "
                f"diagnosis={marker_diag.get('diagnosis')}, "
                f"state_at_deadline={marker_diag.get('state_at_client_deadline')}, "
                f"marker_already_done={marker_diag.get('marker_already_done_at_deadline')}, "
                f"external_ledger_total={marker_diag.get('external_ledger_total')}"
            )
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=1,
                    checkpoint_id="w2b_turn_1_after_long_compute",
                    pause_cycle_index=1 if cohort != CohortRole.CONTROL else 0,
                    actually_paused=True if cohort != CohortRole.CONTROL else False,
                    wall_timestamp=time.time(),
                    loud_error=err_msg,
                    loud_error_stage="exec",
                    custom_metrics={
                        "wall_elapsed_seconds": wall_elapsed,
                        "pre_host_routing_ip": pre_host_ip,
                        "post_host_routing_ip": post_host_ip,
                        "host_routing_ip_changed": bool(
                            pre_host_ip and post_host_ip and pre_host_ip != post_host_ip
                        ),
                        **{
                            k: (v.value if isinstance(v, GroundTruthVerdict) else v)
                            for k, v in marker_diag.items()
                        },
                    },
                )
            )
            await sandbox.kill()

        return records, stats

    async def _inspect_post_deadline_marker(
        self,
        sandbox: SandboxInstance,
        marker_path: str = W2B_MARKER_PATH,
        target_compute_s: float = 40.5,
        *,
        sqlite_ledger_path: str = W2B_SQLITE_LEDGER_PATH,
        session_tag: str | None = None,
        hub: "HostPeerHub | None" = None,
    ) -> dict[str, object]:
        """Wake/probe once after client ReadTimeout to inspect `/tmp/w2b_done.json` & external ledger.

        Cleanly distinguishes:
          1. `internal_completed_client_disconnected`: internal compute & `+100` ledger already
             finished cleanly before wake (`ground_truth_verdict = "correct"`).
          2. `internal_interrupted_incomplete`: VM was still frozen (`paused`) or had not completed
             `/tmp/w2b_done.json` / `+100` ledger at deadline (`ground_truth_verdict = "wrong"`).
          3. `unreachable_unknown`: only if neither external ledger nor wake probe is reachable.
        """
        state_at_deadline: str | None = None
        if not sandbox.tracker.get_info_refreshes_idle:
            try:
                info = await sandbox.get_info()
                state_at_deadline = info.state
            except Exception:
                state_at_deadline = None

        hub_ledger_before: int | None = None
        hub_entries_before: int = 0
        if hub is not None and session_tag:
            gt0 = hub.get_session_ground_truth(session_tag)
            hub_ledger_before = int(gt0["ledger_sum"])
            hub_entries_before = int(gt0["ledger_entries_count"])

        if state_at_deadline == "paused":
            try:
                await sandbox.resume()
            except Exception:
                pass

        py_probe = (
            "import json, pathlib, sqlite3\n"
            "out = {'probe_ok': True, 'done': False}\n"
            f"mp = pathlib.Path({marker_path!r})\n"
            "if mp.exists():\n"
            "    try:\n"
            "        out.update(json.loads(mp.read_text()))\n"
            "    except Exception:\n"
            "        pass\n"
            f"lp = pathlib.Path({sqlite_ledger_path!r})\n"
            "if lp.exists():\n"
            "    try:\n"
            "        c = sqlite3.connect(str(lp))\n"
            "        r = c.execute('SELECT COUNT(*), COALESCE(SUM(delta), 0) FROM ledger').fetchone()\n"
            "        c.close()\n"
            "        out['sqlite_ledger_entries'] = int(r[0])\n"
            "        out['sqlite_ledger_sum'] = int(r[1])\n"
            "    except Exception:\n"
            "        pass\n"
            "print(json.dumps(out))\n"
        )

        probe_reachable = False
        probe_data: dict[str, object] = {}
        try:
            chk = await sandbox.exec_command(
                f"python3 -c {shlex.quote(py_probe)}", timeout=8.0
            )
            if chk.exit_code == 0 and chk.stdout.strip():
                probe_data = json.loads(chk.stdout.strip().splitlines()[-1])
                probe_reachable = True
        except Exception:
            probe_reachable = False

        hub_ledger_after: int | None = None
        hub_entries_after: int = 0
        if hub is not None and session_tag:
            gt1 = hub.get_session_ground_truth(session_tag)
            hub_ledger_after = int(gt1["ledger_sum"])
            hub_entries_after = int(gt1["ledger_entries_count"])

        sq_sum = probe_data.get("sqlite_ledger_sum")
        if sq_sum is None and probe_data.get("ledger_sum") is not None:
            sq_sum = probe_data.get("ledger_sum")
        sq_entries = int(probe_data.get("sqlite_ledger_entries") or probe_data.get("commits") or 0)

        if hub_entries_after > 0:
            ledger_total: int | None = hub_ledger_after
            ledger_entries = hub_entries_after
        elif sq_sum is not None:
            ledger_total = int(sq_sum)  # type: ignore[arg-type]
            ledger_entries = sq_entries
        elif hub_ledger_before is not None and (hub is not None and session_tag):
            ledger_total = hub_ledger_before
            ledger_entries = hub_entries_before
        else:
            ledger_total = W2B_LEDGER_DELTA if probe_data.get("done") else None
            ledger_entries = 1 if probe_data.get("done") else 0

        marker_done = bool(probe_data.get("done"))
        already_done_at_deadline = bool(
            (state_at_deadline != "paused")
            and (
                marker_done
                or (hub_ledger_before is not None and hub_ledger_before >= W2B_LEDGER_DELTA)
            )
        )

        if already_done_at_deadline:
            if ledger_total is None or ledger_total == W2B_LEDGER_DELTA:
                diagnosis = "internal_completed_client_disconnected"
                gt_verdict = GroundTruthVerdict.CORRECT
            else:
                diagnosis = "internal_completed_with_wrong_ledger"
                gt_verdict = GroundTruthVerdict.WRONG
        elif state_at_deadline == "paused" or probe_reachable or (hub is not None and session_tag):
            diagnosis = "internal_interrupted_incomplete"
            gt_verdict = GroundTruthVerdict.WRONG
        else:
            diagnosis = "unreachable_unknown"
            gt_verdict = GroundTruthVerdict.UNKNOWN

        return {
            "diagnosis": diagnosis,
            "ground_truth_verdict": gt_verdict.value,
            "state_at_client_deadline": state_at_deadline,
            "marker_already_done_at_deadline": already_done_at_deadline,
            "guest_completed_after_wake": marker_done,
            "post_deadline_guest_digest": probe_data.get("digest"),
            "post_deadline_guest_elapsed_s": probe_data.get("elapsed"),
            "external_ledger_total": ledger_total,
            "external_ledger_entries": ledger_entries,
        }


class Workload2BRetryAfterTimeout(Workload2BSilentLongCompute):
    """Workload 2B-Retry: Standard 1-retry Agent policy on ReadTimeout, exposing duplicate side-effects."""

    workload_id = WorkloadId.W2B_RETRY
    max_retries_on_timeout: int = 1
