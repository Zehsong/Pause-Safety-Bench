"""Workload 1 & Workload 1-Rollback:
- Workload1CodingDevServer (w1_coding_devserver): Vibe Coding + FastAPI/SQLite + Live stdout Stream.
- Workload1CheckpointRollback (w1_rollback): Symmetric `create_snapshot -> True-Idle pause/resume ->
  destructive patch + dirty DB write -> rollback -> full state & proxy route audit -> delete_snapshot`.

Runs strictly over independent shell/process channels (e.g., envd :49983) and HTTP port :8000,
never inside a single-threaded Jupyter :49999 repl.
"""

from __future__ import annotations

import asyncio
import json
import random
import time

from pause_bench.backends.base import SandboxInstance, StreamHandle
from pause_bench.models import (
    CheckpointRecord,
    CohortRole,
    WorkloadId,
)
from pause_bench.oracles.invariants import (
    collect_clock_and_tls_observation,
    collect_git_workspace_observation,
    collect_process_continuity,
    collect_sqlite_observation,
    collect_time_sliced_network_observation,
    evaluate_stream_lines,
)
from pause_bench.workloads.base import BaseWorkload, CohortCycleStats

REPO_DIR = "/workspace/w1_repo"
DB_PATH = f"{REPO_DIR}/runtime.db"
PID_FILE = f"{REPO_DIR}/server.pid"
LOG_FILE = f"{REPO_DIR}/server.log"
FASTAPI_PORT = 8000

INITIAL_PRICING_BUGGY = """\
def compute_total_cents(unit_cents: int, qty: int, discount_bp: int = 0) -> int:
    if qty <= 0:
        return 0
    gross = unit_cents * qty
    # Bug: integer floor truncates instead of half-up rounding, and off-by-one on bulk tier
    if qty > 10:
        discount_bp += 500
    discounted = gross * (10000 - discount_bp) // 10000
    return discounted
"""

FIXED_PRICING = """\
def compute_total_cents(unit_cents: int, qty: int, discount_bp: int = 0) -> int:
    if qty <= 0:
        return 0
    gross = unit_cents * qty
    if qty >= 10:
        discount_bp += 500
    numerator = gross * (10000 - discount_bp)
    return (numerator + 5000) // 10000
"""

CORRUPTED_PRICING = """\
def compute_total_cents(unit_cents: int, qty: int, discount_bp: int = 0) -> int:
    # Destructive regression injected after pause to test rollback fidelity
    return -999
"""

INITIAL_TEST_FILE = """\
from pricing import compute_total_cents


def test_basic_no_discount():
    assert compute_total_cents(250, 4, 0) == 1000


def test_bulk_threshold_and_half_up_rounding():
    # At qty == 10, 5% bulk discount applies: 199 * 10 * 0.95 = 1890.5 -> 1891
    assert compute_total_cents(199, 10, 0) == 1891
"""

FASTAPI_APP_CODE = """\
import hashlib
import os
import sqlite3
import sys
import threading
import time
from fastapi import FastAPI
from pydantic import BaseModel
import uvicorn

DB_PATH = os.environ.get("W1_DB_PATH", "/workspace/w1_repo/runtime.db")
app = FastAPI()

_lock = threading.Lock()
_ram_counter = 0
_ram_hash = hashlib.sha256(b"w1-seed-v1").hexdigest()


def _init_db() -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS items ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "sku TEXT NOT NULL, "
        "qty INTEGER NOT NULL"
        ")"
    )
    conn.commit()
    conn.close()


def _stdout_seq_ticker() -> None:
    seq = 1
    while True:
        sys.stdout.write(f"SEQ={seq} ts={time.time():.3f}\\n")
        sys.stdout.flush()
        seq += 1
        time.sleep(0.20)


class ItemIn(BaseModel):
    sku: str
    qty: int


@app.on_event("startup")
def on_startup() -> None:
    _init_db()
    t = threading.Thread(target=_stdout_seq_ticker, daemon=True)
    t.start()


@app.get("/health")
def health():
    return {"ok": True, "pid": os.getpid()}


@app.post("/items")
def add_item(item: ItemIn):
    global _ram_counter, _ram_hash
    with _lock:
        conn = sqlite3.connect(DB_PATH)
        conn.execute("INSERT INTO items (sku, qty) VALUES (?, ?)", (item.sku, item.qty))
        conn.commit()
        conn.close()
        _ram_counter += 1
        _ram_hash = hashlib.sha256(
            f"{_ram_hash}:{item.sku}:{item.qty}:{_ram_counter}".encode("utf-8")
        ).hexdigest()
        return {"ok": True, "ram_counter": _ram_counter, "ram_token": _ram_hash}


@app.get("/state")
def get_state():
    with _lock:
        return {
            "pid": os.getpid(),
            "ram_counter": _ram_counter,
            "ram_token": _ram_hash,
        }


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="warning")
"""


async def _init_w1_repo_and_server(
    sandbox: SandboxInstance,
    workload_id: WorkloadId,
    *,
    auto_install_deps: bool,
    template_label: str,
) -> tuple[StreamHandle, dict]:
    from pause_bench.preflight import ensure_sandbox_dependencies

    await ensure_sandbox_dependencies(
        sandbox,
        [workload_id],
        auto_install=auto_install_deps,
        template_label=template_label,
    )

    await sandbox.exec_command(f"rm -rf {REPO_DIR} && mkdir -p {REPO_DIR}")
    await sandbox.write_file(
        f"{REPO_DIR}/.gitignore",
        "*.db\n*.db-wal\n*.db-shm\n*.log\n*.pid\n__pycache__/\n.pytest_cache/\n",
    )
    await sandbox.write_file(f"{REPO_DIR}/pricing.py", INITIAL_PRICING_BUGGY)
    await sandbox.write_file(f"{REPO_DIR}/test_pricing.py", INITIAL_TEST_FILE)
    await sandbox.write_file(f"{REPO_DIR}/app.py", FASTAPI_APP_CODE)

    init_git = await sandbox.exec_command(
        "git init -q && "
        "git config user.email 'bench@local' && "
        "git config user.name 'PauseBench' && "
        "git add -A && git commit -q -m 'init buggy service'",
        cwd=REPO_DIR,
    )
    if init_git.exit_code != 0:
        raise RuntimeError(f"git init failed: {init_git.stderr[:200]}")

    await sandbox.exec_command(
        f"if command -v setsid >/dev/null 2>&1; then "
        f"setsid python3 -u {REPO_DIR}/app.py </dev/null > {LOG_FILE} 2>&1 & "
        f"else nohup python3 -u {REPO_DIR}/app.py </dev/null > {LOG_FILE} 2>&1 & fi; "
        f"echo $! > {PID_FILE}",
        cwd=REPO_DIR,
    )

    ready = False
    for _ in range(25):
        try:
            hr = await sandbox.http_request("GET", FASTAPI_PORT, "/health", timeout=2.0)
            if hr.status_code == 200:
                ready = True
                break
        except Exception:
            pass
        await asyncio.sleep(0.2)
    if not ready:
        raise RuntimeError("FastAPI dev server on :8000 failed to become ready")

    post0 = await sandbox.http_request(
        "POST", FASTAPI_PORT, "/items", json_body={"sku": "sku-turn-0", "qty": 2}
    )
    if post0.status_code != 200:
        raise RuntimeError(f"POST /items turn 0 HTTP {post0.status_code}")
    state0 = json.loads(post0.text)

    active_stream = await sandbox.start_stream_command(
        f"tail -n 0 -F {LOG_FILE}", name="w1_fastapi_stdout", cwd=REPO_DIR
    )
    return active_stream, state0


class Workload1CodingDevServer(BaseWorkload):
    """Vibe Coding + FastAPI/SQLite + continuous stdout stream differential trajectory."""

    workload_id = WorkloadId.W1_CODING_DEVSERVER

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
                    checkpoint_id="turn_0_baseline",
                    wall_timestamp=time.time(),
                    loud_error=str(exc),
                    loud_error_stage="create",
                )
            )
            return records, stats

        active_stream: StreamHandle | None = None
        current_cycle_paused = False
        current_cycle_idx = 0
        try:
            active_stream, state0 = await _init_w1_repo_and_server(
                sandbox,
                self.workload_id,
                auto_install_deps=self.auto_install_deps,
                template_label=self.backend.name,
            )
            lines0 = await active_stream.wait_for_new_lines(min_count=3, timeout=3.0)
            stream_obs0 = evaluate_stream_lines("w1_fastapi_stdout", lines0)
            sqlite_obs0 = await collect_sqlite_observation(sandbox, DB_PATH)
            git_obs0 = await collect_git_workspace_observation(sandbox, REPO_DIR, run_pytest=True)
            proc_obs0 = await collect_process_continuity(
                sandbox,
                "fastapi_uvicorn",
                pid_file=PID_FILE,
                ram_token=state0.get("ram_token"),
                ram_counter=state0.get("ram_counter"),
            )

            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="turn_0_baseline",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    sqlite=sqlite_obs0,
                    git_workspace=git_obs0,
                    process=proc_obs0,
                    stream=stream_obs0,
                )
            )

            total_cycles = self.injector_spec.target_cycles_k
            for cycle in range(1, total_cycles + 1):
                current_cycle_idx = cycle
                current_cycle_paused = False

                async def _disconnect_old_stream() -> None:
                    nonlocal active_stream
                    if active_stream is not None:
                        await active_stream.close()
                        active_stream = None

                outcome = await self.execute_inter_turn_gap(
                    sandbox,
                    cohort,
                    cycle,
                    rng,
                    preview_wake_port=FASTAPI_PORT,
                    during_pause_hook=_disconnect_old_stream,
                )
                stats.record_outcome_metadata(outcome)
                current_cycle_paused = outcome.paused_executed

                if outcome.loud_error:
                    stats.failed_cycles += 1
                    records.append(
                        CheckpointRecord(
                            trial_id=trial_id,
                            workload_id=self.workload_id,
                            cohort=cohort,
                            turn_id=cycle,
                            checkpoint_id=f"turn_{cycle}_post_resume",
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

                # 1. Symmetric T-clamped post-resume network reachability across all 3 cohorts
                net_obs = await collect_time_sliced_network_observation(
                    sandbox,
                    self.contract,
                    autopause_active=True,
                    pre_pause_ip=outcome.pre_pause_ip,
                    post_resume_ip=outcome.post_resume_ip,
                    pre_pause_host_ip=outcome.pre_pause_host_ip,
                    post_resume_host_ip=outcome.post_resume_host_ip,
                    inbound_port=FASTAPI_PORT,
                    inbound_path="/health",
                )
                # Sample settled skew & real HTTPS/TLS on BOTH Cycle 1 (shortest Δt) and Cycle k (longest Δt)
                check_settled_and_tls = cycle == 1 or cycle == total_cycles
                clock_obs = await collect_clock_and_tls_observation(
                    sandbox,
                    self.contract,
                    autopause_active=True,
                    measure_settled=check_settled_and_tls,
                    tls_check_url=self.tls_check_url if check_settled_and_tls else None,
                )

                # 2. Reconnect fresh stdout stream subscriber after pause
                if active_stream is not None:
                    await active_stream.close()
                active_stream = await sandbox.start_stream_command(
                    f"tail -n 0 -F {LOG_FILE}",
                    name=f"w1_fastapi_stdout_c{cycle}",
                    cwd=REPO_DIR,
                )
                new_lines = await active_stream.wait_for_new_lines(min_count=3, timeout=3.0)
                stream_obs = evaluate_stream_lines(
                    "w1_fastapi_stdout",
                    new_lines,
                    expect_advancing_after_resume=True,
                    is_reconnected_subscriber=True,
                    stream_error=active_stream.error,
                )

                # 3. Deterministic code edit + git commit for this turn
                if cycle == 1:
                    await sandbox.write_file(f"{REPO_DIR}/pricing.py", FIXED_PRICING)
                    commit_msg = "fix bulk discount boundary and half-up rounding"
                else:
                    extra_test = (
                        "from pricing import compute_total_cents\n\n"
                        f"def test_tier_cycle_{cycle}():\n"
                        f"    assert compute_total_cents(100 * {cycle}, 12, 100) == "
                        f"((100 * {cycle} * 12) * (10000 - 600) + 5000) // 10000\n"
                    )
                    await sandbox.write_file(
                        f"{REPO_DIR}/test_cycle_{cycle}.py", extra_test
                    )
                    commit_msg = f"add regression test for cycle {cycle}"

                git_commit_res = await sandbox.exec_command(
                    f"git add -A && git commit -q -m {json.dumps(commit_msg)}",
                    cwd=REPO_DIR,
                )

                # 4. Mutate FastAPI SQLite & in-memory state
                ram_tok: str | None = None
                ram_cnt: int | None = None
                post_item_lat_ms: float | None = None
                try:
                    p_resp = await sandbox.http_request(
                        "POST",
                        FASTAPI_PORT,
                        "/items",
                        json_body={"sku": f"sku-turn-{cycle}", "qty": cycle * 3},
                        timeout=5.0,
                    )
                    post_item_lat_ms = p_resp.latency_ms
                    if p_resp.status_code == 200:
                        st_json = json.loads(p_resp.text)
                        ram_tok = st_json.get("ram_token")
                        ram_cnt = st_json.get("ram_counter")
                except Exception:
                    pass

                sqlite_obs = await collect_sqlite_observation(sandbox, DB_PATH)
                git_obs = await collect_git_workspace_observation(
                    sandbox, REPO_DIR, run_pytest=True
                )
                proc_obs = await collect_process_continuity(
                    sandbox,
                    "fastapi_uvicorn",
                    pid_file=PID_FILE,
                    ram_token=ram_tok,
                    ram_counter=ram_cnt,
                )

                warm_lat = (
                    net_obs.probes[0].inbound_latency_ms
                    if net_obs.probes
                    else None
                )
                sub_lats = [
                    x
                    for x in [post_item_lat_ms, git_commit_res.duration_ms]
                    if x is not None
                ]
                mid_turn_obs = await self.capture_mid_turn_end(
                    sandbox,
                    mt_ctx,
                    warm_step_latency_ms=warm_lat,
                    subsequent_step_latencies_ms=sub_lats,
                )

                # Strictly increment completed_cycles ONLY at end of cycle when actually paused!
                if cohort != CohortRole.CONTROL and current_cycle_paused:
                    stats.completed_cycles += 1

                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=cycle,
                        checkpoint_id=f"turn_{cycle}_post_resume",
                        pause_cycle_index=cycle,
                        actually_paused=current_cycle_paused,
                        wall_timestamp=time.time(),
                        sqlite=sqlite_obs,
                        git_workspace=git_obs,
                        process=proc_obs,
                        stream=stream_obs,
                        clock_tls=clock_obs,
                        network=net_obs,
                        control_plane=outcome.control_plane,
                        mid_turn_activity=mid_turn_obs,
                    )
                )

            if active_stream is not None:
                await active_stream.close()
                active_stream = None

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
            if active_stream is not None:
                await active_stream.close()
            await sandbox.kill()

        return records, stats


class Workload1CheckpointRollback(BaseWorkload):
    """W1-Rollback: Symmetric `create_snapshot(S1) -> True-Idle Pause/Resume -> Bad Edit -> Rollback(S1)`.

    Cohort ① executes the exact same `create_snapshot(S1) -> Bad Edit -> Rollback(S1)` sequence
    WITHOUT an intermediate pause, isolating pause+IP-drift+CoW rollback interactions from baseline rollback.
    """

    workload_id = WorkloadId.W1_ROLLBACK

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
                    checkpoint_id="turn_0_baseline",
                    wall_timestamp=time.time(),
                    loud_error=str(exc),
                    loud_error_stage="create",
                )
            )
            return records, stats

        active_stream: StreamHandle | None = None
        created_snapshots: list[str] = []
        try:
            # --- Turn 0: Baseline buggy service ---
            active_stream, state0 = await _init_w1_repo_and_server(
                sandbox,
                self.workload_id,
                auto_install_deps=self.auto_install_deps,
                template_label=self.backend.name,
            )
            lines0 = await active_stream.wait_for_new_lines(min_count=3, timeout=3.0)
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="turn_0_baseline",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    sqlite=await collect_sqlite_observation(sandbox, DB_PATH),
                    git_workspace=await collect_git_workspace_observation(
                        sandbox, REPO_DIR, run_pytest=True
                    ),
                    process=await collect_process_continuity(
                        sandbox,
                        "fastapi_uvicorn",
                        pid_file=PID_FILE,
                        ram_token=state0.get("ram_token"),
                        ram_counter=state0.get("ram_counter"),
                    ),
                    stream=evaluate_stream_lines("w1_fastapi_stdout", lines0),
                )
            )

            # --- Turn 1: Apply valid fix, mutate SQLite/RAM to 2 items, create Snapshot S1 ---
            await sandbox.write_file(f"{REPO_DIR}/pricing.py", FIXED_PRICING)
            await sandbox.exec_command(
                "git add -A && git commit -q -m 'clean fix before snapshot S1'",
                cwd=REPO_DIR,
            )
            p1 = await sandbox.http_request(
                "POST",
                FASTAPI_PORT,
                "/items",
                json_body={"sku": "sku-s1-clean", "qty": 5},
                timeout=5.0,
            )
            if p1.status_code != 200:
                raise RuntimeError(f"Turn 1 POST /items HTTP {p1.status_code}")
            state1 = json.loads(p1.text)
            ip_s1 = await sandbox.get_network_identity()

            if active_stream is not None:
                await active_stream.close()
                active_stream = None

            try:
                snap_name = f"pb-w1r-t{trial_id}-{cohort.value[:4]}-{int(time.time()) % 100000}"
                snapshot_id = await sandbox.create_snapshot(name=snap_name)
                if snapshot_id:
                    created_snapshots.append(snapshot_id)
            except Exception as exc:
                if cohort != CohortRole.CONTROL:
                    stats.failed_cycles += 1
                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=1,
                        checkpoint_id="turn_1_checkpoint_s1",
                        pause_cycle_index=0,
                        wall_timestamp=time.time(),
                        loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                        loud_error_stage="snapshot",
                    )
                )
                teardown_rec = await self.finalize_and_cleanup(
                    sandbox,
                    cohort,
                    trial_id=trial_id,
                    last_turn_id=4,
                    last_cycle_index=0,
                    snapshot_ids_to_delete=created_snapshots,
                )
                records.append(teardown_rec)
                return records, stats

            s1_sqlite = await collect_sqlite_observation(sandbox, DB_PATH)
            s1_git = await collect_git_workspace_observation(
                sandbox, REPO_DIR, run_pytest=True
            )
            s1_proc = await collect_process_continuity(
                sandbox,
                "fastapi_uvicorn",
                pid_file=PID_FILE,
                ram_token=state1.get("ram_token"),
                ram_counter=state1.get("ram_counter"),
            )
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=1,
                    checkpoint_id="turn_1_checkpoint_s1",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    sqlite=s1_sqlite,
                    git_workspace=s1_git,
                    process=s1_proc,
                    custom_metrics={
                        "snapshot_id": snapshot_id,
                        "s1_guest_ip": ip_s1.guest_internal_ip,
                        "s1_host_ip": ip_s1.host_routing_ip,
                    },
                )
            )

            # --- Inter-Turn Pause Window (Cycle 1: True-Idle Pause -> Resume on ②/③; No Pause on ①) ---
            outcome = await self.execute_inter_turn_gap(
                sandbox,
                cohort,
                1,
                rng,
                preview_wake_port=FASTAPI_PORT,
            )
            stats.record_outcome_metadata(outcome)
            if outcome.loud_error:
                stats.failed_cycles += 1
                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=2,
                        checkpoint_id="turn_2_corrupted_after_pause",
                        pause_cycle_index=1,
                        actually_paused=True,
                        wall_timestamp=time.time(),
                        loud_error=outcome.loud_error,
                        loud_error_stage=outcome.loud_error_stage,  # type: ignore[arg-type]
                        control_plane=outcome.control_plane,
                    )
                )
                teardown_rec = await self.finalize_and_cleanup(
                    sandbox,
                    cohort,
                    trial_id=trial_id,
                    last_turn_id=4,
                    last_cycle_index=0,
                    snapshot_ids_to_delete=created_snapshots,
                )
                records.append(teardown_rec)
                return records, stats

            # --- Turn 2: Inject destructive patch + dirty SQLite row after resume ---
            await sandbox.write_file(f"{REPO_DIR}/pricing.py", CORRUPTED_PRICING)
            await sandbox.write_file(
                f"{REPO_DIR}/bad_refactor.py", "BROKEN_FLAG = True\n"
            )
            await sandbox.exec_command(
                "git add -A && git commit -q -m 'inject bad refactor after resume'",
                cwd=REPO_DIR,
            )
            p2 = await sandbox.http_request(
                "POST",
                FASTAPI_PORT,
                "/items",
                json_body={"sku": "sku-dirty-must-vanish", "qty": 99},
                timeout=5.0,
            )
            state2 = json.loads(p2.text) if p2.status_code == 200 else {}
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=2,
                    checkpoint_id="turn_2_corrupted_after_pause",
                    pause_cycle_index=1,
                    actually_paused=outcome.paused_executed,
                    wall_timestamp=time.time(),
                    sqlite=await collect_sqlite_observation(sandbox, DB_PATH),
                    git_workspace=await collect_git_workspace_observation(
                        sandbox, REPO_DIR, run_pytest=True
                    ),
                    process=await collect_process_continuity(
                        sandbox,
                        "fastapi_uvicorn",
                        pid_file=PID_FILE,
                        ram_token=state2.get("ram_token"),
                        ram_counter=state2.get("ram_counter"),
                    ),
                    control_plane=outcome.control_plane,
                    custom_metrics={
                        "post_pause_host_ip": outcome.post_resume_host_ip,
                    },
                )
            )

            # --- Turn 3: Rollback to Snapshot S1 & verify full restoration + proxy route ---
            try:
                await sandbox.rollback(snapshot_id)
            except Exception as exc:
                if cohort != CohortRole.CONTROL:
                    stats.failed_cycles += 1
                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=3,
                        checkpoint_id="turn_3_post_rollback_verified",
                        pause_cycle_index=1,
                        actually_paused=outcome.paused_executed,
                        wall_timestamp=time.time(),
                        loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                        loud_error_stage="rollback",
                    )
                )
                teardown_rec = await self.finalize_and_cleanup(
                    sandbox,
                    cohort,
                    trial_id=trial_id,
                    last_turn_id=4,
                    last_cycle_index=0,
                    snapshot_ids_to_delete=created_snapshots,
                )
                records.append(teardown_rec)
                return records, stats

            ip_s3 = await sandbox.get_network_identity()
            net_obs3 = await collect_time_sliced_network_observation(
                sandbox,
                self.contract,
                autopause_active=True,
                pre_pause_ip=outcome.post_resume_ip,
                post_resume_ip=ip_s3.guest_internal_ip,
                pre_pause_host_ip=outcome.post_resume_host_ip,
                post_resume_host_ip=ip_s3.host_routing_ip,
                inbound_port=FASTAPI_PORT,
                inbound_path="/health",
            )

            ram_tok3: str | None = None
            ram_cnt3: int | None = None
            try:
                st_resp = await sandbox.http_request(
                    "GET", FASTAPI_PORT, "/state", timeout=5.0
                )
                if st_resp.status_code == 200:
                    st3 = json.loads(st_resp.text)
                    ram_tok3 = st3.get("ram_token")
                    ram_cnt3 = st3.get("ram_counter")
            except Exception:
                pass

            stream_obs3 = None
            if not self.backend.is_calibration_only:
                active_stream = await sandbox.start_stream_command(
                    f"tail -n 0 -F {LOG_FILE}",
                    name="w1r_fastapi_stdout_post_rollback",
                    cwd=REPO_DIR,
                )
                lines3 = await active_stream.wait_for_new_lines(min_count=3, timeout=3.5)
                stream_obs3 = evaluate_stream_lines(
                    "w1_fastapi_stdout",
                    lines3,
                    expect_advancing_after_resume=True,
                    is_reconnected_subscriber=True,
                    stream_error=active_stream.error,
                )
                await active_stream.close()
                active_stream = None

            sqlite_obs3 = await collect_sqlite_observation(sandbox, DB_PATH)
            git_obs3 = await collect_git_workspace_observation(
                sandbox, REPO_DIR, run_pytest=True
            )
            proc_obs3 = await collect_process_continuity(
                sandbox,
                "fastapi_uvicorn",
                pid_file=PID_FILE,
                ram_token=ram_tok3,
                ram_counter=ram_cnt3,
            )

            if cohort != CohortRole.CONTROL and outcome.paused_executed:
                stats.completed_cycles += 1

            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=3,
                    checkpoint_id="turn_3_post_rollback_verified",
                    pause_cycle_index=1,
                    actually_paused=outcome.paused_executed,
                    wall_timestamp=time.time(),
                    sqlite=sqlite_obs3,
                    git_workspace=git_obs3,
                    process=proc_obs3,
                    stream=stream_obs3,
                    network=net_obs3,
                    custom_metrics={
                        "ip_s1_host": ip_s1.host_routing_ip,
                        "ip_s2_host": outcome.post_resume_host_ip,
                        "ip_s3_host": ip_s3.host_routing_ip,
                        "matches_s1_sqlite": sqlite_obs3.logical_sha256 == s1_sqlite.logical_sha256,
                        "matches_s1_git_tree": git_obs3.file_tree_sha256 == s1_git.file_tree_sha256,
                    },
                )
            )

            teardown_rec = await self.finalize_and_cleanup(
                sandbox,
                cohort,
                trial_id=trial_id,
                last_turn_id=4,
                last_cycle_index=stats.completed_cycles,
                snapshot_ids_to_delete=created_snapshots,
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
                    turn_id=len(records),
                    checkpoint_id="unexpected_workload_exception",
                    pause_cycle_index=1,
                    actually_paused=True if cohort != CohortRole.CONTROL else False,
                    wall_timestamp=time.time(),
                    loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                    loud_error_stage="exec",
                )
            )
            if active_stream is not None:
                await active_stream.close()
            for sid in created_snapshots:
                try:
                    await sandbox.delete_snapshot(sid)
                except Exception:
                    pass
            await sandbox.kill()

        return records, stats
