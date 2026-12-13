"""Phase 3 tests: W5 stock `mcp==1.26.0` SDK end-to-end smoke, 5-condition grader, W4 fallback label, and reporting fixes."""

from __future__ import annotations

import asyncio
import os
import pathlib
import signal
import socket
import sys
import threading
import time
from typing import Any

import mcp.types as types
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from pause_bench.backends.base import (
    ExecResult,
    HttpResponseInfo,
    SandboxBackend,
    SandboxInfo,
    SandboxInstance,
    StreamHandle,
)
from pause_bench.contract.tracker import ContractTracker
from pause_bench.models import (
    AgentVerdict,
    CalibrationResult,
    CheckpointRecord,
    CohortRole,
    CohortTrialMetrics,
    ContractSpec,
    DeliverableObservation,
    ExperimentSummary,
    ExternalLongConnObservation,
    GroundTruthVerdict,
    InjectorSpec,
    LongConnChannelResult,
    MidTurnActivityObservation,
    NetworkSliceObservation,
    PeerHubConfig,
    SocketPostResumeVerdict,
    ThinkDelayMode,
    ThinkDelaySpec,
    TrialReport,
    WorkloadId,
)
from pause_bench.oracles.comparator import DifferentialComparator, derive_two_verdicts
from pause_bench.peer.mcp_sdk_server import (
    EXPECTED_W5_EVENT_IDS,
    EXPECTED_W5_TURN_IDS,
    ExternalMcpTruthRecorder,
    McpSdkHostServer,
    get_installed_mcp_version,
    grade_w5_deliverable,
)
from pause_bench.reporting import render_markdown_report, write_experiment_artifacts
from pause_bench.runner import ThreeCohortRunner, compute_aggregates
from pause_bench.workloads.w4_external_longconn import W4_AGENT_DAEMON_CODE


# ---------------------------------------------------------------------------
# 1. Five-Condition W5 Out-of-Band Grader & Independent Client Verdict Tests
# ---------------------------------------------------------------------------


def _make_clean_truth(session_tag: str = "s-test") -> ExternalMcpTruthRecorder:
    rec = ExternalMcpTruthRecorder()
    st = rec.register_session(session_tag, EXPECTED_W5_EVENT_IDS)
    for uri in st.registered_uris:
        rec.record_subscription(session_tag, uri)
    for eid in EXPECTED_W5_EVENT_IDS:
        rec.record_published_event(session_tag, eid, on_standalone_get_stream=True)
    for t in EXPECTED_W5_TURN_IDS:
        rec.record_checkpoint_commit(session_tag, turn=t, mcp_session_id="sid-1")
    return rec


def test_w5_five_condition_grader_and_independent_client_verdict() -> None:
    # Case A: All 5 conditions clean
    rec_clean = _make_clean_truth()
    st_clean = rec_clean.get_or_create("s-test")
    dl_clean = grade_w5_deliverable(
        truth=st_clean,
        sdk_tool_calls_ok=True,
        sdk_tool_calls_succeeded=3,
        mcp_sdk_version="1.26.0",
        negotiated_protocol_version="2025-11-25",
        subscription_accepted=True,
        delivered_at_500ms_event_ids=list(EXPECTED_W5_EVENT_IDS),
        delivered_after_followup_event_ids=list(EXPECTED_W5_EVENT_IDS),
    )
    assert dl_clean.deliverable_matches is True
    assert dl_clean.duplicate_side_effect is False
    assert dl_clean.sdk_tool_calls_ok is True
    assert dl_clean.checkpoints_exact is True
    assert dl_clean.event_order_preserved_at_500ms is True

    # Case B: Duplicate event ID when NO event IDs are missing (Reviewer grading bug fix!)
    with_dup = list(EXPECTED_W5_EVENT_IDS) + ["ev-c2-post"]
    dl_dup_ev = grade_w5_deliverable(
        truth=st_clean,
        sdk_tool_calls_ok=True,
        sdk_tool_calls_succeeded=3,
        mcp_sdk_version="1.26.0",
        negotiated_protocol_version="2025-11-25",
        subscription_accepted=True,
        delivered_at_500ms_event_ids=with_dup,
        delivered_after_followup_event_ids=with_dup,
    )
    assert dl_dup_ev.missing_at_500ms_event_ids == []
    assert dl_dup_ev.duplicate_at_500ms_event_ids == ["ev-c2-post"]
    assert dl_dup_ev.deliverable_matches is False
    assert dl_dup_ev.sdk_tool_calls_ok is True

    # Case C: Unexpected extra event ID
    with_extra = list(EXPECTED_W5_EVENT_IDS) + ["ev-unexpected-99"]
    dl_extra = grade_w5_deliverable(
        truth=st_clean,
        sdk_tool_calls_ok=True,
        sdk_tool_calls_succeeded=3,
        mcp_sdk_version="1.26.0",
        negotiated_protocol_version="2025-11-25",
        subscription_accepted=True,
        delivered_at_500ms_event_ids=with_extra,
        delivered_after_followup_event_ids=with_extra,
    )
    assert dl_extra.unexpected_at_500ms_event_ids == ["ev-unexpected-99"]
    assert dl_extra.deliverable_matches is False

    # Case D: Out-of-order event IDs with zero missing, duplicate, or extra IDs
    reordered = [
        "ev-c1-post",
        "ev-c1-during",
        "ev-c2-during",
        "ev-c2-post",
        "ev-c3-during",
        "ev-c3-post",
    ]
    dl_order = grade_w5_deliverable(
        truth=st_clean,
        sdk_tool_calls_ok=True,
        sdk_tool_calls_succeeded=3,
        mcp_sdk_version="1.26.0",
        negotiated_protocol_version="2025-11-25",
        subscription_accepted=True,
        delivered_at_500ms_event_ids=reordered,
        delivered_after_followup_event_ids=reordered,
    )
    assert dl_order.missing_at_500ms_event_ids == []
    assert dl_order.duplicate_at_500ms_event_ids == []
    assert dl_order.unexpected_at_500ms_event_ids == []
    assert dl_order.event_order_preserved_at_500ms is False
    assert dl_order.deliverable_matches is False

    # Case E: Four external commits ([1, 2, 2, 3]) while 3 SDK tool responses succeeded:
    # sdk_tool_calls_ok MUST stay True and agent_verdict MUST stay SUCCESS while ground truth is WRONG!
    rec_four = _make_clean_truth("s-four")
    rec_four.record_checkpoint_commit("s-four", turn=2, mcp_session_id="sid-1")
    st_four = rec_four.get_or_create("s-four")
    # Sort commits to [1, 2, 3, 2] as recorded chronologically
    dl_four = grade_w5_deliverable(
        truth=st_four,
        sdk_tool_calls_ok=True,
        sdk_tool_calls_succeeded=3,
        mcp_sdk_version="1.26.0",
        negotiated_protocol_version="2025-11-25",
        subscription_accepted=True,
        delivered_at_500ms_event_ids=list(EXPECTED_W5_EVENT_IDS),
        delivered_after_followup_event_ids=list(EXPECTED_W5_EVENT_IDS),
    )
    assert dl_four.sdk_tool_calls_ok is True
    assert dl_four.sdk_tool_calls_succeeded == 3
    assert dl_four.checkpoints_exact is False
    assert dl_four.duplicate_side_effect is True
    assert dl_four.deliverable_matches is False

    ctrl_rec = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W5_UNMODIFIED_MCP_SDK,
        cohort=CohortRole.CONTROL,
        turn_id=3,
        checkpoint_id="w5_turn_3_post_resume",
        pause_cycle_index=3,
        wall_timestamp=time.time(),
        deliverable=dl_clean,
    )
    wild_rec = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W5_UNMODIFIED_MCP_SDK,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=3,
        checkpoint_id="w5_turn_3_post_resume",
        pause_cycle_index=3,
        actually_paused=True,
        wall_timestamp=time.time(),
        deliverable=dl_four,
    )
    comp = DifferentialComparator()
    issues = comp.compare_trial([ctrl_rec, wild_rec])
    assert len(issues) == 1
    assert issues[0].oracle_name == "w5_deliverable_completeness_mismatch"
    av, gtv, scf = derive_two_verdicts([wild_rec], issues)
    assert av == AgentVerdict.SUCCESS
    assert gtv == GroundTruthVerdict.WRONG
    assert scf is True

    # Case F: Late arrival during bounded follow-up (> 500ms) is recorded separately
    at_500 = list(EXPECTED_W5_EVENT_IDS[:-1])
    after_2500 = list(EXPECTED_W5_EVENT_IDS)
    dl_late = grade_w5_deliverable(
        truth=st_clean,
        sdk_tool_calls_ok=True,
        sdk_tool_calls_succeeded=3,
        mcp_sdk_version="1.26.0",
        negotiated_protocol_version="2025-11-25",
        subscription_accepted=True,
        delivered_at_500ms_event_ids=at_500,
        delivered_after_followup_event_ids=after_2500,
    )
    assert dl_late.missing_at_500ms_event_ids == ["ev-c3-post"]
    assert dl_late.late_arrived_after_500ms_event_ids == ["ev-c3-post"]
    assert dl_late.deliverable_matches is False


# ---------------------------------------------------------------------------
# 2. W4 `poll_available_event` Fallback Label & `event_verified` Separation
# ---------------------------------------------------------------------------


def test_w4_poll_available_event_separated_from_verified_reads() -> None:
    # Load McpSseChannel and helpers directly from W4_AGENT_DAEMON_CODE (stopping before global channel setup)
    code_prefix = W4_AGENT_DAEMON_CODE.split("STATE_LOCK = threading.Lock()")[0]
    ns: dict[str, Any] = {}
    env_backup = {
        k: os.environ.get(k)
        for k in (
            "W4_PEER_HOST",
            "W4_PEER_HTTP_PORT",
            "W4_PEER_RESP_PORT",
            "W4_SESSION_TAG",
        )
    }
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    port = srv.getsockname()[1]

    conn_counter = 0
    close_immediately_next = False
    stop_flag = False

    active_conns: list[socket.socket] = []

    def _handle_conn(c: socket.socket, cid: str, close_now: bool) -> None:
        try:
            _ = c.recv(1024)
            hdr = (
                "HTTP/1.1 200 OK\r\n"
                "Content-Type: text/event-stream\r\n"
                "Cache-Control: no-cache\r\n\r\n"
                f'data: {{"method": "notifications/initialized", "params": {{"conn_id": "{cid}"}}}}\n\n'
            ).encode("utf-8")
            c.sendall(hdr)
            if close_now:
                c.close()
            else:
                active_conns.append(c)
        except Exception:
            try:
                c.close()
            except Exception:
                pass

    def _mock_sse_peer() -> None:
        nonlocal conn_counter
        while not stop_flag:
            try:
                srv.settimeout(0.2)
                c, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn_counter += 1
            cid = f"sse-conn-{conn_counter}"
            threading.Thread(
                target=_handle_conn,
                args=(c, cid, close_immediately_next),
                daemon=True,
            ).start()

    peer_thread = threading.Thread(target=_mock_sse_peer, daemon=True)
    peer_thread.start()
    try:
        os.environ["W4_PEER_HOST"] = "127.0.0.1"
        os.environ["W4_PEER_HTTP_PORT"] = str(port)
        os.environ["W4_PEER_RESP_PORT"] = str(port)
        os.environ["W4_SESSION_TAG"] = "unit-w4"
        exec(code_prefix, ns)
        sse_cls = ns["McpSseChannel"]

        # 1. Idle socket with no event sent -> `unverified_idle_poll` & `event_verified == False`
        consumer = sse_cls("mcp_sse_quiet", "quiet")
        first_cid = consumer.connect_fresh()
        assert first_cid == "sse-conn-1"
        idle_res = consumer.poll_available_event(timeout_s=0.05)
        assert idle_res["verdict"] == "unverified_idle_poll"
        assert idle_res["event_verified"] is False
        assert idle_res["same_conn_id"] is True
        assert idle_res["pre_conn_id"] == "sse-conn-1"
        assert idle_res["post_conn_id"] == "sse-conn-1"

        # 2. Early EOF/reset during poll_available_event -> preserves pre_conn_id != post_conn_id!
        if consumer.sock is not None:
            consumer.sock.close()
        close_immediately_next = True
        second_cid = consumer.connect_fresh()
        assert second_cid == "sse-conn-2"
        time.sleep(0.05)
        close_immediately_next = False
        eof_res = consumer.poll_available_event(timeout_s=0.1)
        assert eof_res["pre_conn_id"] == "sse-conn-2"
        assert eof_res["post_conn_id"] == "sse-conn-3"
        assert eof_res["same_conn_id"] is False
        assert eof_res["event_verified"] is False
        assert eof_res["verdict"] == "fast_reset_boundary"
        if consumer.sock is not None:
            consumer.sock.close()
    finally:
        stop_flag = True
        srv.close()
        for k, v in env_backup.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    # 3. Verify DifferentialComparator treats UNVERIFIED_IDLE_POLL as non-bug
    comp = DifferentialComparator()
    rec_ctrl = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
        cohort=CohortRole.CONTROL,
        turn_id=1,
        checkpoint_id="w4_turn_1_post_resume",
        wall_timestamp=time.time(),
    )
    rec_wild = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=1,
        checkpoint_id="w4_turn_1_post_resume",
        pause_cycle_index=1,
        actually_paused=True,
        wall_timestamp=time.time(),
        long_conn=ExternalLongConnObservation(
            channels=[
                LongConnChannelResult(
                    channel_name="mcp_sse_push_while_paused",
                    reused_ok=True,
                    reused_elapsed_ms=120.0,
                    same_conn_id=True,
                    session_preserved=True,
                    event_verified=False,
                    verdict=SocketPostResumeVerdict.UNVERIFIED_IDLE_POLL,
                )
            ]
        ),
    )
    assert comp.compare_trial([rec_ctrl, rec_wild]) == []


# ---------------------------------------------------------------------------
# 3. Reporting Fixes 1 & 2 (Synthetic + Real Frankfurt Stage 2 & Stage 3 Audit)
# ---------------------------------------------------------------------------


def test_reporting_fixes_synthetic_and_frankfurt_n10_records() -> None:
    comp = DifferentialComparator()

    # Synthetic check for Fix 1 (intra-turn Host IP shift on boundary_arrival mid-turn pause)
    # and Fix 2 (session-wide deliverable mismatch on Cycle 3 does NOT mark Cycle 3 failed)
    ctrl_recs = [
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
            cohort=CohortRole.CONTROL,
            turn_id=c,
            checkpoint_id=f"w4_turn_{c}_post_resume",
            pause_cycle_index=c,
            wall_timestamp=time.time(),
            deliverable=(
                DeliverableObservation(
                    deliverable_name="w4_sse_events_and_resp_ledger",
                    agent_reported_sum=1998,
                    expected_deliverable_sum=1998,
                    deliverable_matches=True,
                )
                if c == 3
                else None
            ),
        )
        for c in (1, 2, 3)
    ]
    wild_recs = [
        # Cycle 1: cycle-scoped blackhole + intra-turn IP drift
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
            cohort=CohortRole.IN_THE_WILD,
            turn_id=1,
            checkpoint_id="w4_turn_1_post_resume",
            pause_cycle_index=1,
            actually_paused=True,
            wall_timestamp=time.time(),
            network=NetworkSliceObservation(
                pre_pause_host_routing_ip="192.168.0.4",
                post_resume_host_routing_ip="192.168.0.4",
                host_routing_ip_changed=False,
            ),
            mid_turn_activity=MidTurnActivityObservation(
                autopause_enabled_cohort=True,
                turn_warm_host_ip="192.168.0.4",
                turn_end_host_ip="192.168.0.2",
                confirmed_mid_turn_autopause=True,
                confirmed_lifecycle_triggers=[
                    "host_routing_ip_shifted_mid_turn(192.168.0.4->192.168.0.2)"
                ],
            ),
            long_conn=ExternalLongConnObservation(
                channels=[
                    LongConnChannelResult(
                        channel_name="mcp_sse_quiet",
                        reused_ok=False,
                        reused_elapsed_ms=6200.0,
                        verdict=SocketPostResumeVerdict.SILENT_BLACKHOLE,
                    )
                ]
            ),
        ),
        # Cycle 2: clean cycle, unchanged IP
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
            cohort=CohortRole.IN_THE_WILD,
            turn_id=2,
            checkpoint_id="w4_turn_2_post_resume",
            pause_cycle_index=2,
            actually_paused=True,
            wall_timestamp=time.time(),
            network=NetworkSliceObservation(
                pre_pause_host_routing_ip="192.168.0.2",
                post_resume_host_routing_ip="192.168.0.2",
                host_routing_ip_changed=False,
            ),
        ),
        # Cycle 3: clean transport cycle, unchanged IP, carries session-wide deliverable mismatch
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
            cohort=CohortRole.IN_THE_WILD,
            turn_id=3,
            checkpoint_id="w4_turn_3_post_resume",
            pause_cycle_index=3,
            actually_paused=True,
            wall_timestamp=time.time(),
            network=NetworkSliceObservation(
                pre_pause_host_routing_ip="192.168.0.2",
                post_resume_host_routing_ip="192.168.0.2",
                host_routing_ip_changed=False,
            ),
            deliverable=DeliverableObservation(
                deliverable_name="w4_sse_events_and_resp_ledger",
                agent_reported_sum=1565,
                expected_deliverable_sum=1998,
                deliverable_matches=False,
            ),
        ),
    ]
    all_recs = ctrl_recs + wild_recs
    issues = comp.compare_trial(all_recs)
    tr = TrialReport(
        trial_id=1,
        workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
        backend_name="cubesandbox",
        cohort_metrics={
            CohortRole.IN_THE_WILD: CohortTrialMetrics(
                cohort=CohortRole.IN_THE_WILD,
                eligible_idle_gaps=3,
                pause_cycles_completed=3,
                pause_cycles_failed=0,
            )
        },
        records=all_recs,
        issues=issues,
    )
    aggs = compute_aggregates(
        [tr],
        [WorkloadId.W4_EXTERNAL_LONGCONN],
        [CohortRole.CONTROL, CohortRole.IN_THE_WILD],
    )
    assert len(aggs) == 1
    agg = aggs[0]
    assert agg.failed_trials == 1
    assert agg.silent_correctness_failed_trials == 1
    # Fix 2: Only Cycle 1 had a cycle-scoped failure; Cycle 3's session-wide sum mismatch does NOT inflate failed_pause_cycles!
    assert agg.failed_pause_cycles == 1
    assert agg.total_pause_cycles == 3
    # Fix 1: Cycle 1's intra-turn Host IP shift is counted even though net.pre == net.post!
    assert agg.host_ip_observed_cycles == 3
    assert agg.host_ip_drift_cycles == 1

    # Also verify directly against historical Frankfurt formal n=10 traces when available locally
    base_runs = pathlib.Path("/home/antigravity/frankfurt_formal10_runs")
    boundary_p = base_runs / "frankfurt_p2_formal_boundary_t65" / "summary.json"
    formal_p = base_runs / "frankfurt_p2_formal_t65" / "summary.json"
    if boundary_p.exists() and formal_p.exists():
        s_bnd = ExperimentSummary.model_validate_json(boundary_p.read_text())
        aggs_bnd = compute_aggregates(
            s_bnd.trials,
            list(dict.fromkeys(a.workload_id for a in s_bnd.aggregates)),
            [CohortRole.CONTROL, CohortRole.IN_THE_WILD, CohortRole.INJECTOR],
        )
        w1_inj = next(
            a
            for a in aggs_bnd
            if a.workload_id == WorkloadId.W1_CODING_DEVSERVER
            and a.cohort == CohortRole.INJECTOR
        )
        assert (w1_inj.host_ip_drift_cycles, w1_inj.host_ip_observed_cycles) == (14, 27)

        s_frm = ExperimentSummary.model_validate_json(formal_p.read_text())
        aggs_frm = compute_aggregates(
            s_frm.trials,
            list(dict.fromkeys(a.workload_id for a in s_frm.aggregates)),
            [CohortRole.CONTROL, CohortRole.IN_THE_WILD, CohortRole.INJECTOR],
        )
        w4_wild = next(
            a
            for a in aggs_frm
            if a.workload_id == WorkloadId.W4_EXTERNAL_LONGCONN
            and a.cohort == CohortRole.IN_THE_WILD
        )
        assert w4_wild.failed_trials == 10
        assert w4_wild.silent_correctness_failed_trials == 10
        assert (w4_wild.failed_pause_cycles, w4_wild.total_pause_cycles) == (12, 30)


# ---------------------------------------------------------------------------
# 4. Real End-to-End Local Always-On (`autopause=off`) Smoke Test of W5
# ---------------------------------------------------------------------------


class _LocalSubprocessSandbox(SandboxInstance):
    """Lightweight local OS subprocess SandboxInstance for Always-On (`autopause=off`) W5 smoke testing."""

    def __init__(
        self,
        sandbox_id: str,
        cohort: CohortRole,
        tracker: ContractTracker,
        root_dir: pathlib.Path,
        local_control_port: int,
        backend: SandboxBackend,
    ) -> None:
        super().__init__(sandbox_id=sandbox_id, cohort=cohort, tracker=tracker)
        self._root_dir = root_dir
        self._workspace_dir = root_dir / "workspace"
        self._workspace_dir.mkdir(parents=True, exist_ok=True)
        self.local_control_port = local_control_port
        self._backend = backend
        self._state = "running"
        self._started_at = "2026-12-09T00:00:00Z"

    def _translate_path(self, p: str) -> str:
        ws_str = str(self._workspace_dir)
        if p == "/workspace":
            return ws_str
        if p.startswith("/workspace/"):
            return ws_str + p[len("/workspace") :]
        return p.replace("/workspace/", ws_str + "/")

    async def _exec_command_impl(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        cmd_mapped = self._translate_path(command)
        cwd_mapped = self._translate_path(cwd) if cwd else str(self._root_dir)
        pathlib.Path(cwd_mapped).mkdir(parents=True, exist_ok=True)

        proc_env = os.environ.copy()
        venv_bin = str(pathlib.Path(sys.executable).parent)
        proc_env["PATH"] = f"{venv_bin}:{proc_env.get('PATH', '')}"
        if env:
            proc_env.update(env)

        t0 = time.monotonic()
        proc = await asyncio.create_subprocess_shell(
            cmd_mapped,
            cwd=cwd_mapped,
            env=proc_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        dur_ms = round((time.monotonic() - t0) * 1000.0, 2)
        return ExecResult(
            exit_code=int(proc.returncode or 0),
            stdout=out_b.decode("utf-8", errors="replace"),
            stderr=err_b.decode("utf-8", errors="replace"),
            duration_ms=dur_ms,
        )

    async def _write_file_impl(self, path: str, content: str | bytes) -> None:
        p = pathlib.Path(self._translate_path(path))
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            p.write_bytes(content)
        else:
            p.write_text(content, encoding="utf-8")

    async def _read_file_impl(self, path: str) -> str:
        return pathlib.Path(self._translate_path(path)).read_text(encoding="utf-8")

    async def _http_request_impl(
        self,
        method: str,
        port: int,
        path: str,
        *,
        json_body: Any = None,
        timeout: float = 10.0,
    ) -> HttpResponseInfo:
        raise NotImplementedError

    async def _start_stream_command_impl(
        self,
        command: str,
        *,
        name: str = "stdout_stream",
        cwd: str | None = None,
    ) -> StreamHandle:
        raise NotImplementedError

    async def _get_info_impl(self) -> SandboxInfo:
        return SandboxInfo(
            sandbox_id=self.sandbox_id,
            state=self._state,
            started_at=self._started_at,
            host_routing_ip="127.0.0.1",
            metadata=self.initial_metadata,
        )

    async def _pause_impl(self) -> None:
        self._state = "paused"

    async def _resume_impl(self, timeout: int | None = None) -> None:
        self._state = "running"

    async def _extend_timeout_impl(self, timeout_seconds: int) -> None:
        return None

    async def _kill_impl(self) -> tuple[bool, int, str | None]:
        pid_file = self._workspace_dir / "w5_mcp_sdk" / "daemon.pid"
        if pid_file.exists():
            try:
                pid = int(pid_file.read_text().strip())
                os.kill(pid, signal.SIGTERM)
            except Exception:
                pass
        self._state = "killed"
        return True, 0, None


class _LocalSubprocessBackend(SandboxBackend):
    name = "local_subprocess_smoke"
    is_calibration_only = True

    def __init__(self, tmp_root: pathlib.Path) -> None:
        self._tmp_root = tmp_root
        self._seq = 0
        self._sandboxes: dict[str, _LocalSubprocessSandbox] = {}

    @staticmethod
    def _pick_free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            return int(s.getsockname()[1])

    async def calibrate(self, contract: ContractSpec) -> CalibrationResult:
        return CalibrationResult(
            backend_name=self.name,
            is_calibration_only_backend=True,
            supports_never_timeout=True,
            get_info_refreshes_idle=False,
            notes=["Local Always-On (`autopause=off`) stock MCP SDK smoke backend."],
        )

    async def create_sandbox(
        self,
        cohort: CohortRole,
        contract: ContractSpec,
        *,
        template_id: str | None = None,
        metadata: dict[str, str] | None = None,
        env_vars: dict[str, str] | None = None,
        autopause_on: bool = False,
        never_timeout_preferred: bool = False,
    ) -> SandboxInstance:
        self._seq += 1
        sid = f"local-w5-{cohort.value}-{self._seq:02d}"
        tracker = ContractTracker(contract)
        sb = _LocalSubprocessSandbox(
            sandbox_id=sid,
            cohort=cohort,
            tracker=tracker,
            root_dir=self._tmp_root / sid,
            local_control_port=self._pick_free_port(),
            backend=self,
        )
        self._sandboxes[sid] = sb
        return sb

    async def list_sandboxes(self, *, state: str | None = None) -> list[SandboxInfo]:
        out = []
        for sb in self._sandboxes.values():
            if sb._state == "killed":
                continue
            if state is None or sb._state == state:
                out.append(await sb._get_info_impl())
        return out


@pytest.mark.asyncio
async def test_w5_real_local_always_on_smoke_end_to_end(tmp_path: pathlib.Path) -> None:
    """Prove W5 stock `mcp==1.26.0` workload end-to-end with autopause OFF + subscriber-only isolation."""
    assert get_installed_mcp_version() == "1.26.0"

    backend = _LocalSubprocessBackend(tmp_path / "sandboxes")
    contract = ContractSpec(idle_window_t_seconds=0.15)
    injector = InjectorSpec(
        sleep_durations_dt_seconds=[0.05, 0.05, 0.05],
        target_cycles_k=3,
    )
    think_delay = ThinkDelaySpec(mode=ThinkDelayMode.FIXED, fixed_seconds=0.15)
    peer_cfg = PeerHubConfig(
        enabled=True,
        bind_host="127.0.0.1",
        announce_host="127.0.0.1",
        idle_timeout_seconds=3600.0,
    )

    # Pre-start McpSdkHostServer so we can attach an unsubscribed bystander ClientSession
    # and prove updates are sent ONLY to the subscribed W5 session!
    mcp_srv = McpSdkHostServer(
        bind_host="127.0.0.1",
        announce_host="127.0.0.1",
        idle_timeout_seconds=3600.0,
    )
    await mcp_srv.start()
    setattr(backend, "mcp_sdk_server", mcp_srv)

    bystander_notifications: list[str] = []
    bystander_ready = asyncio.Event()
    bystander_close = asyncio.Event()

    async def _bystander_on_msg(msg: Any) -> None:
        if isinstance(msg, types.ServerNotification) and isinstance(
            msg.root, types.ResourceUpdatedNotification
        ):
            bystander_notifications.append(str(msg.root.params.uri))

    async def _run_unsubscribed_bystander() -> None:
        url = f"http://127.0.0.1:{mcp_srv.port}/mcp"
        async with streamable_http_client(url) as (r_s, w_s, _):
            async with ClientSession(r_s, w_s, message_handler=_bystander_on_msg) as sess:
                init = await sess.initialize()
                assert init.protocolVersion == "2025-11-25"
                assert init.capabilities.resources is not None
                assert init.capabilities.resources.subscribe is True
                bystander_ready.set()
                await bystander_close.wait()

    bystander_task = asyncio.create_task(_run_unsubscribed_bystander())
    await asyncio.wait_for(bystander_ready.wait(), timeout=10.0)

    try:
        runner = ThreeCohortRunner(
            backend=backend,
            contract=contract,
            injector_spec=injector,
            think_delay_spec=think_delay,
            cohorts=(CohortRole.CONTROL,),
            tls_check_url=None,
            peer_hub_config=peer_cfg,
            extra_config={
                "w5": {
                    "primary_deadline_seconds": 0.5,
                    "followup_window_seconds": 1.1,
                }
            },
        )
        summary = await runner.run_experiment(
            workloads=[WorkloadId.W5_UNMODIFIED_MCP_SDK],
            trials=1,
            run_calibration=True,
        )
        out_paths = write_experiment_artifacts(summary, tmp_path / "smoke_out")
        report_txt = render_markdown_report(summary)

        assert len(summary.trials) == 1
        tr = summary.trials[0]
        assert tr.issues == []

        cm = tr.cohort_metrics[CohortRole.CONTROL]
        assert cm.agent_verdict == AgentVerdict.SUCCESS
        assert cm.ground_truth_verdict == GroundTruthVerdict.CORRECT
        assert cm.silent_correctness_failure is False

        ctrl_recs = [
            r
            for r in tr.records
            if r.cohort == CohortRole.CONTROL and r.checkpoint_id != "teardown_lifecycle"
        ]
        assert len(ctrl_recs) == 4  # Turn 0 + Cycles 1, 2, 3
        turn0 = ctrl_recs[0]
        assert turn0.custom_metrics["standalone_get_stream_ready"] is True
        assert turn0.custom_metrics["resources_subscribe_advertised"] is True
        assert turn0.custom_metrics["subscribed_count"] == 6

        dl = ctrl_recs[-1].deliverable
        assert dl is not None

        # Assert all 5 Reviewer smoke observations separately:
        # 1. Negotiated protocol & pinned installed version
        assert dl.mcp_sdk_version == "1.26.0"
        assert dl.negotiated_protocol_version == "2025-11-25"
        # 2. Accepted real subscription on 6 exact child URIs (no ?event_id= query strings)
        assert dl.subscription_accepted is True
        session_states = list(mcp_srv.truth_recorder._sessions.values())
        assert len(session_states) == 1
        st = session_states[0]
        assert len(st.subscribed_uris) == 6
        assert all("?" not in u for u in st.subscribed_uris)
        # 3. 6/6 ordered event IDs delivered over standalone GET stream (_GET_stream)
        assert dl.standalone_get_stream_deliveries == 6
        assert dl.published_event_ids == list(EXPECTED_W5_EVENT_IDS)
        assert dl.delivered_at_500ms_event_ids == list(EXPECTED_W5_EVENT_IDS)
        assert dl.missing_at_500ms_event_ids == []
        assert dl.duplicate_at_500ms_event_ids == []
        assert dl.unexpected_at_500ms_event_ids == []
        assert dl.event_order_preserved_at_500ms is True
        assert dl.late_arrived_after_500ms_event_ids == []
        # 4. 3/3 successful stock SDK tool responses
        assert dl.sdk_tool_calls_ok is True
        assert dl.sdk_tool_calls_succeeded == 3
        assert dl.expected_tool_calls == 3
        # 5. Exactly 3 ordered host checkpoint commits
        assert dl.committed_turn_ids == [1, 2, 3]
        assert dl.expected_turn_ids == [1, 2, 3]
        assert dl.checkpoints_exact is True
        assert dl.deliverable_matches is True

        # Subscriber-only isolation: unsubscribed bystander received zero updates
        assert bystander_notifications == []

        # Report renders Section 2C with all separate observations
        assert "## 2C. W5 Stock MCP SDK Separate Observations" in report_txt
        assert "`mcp==1.26.0` / `2025-11-25`" in report_txt
        assert out_paths["report_md"].exists()
    finally:
        bystander_close.set()
        try:
            await asyncio.wait_for(bystander_task, timeout=5.0)
        except Exception:
            bystander_task.cancel()
        await mcp_srv.stop()
        await backend.close()
