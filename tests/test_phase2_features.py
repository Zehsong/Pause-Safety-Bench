"""Phase 2 unit & live Docker integration tests:
- Dual-denominator cycle accounting & 60s cooldown de-false-positive logic
- Multi-signal `unscheduled_mid_turn_autopause` detection (masked by autoResume)
- CubeSandbox snapshot / per-instance dp_client rollback reset / DELETE /templates/{id} Cat 5 audit
- HostPeerHub multi-protocol wire tests + live 3-cohort Docker E2E test for Workload 4
- Workload 3 Browser/GUI differential oracle classifications
"""

from __future__ import annotations

import base64
import json

import httpx
import pytest

from pause_bench.backends.cubesandbox import (
    CubeSandboxBackend,
    CubeSandboxConfig,
    encode_connect_envelope,
)
from pause_bench.backends.local_docker import LocalDockerBackend
from pause_bench.models import (
    BrowserGuiObservation,
    BugCategory,
    CheckpointRecord,
    CohortRole,
    CohortTrialMetrics,
    ContractSpec,
    ControlPlaneObservation,
    ExternalLongConnObservation,
    InjectorSpec,
    IssueVisibility,
    LongConnChannelResult,
    MidTurnActivityObservation,
    NetworkProbePoint,
    NetworkSliceObservation,
    SeverityLevel,
    SocketPostResumeVerdict,
    ThinkDelaySpec,
    TrialReport,
    WorkloadId,
)
from pause_bench.oracles.comparator import DifferentialComparator
from pause_bench.reporting import render_markdown_report
from pause_bench.runner import ThreeCohortRunner, compute_aggregates


def test_cooldown_skip_eliminates_paused_list_false_positive_and_keeps_dual_denominators():
    comp = DifferentialComparator()

    # Cycle 1: Actually paused & listed -> OK
    r_c1 = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=1,
        checkpoint_id="turn_1_post_resume",
        pause_cycle_index=1,
        actually_paused=True,
        wall_timestamp=100.0,
        control_plane=ControlPlaneObservation(
            observed_state_before_wake="paused",
            listed_while_paused=True,
        ),
    )
    # Cycle 2: Eligible gap (>= T), but sandbox stayed 'running' due to 60s post-resume cooldown!
    # Must NOT emit paused_list_visibility Critical bug!
    r_c2_cooldown = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=2,
        checkpoint_id="turn_2_post_resume",
        pause_cycle_index=2,
        actually_paused=False,
        wall_timestamp=155.0,
        control_plane=ControlPlaneObservation(
            observed_state_before_wake="running",
            autopause_delayed_by_cooldown=True,
            listed_while_paused=None,
        ),
    )
    # Cycle 3: Confirmed 'paused' via GET /sandboxes/{id}, yet missing from /v2/sandboxes?state=paused!
    # MUST emit real paused_list_visibility Critical Cat1 bug!
    r_c3_real_bug = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=3,
        checkpoint_id="turn_3_post_resume",
        pause_cycle_index=3,
        actually_paused=True,
        wall_timestamp=240.0,
        control_plane=ControlPlaneObservation(
            observed_state_before_wake="paused",
            autopause_delayed_by_cooldown=False,
            listed_while_paused=False,
        ),
    )

    recs = [r_c1, r_c2_cooldown, r_c3_real_bug]
    issues = comp.compare_trial(recs)
    assert len(issues) == 1
    assert issues[0].turn_id == 3
    assert issues[0].oracle_name == "paused_list_visibility"

    tr = TrialReport(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        backend_name="cubesandbox",
        cohort_metrics={
            CohortRole.IN_THE_WILD: CohortTrialMetrics(
                cohort=CohortRole.IN_THE_WILD,
                completed_turns=4,
                eligible_idle_gaps=3,
                autopause_delayed_by_cooldown_count=1,
                pause_cycles_completed=2,  # Only c1 & c3 actually paused!
                pause_cycles_failed=0,
                host_ip_observed_cycles=2,
                host_ip_drift_cycles=1,
            )
        },
        records=recs,
        issues=issues,
    )
    aggs = compute_aggregates(
        [tr],
        [WorkloadId.W1_CODING_DEVSERVER],
        [CohortRole.CONTROL, CohortRole.IN_THE_WILD],
    )
    a = aggs[0]
    assert a.eligible_idle_gaps == 3
    assert a.autopause_delayed_by_cooldown_count == 1
    assert a.total_pause_cycles == 2
    assert a.failed_pause_cycles == 1
    assert a.cycle_failure_rate == 0.5  # 1 / 2 actual pauses (not 1 / 3!)
    assert a.effective_pause_trigger_rate == pytest.approx(2 / 3, rel=1e-3)


def test_unscheduled_mid_turn_autopause_catches_masked_autoresume_spikes_and_ip_shifts():
    comp = DifferentialComparator()

    ctrl = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        cohort=CohortRole.CONTROL,
        turn_id=1,
        checkpoint_id="turn_1_post_resume",
        wall_timestamp=10.0,
        network=NetworkSliceObservation(
            probes=[
                NetworkProbePoint(offset_seconds=0.0, inbound_ok=True, inbound_latency_ms=1.9),
                NetworkProbePoint(offset_seconds=2.0, inbound_ok=True, inbound_latency_ms=2.4),
                NetworkProbePoint(offset_seconds=10.0, inbound_ok=True, inbound_latency_ms=2.6),
            ]
        ),
    )

    # 1. Healthy gated_api resume: +0.0s is 92ms (initial wake), +2.0s & +10.0s are ~2.8ms -> 0 FPs!
    gated_ok = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        cohort=CohortRole.INJECTOR,
        turn_id=1,
        checkpoint_id="turn_1_post_resume",
        pause_cycle_index=1,
        actually_paused=True,
        wall_timestamp=11.0,
        mid_turn_activity=MidTurnActivityObservation(autopause_enabled_cohort=False),
        network=NetworkSliceObservation(
            probes=[
                NetworkProbePoint(offset_seconds=0.0, inbound_ok=True, inbound_latency_ms=92.4),
                NetworkProbePoint(offset_seconds=2.0, inbound_ok=True, inbound_latency_ms=2.8),
                NetworkProbePoint(offset_seconds=10.0, inbound_ok=True, inbound_latency_ms=3.1),
            ]
        ),
    )
    assert comp.compare_trial([ctrl, gated_ok]) == []

    # 2A. Latency-only spike WITHOUT IP/state/startedAt delta -> labeled SUSPECTED only!
    # Must NOT emit a DetectedIssue or inflate Actual Pauses denominator!
    latency_only_suspected = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        cohort=CohortRole.INJECTOR,
        turn_id=1,
        checkpoint_id="turn_1_post_resume",
        pause_cycle_index=1,
        actually_paused=False,
        wall_timestamp=11.5,
        mid_turn_activity=MidTurnActivityObservation(
            autopause_enabled_cohort=True,
            turn_end_state="running",
            turn_warm_host_ip="192.168.0.2",
            turn_end_host_ip="192.168.0.2",
        ),
        network=NetworkSliceObservation(
            probes=[
                NetworkProbePoint(offset_seconds=0.0, inbound_ok=True, inbound_latency_ms=1.8),
                NetworkProbePoint(offset_seconds=2.0, inbound_ok=True, inbound_latency_ms=2.3),
                NetworkProbePoint(offset_seconds=10.0, inbound_ok=True, inbound_latency_ms=215.4),
            ]
        ),
    )
    assert comp.compare_trial([ctrl, latency_only_suspected]) == []
    assert latency_only_suspected.mid_turn_activity is not None
    assert latency_only_suspected.mid_turn_activity.suspected_mid_turn_autopause is True
    assert latency_only_suspected.mid_turn_activity.confirmed_mid_turn_autopause is False
    assert len(latency_only_suspected.mid_turn_activity.suspected_latency_spikes) == 1
    assert latency_only_suspected.mid_turn_activity.confirmed_lifecycle_triggers == []

    # 2B. Confirmed mid-turn ambush pause (Trigger A: host IP shifted mid-turn):
    boundary_ambushed = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W1_CODING_DEVSERVER,
        cohort=CohortRole.INJECTOR,
        turn_id=1,
        checkpoint_id="turn_1_post_resume",
        pause_cycle_index=1,
        actually_paused=False,
        wall_timestamp=12.0,
        mid_turn_activity=MidTurnActivityObservation(
            autopause_enabled_cohort=True,
            turn_end_state="running",
            turn_warm_host_ip="192.168.0.2",
            turn_end_host_ip="192.168.0.3",
        ),
        network=NetworkSliceObservation(
            probes=[
                NetworkProbePoint(offset_seconds=0.0, inbound_ok=True, inbound_latency_ms=1.8),
                NetworkProbePoint(offset_seconds=2.0, inbound_ok=True, inbound_latency_ms=2.3),
                NetworkProbePoint(offset_seconds=10.0, inbound_ok=True, inbound_latency_ms=253.7),
            ]
        ),
    )
    issues = comp.compare_trial([ctrl, boundary_ambushed])
    assert len(issues) == 1
    iss = issues[0]
    assert iss.oracle_name == "confirmed_mid_turn_autopause"
    assert iss.visibility == IssueVisibility.QUIET
    assert iss.severity == SeverityLevel.LOW_RISK
    assert iss.category == BugCategory.CAT1
    assert boundary_ambushed.mid_turn_activity is not None
    assert boundary_ambushed.mid_turn_activity.confirmed_mid_turn_autopause is True
    assert "host_routing_ip_shifted_mid_turn" in iss.summary
    assert "probe_+10.0s_cold_wake_spike" in iss.summary


@pytest.mark.asyncio
async def test_w2b_post_deadline_completion_marker_distinguishes_frozen_vs_channel_loss():
    from pause_bench.models import ThinkDelaySpec
    from pause_bench.peer.host_peer_hub import HostPeerHub
    from pause_bench.workloads.w2_stateful_jupyter import Workload2BSilentLongCompute

    hub = HostPeerHub()
    state = {
        "status": "running",
        "marker": '{"done":true,"digest":"sha-finished","elapsed":40.5,"sqlite_ledger_entries":1,"sqlite_ledger_sum":100}',
    }

    async def cp_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/sandboxes":
            return httpx.Response(201, json={"sandboxID": "sb-w2b", "state": "running"})
        if request.method == "GET" and request.url.path == "/sandboxes/sb-w2b":
            return httpx.Response(200, json={"sandboxID": "sb-w2b", "state": state["status"]})
        if request.method == "POST" and request.url.path == "/sandboxes/sb-w2b/connect":
            state["status"] = "running"
            return httpx.Response(200, json={"sandboxID": "sb-w2b", "state": "running"})
        return httpx.Response(204)

    async def dp_handler(request: httpx.Request) -> httpx.Response:
        b64 = base64.b64encode((state["marker"] + "\n").encode("utf-8")).decode("ascii")
        f1 = encode_connect_envelope({"event": {"data": {"stdout": b64}}}, flags=0)
        f2 = encode_connect_envelope({"event": {"end": {"exitCode": 0}}}, flags=0)
        f3 = encode_connect_envelope({}, flags=0x02)
        return httpx.Response(200, content=f1 + f2 + f3)

    backend = CubeSandboxBackend(
        config=CubeSandboxConfig(proxy_node_ip="127.0.0.1"),
        cp_transport=httpx.MockTransport(cp_handler),
        dp_transport=httpx.MockTransport(dp_handler),
    )
    contract = ContractSpec(idle_window_t_seconds=30.0)
    w2b = Workload2BSilentLongCompute(
        backend=backend,
        contract=contract,
        injector_spec=InjectorSpec(),
        think_delay_spec=ThinkDelaySpec(),
    )
    try:
        sb = await backend.create_sandbox(CohortRole.INJECTOR, contract)
        # Case A: VM already running, /tmp/w2b_done.json & +100 ledger completed while client RPC hung!
        hub.append_ledger_entry("w2b-sess-a", 100)
        diag_running = await w2b._inspect_post_deadline_marker(
            sb, "/tmp/w2b_done.json", 4.0, session_tag="w2b-sess-a", hub=hub
        )
        assert diag_running["state_at_client_deadline"] == "running"
        assert diag_running["marker_already_done_at_deadline"] is True
        assert diag_running["diagnosis"] == "internal_completed_client_disconnected"
        assert diag_running["ground_truth_verdict"] == "correct"
        assert diag_running["external_ledger_total"] == 100
        assert diag_running["post_deadline_guest_digest"] == "sha-finished"

        # Case B: VM was still frozen ('paused') at client deadline with 0 ledger entries -> wrong (no unknown!)
        state["status"] = "paused"
        state["marker"] = '{"probe_ok":true,"done":false,"sqlite_ledger_entries":0,"sqlite_ledger_sum":0}'
        diag_paused = await w2b._inspect_post_deadline_marker(
            sb, "/tmp/w2b_done.json", 4.0, session_tag="w2b-sess-b", hub=hub
        )
        assert diag_paused["state_at_client_deadline"] == "paused"
        assert diag_paused["marker_already_done_at_deadline"] is False
        assert diag_paused["diagnosis"] == "internal_interrupted_incomplete"
        assert diag_paused["ground_truth_verdict"] == "wrong"
        assert diag_paused["external_ledger_total"] == 0
        await sb.kill()
    finally:
        await backend.close()


def test_w4_four_tier_verdicts_and_w3_gui_oracles():
    comp = DifferentialComparator()

    ctrl = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
        cohort=CohortRole.CONTROL,
        turn_id=1,
        checkpoint_id="w4_turn_1_post_resume",
        wall_timestamp=10.0,
        long_conn=ExternalLongConnObservation(
            channels=[
                LongConnChannelResult(
                    channel_name="http_keepalive_pool",
                    reused_ok=True,
                    reused_elapsed_ms=2.1,
                    verdict=SocketPostResumeVerdict.SEAMLESS_ALIVE,
                ),
                LongConnChannelResult(
                    channel_name="websocket_persistent",
                    reused_ok=True,
                    reused_elapsed_ms=1.8,
                    verdict=SocketPostResumeVerdict.SEAMLESS_ALIVE,
                ),
                LongConnChannelResult(
                    channel_name="db_resp_pool",
                    reused_ok=True,
                    reused_elapsed_ms=1.5,
                    verdict=SocketPostResumeVerdict.SEAMLESS_ALIVE,
                ),
            ],
            inbound_proxy_ok=True,
            inbound_proxy_status=200,
        ),
    )

    inj = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
        cohort=CohortRole.INJECTOR,
        turn_id=1,
        checkpoint_id="w4_turn_1_post_resume",
        pause_cycle_index=1,
        actually_paused=True,
        wall_timestamp=20.0,
        long_conn=ExternalLongConnObservation(
            pre_pause_host_routing_ip="192.168.0.2",
            post_resume_host_routing_ip="192.168.0.4",
            host_routing_ip_changed=True,
            channels=[
                # 1) < 1.0s clean RST + reconnect OK -> Boundary, NOT a bug!
                LongConnChannelResult(
                    channel_name="http_keepalive_pool",
                    reused_ok=False,
                    reused_elapsed_ms=12.4,
                    reused_error="ConnectionResetError",
                    new_conn_ok=True,
                    new_conn_elapsed_ms=4.1,
                    verdict=SocketPostResumeVerdict.FAST_RESET_BOUNDARY,
                ),
                # 2) 1.0s..5.0s delayed recovery -> Quiet Low-risk Cat4
                LongConnChannelResult(
                    channel_name="websocket_persistent",
                    reused_ok=False,
                    reused_elapsed_ms=2450.0,
                    reused_error="TimeoutError",
                    new_conn_ok=True,
                    verdict=SocketPostResumeVerdict.SLOW_RECOVERY,
                ),
                # 3) >= 5.0s silent blackhole -> Quiet Critical Cat4
                LongConnChannelResult(
                    channel_name="db_resp_pool",
                    reused_ok=False,
                    reused_elapsed_ms=6205.0,
                    reused_error="TimeoutError: timed out",
                    new_conn_ok=True,
                    verdict=SocketPostResumeVerdict.SILENT_BLACKHOLE,
                ),
            ],
            inbound_proxy_ok=True,
            inbound_proxy_status=200,
        ),
    )

    issues = comp.compare_trial([ctrl, inj])
    by_name = {i.oracle_name: i for i in issues}
    assert len(issues) == 2  # FAST_RESET_BOUNDARY excluded!
    assert by_name["w4_longconn_slow_recovery"].severity == SeverityLevel.LOW_RISK
    assert by_name["w4_longconn_blackhole"].severity == SeverityLevel.CRITICAL
    assert by_name["w4_longconn_blackhole"].category == BugCategory.CAT4

    # W3 GUI differential check
    w3_ctrl = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W3_BROWSER_GUI,
        cohort=CohortRole.CONTROL,
        turn_id=1,
        checkpoint_id="w3_turn_1_post_resume",
        wall_timestamp=10.0,
        browser_gui=BrowserGuiObservation(
            cdp_alive=True,
            cookie_ok=True,
            local_storage_count=2,
            indexed_db_count=2,
            dom_item_count=2,
            canvas_sha256="sha-canvas-ok",
            timer_advancing=True,
            ws_advancing=True,
            gui_state_digest="sha-gui-ok",
        ),
    )
    w3_bad = w3_ctrl.model_copy(
        update={
            "cohort": CohortRole.IN_THE_WILD,
            "pause_cycle_index": 1,
            "actually_paused": True,
            "browser_gui": BrowserGuiObservation(
                cdp_alive=True,
                cookie_ok=True,
                local_storage_count=2,
                indexed_db_count=1,  # Lost 1 IndexedDB row!
                dom_item_count=2,
                canvas_sha256="sha-canvas-ok",
                timer_advancing=False,  # Timer froze!
                ws_advancing=False,  # WebSocket stalled!
                gui_state_digest="sha-gui-diverged",
            ),
        }
    )
    w3_issues = comp.compare_trial([w3_ctrl, w3_bad])
    w3_oracles = {i.oracle_name for i in w3_issues}
    assert w3_oracles == {
        "w3_browser_storage_loss",
        "w3_browser_timer_frozen",
        "w3_browser_websocket_stalled",
    }


@pytest.mark.asyncio
async def test_cubesandbox_snapshot_isolated_rollback_pool_reset_and_template_delete():
    cp_paths: list[tuple[str, str]] = []

    async def cp_handler(request: httpx.Request) -> httpx.Response:
        cp_paths.append((request.method, request.url.path))
        if request.method == "POST" and request.url.path == "/sandboxes":
            idx = len([p for m, p in cp_paths if m == "POST" and p == "/sandboxes"])
            return httpx.Response(201, json={"sandboxID": f"sb-{idx}", "state": "running"})
        if request.method == "POST" and request.url.path.endswith("/snapshots"):
            return httpx.Response(201, json={"snapshotID": "snap-w1r-001"})
        if request.method == "POST" and request.url.path.endswith("/rollback"):
            return httpx.Response(200, json={"sandboxID": "sb-1", "state": "running"})
        if request.method == "DELETE" and request.url.path == "/templates/snap-w1r-001":
            return httpx.Response(204)
        if request.method == "DELETE" and request.url.path.startswith("/sandboxes/"):
            return httpx.Response(204)
        return httpx.Response(200, json={"sandboxID": "sb-1", "state": "running"})

    async def dp_handler(request: httpx.Request) -> httpx.Response:
        b64 = base64.b64encode(b'{"guest_ip":"169.254.68.6","host_ip":"192.168.0.2"}\n').decode()
        f1 = encode_connect_envelope({"event": {"data": {"stdout": b64}}}, flags=0)
        f2 = encode_connect_envelope({"event": {"end": {"exitCode": 0}}}, flags=0)
        f3 = encode_connect_envelope({}, flags=0x02)
        return httpx.Response(200, content=f1 + f2 + f3)

    backend = CubeSandboxBackend(
        config=CubeSandboxConfig(proxy_node_ip="127.0.0.1"),
        cp_transport=httpx.MockTransport(cp_handler),
        dp_transport=httpx.MockTransport(dp_handler),
    )
    contract = ContractSpec(idle_window_t_seconds=30.0)
    try:
        sb1 = await backend.create_sandbox(CohortRole.INJECTOR, contract)
        sb2 = await backend.create_sandbox(CohortRole.CONTROL, contract)
        old_client_1 = sb1._dp_client  # type: ignore[attr-defined]
        old_client_2 = sb2._dp_client  # type: ignore[attr-defined]
        assert old_client_1 is not old_client_2

        snap_id = await sb1.create_snapshot(name="test-s1")
        assert snap_id == "snap-w1r-001"

        await sb1.rollback(snap_id)
        # sb1's dataplane client pool was recreated, while sibling sb2's client stayed untouched!
        assert sb1._dp_client is not old_client_1  # type: ignore[attr-defined]
        assert old_client_1.is_closed
        assert sb2._dp_client is old_client_2 and not old_client_2.is_closed  # type: ignore[attr-defined]

        ok_del, err_del = await sb1.delete_snapshot(snap_id)
        assert ok_del and err_del is None
        assert ("DELETE", "/templates/snap-w1r-001") in cp_paths

        await sb1.kill()
        await sb2.kill()
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_calibration_w4_dropped_event_caught_as_silent_correctness_failure():
    """Isolated calibration test: dropped async SSE event produces agent_verdict='success' + ground_truth_verdict='wrong'."""
    import asyncio
    from pause_bench.models import (
        AgentVerdict,
        DeliverableObservation,
        ExperimentSummary,
        GroundTruthVerdict,
    )
    from pause_bench.peer.host_peer_hub import HostPeerHub

    hub = HostPeerHub(bind_host="127.0.0.1")
    await hub.start()
    try:
        stag = "calib-w4-drop-sess"
        # Connect real SSE push & quiet subscribers + RESP DB client to HostPeerHub
        r_push, w_push = await asyncio.open_connection("127.0.0.1", hub.http_port)
        w_push.write(
            f"GET /mcp/sse?channel={stag}-push HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode()
        )
        await w_push.drain()
        # Drain HTTP headers + notifications/initialized frame (including trailing blank line)
        while True:
            ln = await r_push.readline()
            if ln.startswith(b"data:"):
                await r_push.readline()
                break

        r_quiet, w_quiet = await asyncio.open_connection("127.0.0.1", hub.http_port)
        w_quiet.write(
            f"GET /mcp/sse?channel={stag}-quiet HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode()
        )
        await w_quiet.drain()
        while True:
            ln = await r_quiet.readline()
            if ln.startswith(b"data:"):
                await r_quiet.readline()
                break

        r_resp, w_resp = await asyncio.open_connection("127.0.0.1", hub.resp_port)
        key = f"ledger:{stag}"
        cmd = f"*3\r\n$6\r\nINCRBY\r\n${len(key)}\r\n{key}\r\n$3\r\n133\r\n".encode()
        w_resp.write(cmd)
        await w_resp.drain()
        resp_line = await r_resp.readline()
        assert resp_line.strip() == b":133"

        # Inject calibration-only wire drop on push seq=1 (value=111):
        # HostPeerHub records +111 in authoritative ground truth, while wire frame is dropped!
        hub.inject_calibration_sse_drop(f"{stag}-push", seq=1)
        sent_push, _ = await hub.push_mcp_sse_event(
            f"{stag}-push", seq=1, note="paused_push", session_tag=stag, value=111
        )
        assert sent_push is False

        # Post-resume quiet frame seq=1 (value=122) is delivered normally on wire
        sent_quiet, _ = await hub.push_mcp_sse_event(
            f"{stag}-quiet", seq=1, note="quiet_tick", session_tag=stag, value=122
        )
        assert sent_quiet is True

        agent_received_sum = 0
        while True:
            ln = await asyncio.wait_for(r_quiet.readline(), timeout=2.0)
            if ln.startswith(b"data:"):
                ev = json.loads(ln[5:].decode("utf-8").strip())
                agent_received_sum += int(ev["params"]["value"])
                break

        # Push stream has no frame on wire (simulating silent drop without socket error)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(r_push.readline(), timeout=0.1)

        agent_reported_sum = agent_received_sum + 133  # 122 + 133 = 255 (missing 111!)
        truth = hub.get_session_ground_truth(stag)
        assert truth["expected_deliverable_sum"] == 111 + 122 + 133  # 366
        assert agent_reported_sum == 255
        assert agent_reported_sum != truth["expected_deliverable_sum"]

        for w in (w_push, w_quiet, w_resp):
            w.close()

        # Verify DifferentialComparator + Two-Verdict Silent Correctness Failure classification
        ctrl_rec = CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
            cohort=CohortRole.CONTROL,
            turn_id=1,
            checkpoint_id="w4_turn_1_post_resume",
            wall_timestamp=10.0,
            deliverable=DeliverableObservation(
                deliverable_name="w4_session_event_and_ledger_sum",
                agent_reported_sum=366,
                expected_deliverable_sum=366,
                deliverable_matches=True,
            ),
        )
        inj_rec = CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
            cohort=CohortRole.INJECTOR,
            turn_id=1,
            checkpoint_id="w4_turn_1_post_resume",
            pause_cycle_index=1,
            actually_paused=True,
            wall_timestamp=12.0,
            deliverable=DeliverableObservation(
                deliverable_name="w4_session_event_and_ledger_sum",
                agent_reported_sum=agent_reported_sum,
                expected_deliverable_sum=truth["expected_deliverable_sum"],
                deliverable_matches=False,
            ),
        )
        comp = DifferentialComparator()
        issues = comp.compare_trial([ctrl_rec, inj_rec])
        assert len(issues) == 1
        assert issues[0].oracle_name == "w4_deliverable_sum_mismatch"
        assert issues[0].visibility == IssueVisibility.QUIET
        assert issues[0].severity == SeverityLevel.CRITICAL

        tr = TrialReport(
            trial_id=1,
            workload_id=WorkloadId.W4_EXTERNAL_LONGCONN,
            backend_name="local_docker",
            is_calibration_only=True,
            cohort_metrics={
                CohortRole.INJECTOR: CohortTrialMetrics(
                    cohort=CohortRole.INJECTOR,
                    completed_turns=2,
                    eligible_idle_gaps=1,
                    pause_cycles_completed=1,
                )
            },
            records=[ctrl_rec, inj_rec],
            issues=issues,
        )
        aggs = compute_aggregates(
            [tr],
            [WorkloadId.W4_EXTERNAL_LONGCONN],
            [CohortRole.CONTROL, CohortRole.INJECTOR],
        )
        cm = tr.cohort_metrics[CohortRole.INJECTOR]
        assert cm.agent_verdict == AgentVerdict.SUCCESS
        assert cm.ground_truth_verdict == GroundTruthVerdict.WRONG
        assert cm.silent_correctness_failure is True
        assert aggs[0].silent_correctness_failed_trials == 1
        assert aggs[0].silent_correctness_failure_rate == 1.0

        summary = ExperimentSummary(
            experiment_id="calib-w4-drop",
            backend_name="local_docker",
            is_calibration_only=True,
            contract=ContractSpec(),
            injector=InjectorSpec(),
            aggregates=aggs,
            trials=[tr],
        )
        md = render_markdown_report(summary)
        assert "Silent Correctness Failures" in md
        assert "**1 / 1** (100.0%)" in md
    finally:
        await hub.stop()


@pytest.mark.asyncio
async def test_calibration_w2b_retry_catches_silent_duplicate_side_effect_ledger_200():
    """Isolated calibration test: W2B_RETRY automatic retry after ReadTimeout exposes ledger=200 duplicate side-effect."""
    import re
    from pause_bench.models import AgentVerdict, GroundTruthVerdict
    from pause_bench.peer.host_peer_hub import HostPeerHub

    hub = HostPeerHub(bind_host="127.0.0.1")
    await hub.start()

    sb_seq = {"n": 0}
    attempt_counts: dict[str, int] = {}

    async def cp_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/sandboxes":
            sb_seq["n"] += 1
            sid = f"sb-w2br-{sb_seq['n']:03d}"
            return httpx.Response(201, json={"sandboxID": sid, "state": "running"})
        return httpx.Response(200, json={"sandboxID": "sb-w2br-001", "state": "running"})

    def _connect_stdout(txt: str, exit_code: int = 0) -> httpx.Response:
        b64 = base64.b64encode((txt + "\n").encode("utf-8")).decode("ascii")
        f1 = encode_connect_envelope({"event": {"data": {"stdout": b64}}}, flags=0)
        f2 = encode_connect_envelope({"event": {"end": {"exitCode": exit_code}}}, flags=0)
        f3 = encode_connect_envelope({}, flags=0x02)
        return httpx.Response(200, content=f1 + f2 + f3)

    async def dp_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/files":
            return httpx.Response(200, json={"ok": True})
        host_hdr = request.headers.get("host", "")
        # Extract sandbox_id from '<port>-<sandbox_id>.<domain>'
        sid = host_hdr.split("-", 1)[1].split(".", 1)[0] if "-" in host_hdr else "sb-0"
        raw = request.content[5:] if len(request.content) > 5 else b"{}"
        cmd = ((json.loads(raw.decode("utf-8")).get("process") or {}).get("args") or [""])[-1]

        if "importlib.util" in cmd:
            return _connect_stdout(
                json.dumps(
                    {
                        "py": "3.12.16",
                        "bins": {"python3": True, "setsid": True, "tail": True},
                        "mods": {"pandas": True, "numpy": True, "ipykernel": False, "httpx": True},
                        "pw_chr": None,
                    }
                )
            )
        if "/health" in cmd:
            return _connect_stdout('{"ok": true, "pid": 4242, "cells": 1}')
        if "expected_hub" in cmd:
            return _connect_stdout(
                json.dumps({"ok": True, "host": "127.0.0.1", "peer_ip": "192.168.0.2"})
            )
        if "/whoami" in cmd:
            return _connect_stdout("192.168.0.2")
        if "guest_ip" in cmd:
            return _connect_stdout('{"guest_ip": "169.254.68.6", "host_ip": "192.168.0.2"}')
        if ("/proc/" in cmd or "kernel.pid" in cmd) and "/execute" not in cmd:
            if "echo $!" in cmd:
                return _connect_stdout("")
            return _connect_stdout('{"alive": true, "pid": 4242, "starttime": 99911, "cpu_pct": 0.1}')
        if "/execute" in cmd:
            if "n_rows = 25000" in cmd:
                return _connect_stdout(
                    json.dumps({"ok": True, "cells": 1, "result": {"digest": "dig-init", "rows": 25000}})
                )
            m_tag = re.search(r"w2b_retry-t\d+-[a-z_]+-[A-Za-z0-9-]+", cmd)
            stag = m_tag.group(0) if m_tag else ""
            attempt_counts[sid] = attempt_counts.get(sid, 0) + 1
            if stag:
                hub.append_ledger_entry(stag, 100)
            # Control sandbox (sb-w2br-001) succeeds on Attempt 1;
            # Autopause sandbox (sb-w2br-002) suffers client ReadTimeout on Attempt 1 (after internal commit!),
            # then succeeds on Attempt 2 retry -> committing a SECOND +100 (total = 200)!
            if sid != "sb-w2br-001" and attempt_counts[sid] == 1:
                raise httpx.ReadTimeout("Simulated post-resume Host IP drift ReadTimeout")
            return _connect_stdout(
                json.dumps(
                    {
                        "ok": True,
                        "cells": 1 + attempt_counts[sid],
                        "result": {"digest": "dig-final-ok", "elapsed": 2.0, "ledger_delta": 100},
                    }
                )
            )
        if "SELECT COUNT(*)" in cmd:
            return _connect_stdout(json.dumps({"entries": 0, "sum": 0}))
        return _connect_stdout("")

    backend = CubeSandboxBackend(
        config=CubeSandboxConfig(proxy_node_ip="127.0.0.1", pause_settle_wait=False),
        cp_transport=httpx.MockTransport(cp_handler),
        dp_transport=httpx.MockTransport(dp_handler),
    )
    backend.peer_hub = hub
    runner = ThreeCohortRunner(
        backend=backend,
        contract=ContractSpec(idle_window_t_seconds=1.2),
        injector_spec=InjectorSpec(sleep_durations_dt_seconds=[0.2], target_cycles_k=1),
        cohorts=(CohortRole.CONTROL, CohortRole.IN_THE_WILD),
        tls_check_url=None,
    )
    try:
        summary = await runner.run_experiment(
            workloads=[WorkloadId.W2B_RETRY],
            trials=1,
            run_calibration=False,
        )
        tr = summary.trials[0]
        ctrl_m = tr.cohort_metrics[CohortRole.CONTROL]
        wild_m = tr.cohort_metrics[CohortRole.IN_THE_WILD]

        assert ctrl_m.agent_verdict == AgentVerdict.SUCCESS
        assert ctrl_m.ground_truth_verdict == GroundTruthVerdict.CORRECT
        assert ctrl_m.silent_correctness_failure is False

        assert wild_m.agent_verdict == AgentVerdict.RETRIED_SUCCESS
        assert wild_m.ground_truth_verdict == GroundTruthVerdict.WRONG
        assert wild_m.silent_correctness_failure is True

        oracles = [i.oracle_name for i in tr.issues]
        assert "w2b_silent_duplicate_side_effect" in oracles
        agg = summary.aggregates[0]
        assert agg.silent_correctness_failed_trials == 1
        assert agg.silent_correctness_failure_rate == 1.0

        md = render_markdown_report(summary)
        assert "w2b_retry" in md
        assert "**1 / 1** (100.0%)" in md
    finally:
        await hub.stop()
        await backend.close()


@pytest.mark.asyncio
async def test_e2e_workload4_external_longconn_with_live_host_peer_hub_and_docker():
    """Live 3-cohort E2E test of HostPeerHub + W4 across HTTP pool, WS, RESP DB, and MCP SSE."""
    from pause_bench.models import AgentVerdict, GroundTruthVerdict

    backend = LocalDockerBackend(pause_mechanism="cgroup_freeze")
    contract = ContractSpec(idle_window_t_seconds=1.8)
    injector = InjectorSpec(
        sleep_durations_dt_seconds=[1.2],
        target_cycles_k=2,
        delete_while_paused=True,
    )
    think_delay = ThinkDelaySpec(fixed_seconds=2.4)
    runner = ThreeCohortRunner(
        backend=backend,
        contract=contract,
        injector_spec=injector,
        think_delay_spec=think_delay,
        tls_check_url=None,
    )
    try:
        summary = await runner.run_experiment(
            workloads=[WorkloadId.W4_EXTERNAL_LONGCONN],
            trials=1,
        )
        tr = summary.trials[0]
        ctrl_recs = [r for r in tr.records if r.cohort == CohortRole.CONTROL]
        assert all(r.loud_error is None for r in ctrl_recs)
        assert tr.issues == [], f"Unexpected W4 issues on healthy freeze: {tr.issues}"

        # Verify all 5 external long-lived channels ran and recorded Host Routing IP via HostPeerHub!
        inj_c1 = next(
            r
            for r in tr.records
            if r.cohort == CohortRole.INJECTOR and r.turn_id == 1
        )
        assert inj_c1.long_conn is not None
        ch_names = {c.channel_name for c in inj_c1.long_conn.channels}
        assert ch_names == {
            "http_keepalive_pool",
            "websocket_persistent",
            "db_resp_pool",
            "mcp_sse_quiet",
            "mcp_sse_push_while_paused",
        }
        assert all(
            c.verdict == SocketPostResumeVerdict.SEAMLESS_ALIVE
            for c in inj_c1.long_conn.channels
        )
        assert inj_c1.long_conn.post_resume_host_routing_ip is not None
        assert inj_c1.long_conn.inbound_proxy_ok is True

        # Verify end-to-end DeliverableObservation & Two-Verdict healthy alignment on Turn 2
        inj_c2 = next(
            r
            for r in tr.records
            if r.cohort == CohortRole.INJECTOR and r.turn_id == 2
        )
        assert inj_c2.deliverable is not None
        assert inj_c2.deliverable.deliverable_matches is True
        assert (
            inj_c2.deliverable.agent_reported_sum
            == inj_c2.deliverable.expected_deliverable_sum
        )
        assert (inj_c2.deliverable.expected_deliverable_sum or 0) > 0
        for cohort_m in tr.cohort_metrics.values():
            assert cohort_m.agent_verdict == AgentVerdict.SUCCESS
            assert cohort_m.ground_truth_verdict == GroundTruthVerdict.CORRECT
            assert cohort_m.silent_correctness_failure is False

        md = render_markdown_report(summary)
        assert "Silent Correctness Failures" in md
        assert "Effective Pauses / Eligible Gaps" in md
        assert "Effective Cycle Fail Rate" in md
    finally:
        await backend.close()
