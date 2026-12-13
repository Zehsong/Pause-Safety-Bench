"""Workload 5: Stock Unmodified Official PyPI `mcp==1.26.0` SDK Validation (`w5_unmodified_mcp_sdk`).

Runs an unmodified official `mcp==1.26.0` (`MCP 2025-11-25` Streamable HTTP) `ClientSession` +
`streamable_http_client` inside the sandbox against an official `mcp==1.26.0` Streamable HTTP
server (`McpSdkHostServer`) on the benchmark host:
- At Turn 0, asserts negotiated protocol version (`"2025-11-25"`), lists the 6 exact child resource
  URIs (`mcp://pause-bench/<session_tag>/events/ev-c{1..3}-{during,post}`), subscribes to all 6
  exact URIs via `session.subscribe_resource(...)`, and verifies the standalone `GET /mcp` SSE
  stream (`_GET_stream`) is open on the server before Turn 1 begins.
- Across `k = 3` True-Idle gaps, the host publishes 6 `notifications/resources/updated` updates
  only to the subscribed session (`ev-c{c}-during` mid-gap/pause and `ev-c{c}-post` post-gap),
  while the guest executes 3 `session.call_tool("ack_turn_checkpoint", ...)` calls with ZERO
  custom retry, reconnect, or error-swallowing wrappers.
- Keeps client verdict (`sdk_tool_calls_ok` & `agent_verdict`) strictly independent of external
  commits/events, applies a `500 ms` primary deadline followed by a `+2,000 ms` bounded follow-up
  window (`2,500 ms` total > `1,000 ms` SDK `DEFAULT_RECONNECTION_DELAY_MS`) before closing
  `ClientSession`, and grades completeness out-of-band across all 5 conditions (missing, duplicate,
  unexpected, exact ordering, and exact ordered checkpoint commits).
"""

from __future__ import annotations

import asyncio
import json
import random
import shlex
import time

from pause_bench.backends.base import SandboxInstance
from pause_bench.contract.tracker import sample_think_delay
from pause_bench.models import (
    AgentVerdict,
    CheckpointRecord,
    CohortRole,
    GroundTruthVerdict,
    InjectorSubmode,
    NetworkSliceObservation,
    WorkloadId,
)
from pause_bench.oracles.invariants import collect_process_continuity
from pause_bench.peer.host_peer_hub import HostPeerHub
from pause_bench.peer.mcp_sdk_server import (
    McpSdkHostServer,
    grade_w5_deliverable,
)
from pause_bench.workloads.base import BaseWorkload, CohortCycleStats

W5_DIR = "/workspace/w5_mcp_sdk"
W5_PID_FILE = f"{W5_DIR}/daemon.pid"
W5_LOG_FILE = f"{W5_DIR}/daemon.log"
W5_CONTROL_PORT = 8899

# Pure stock `mcp==1.26.0` client daemon running on a single asyncio event loop.
# Owns zero custom reconnect, retry, or error-swallowing logic around `streamable_http_client`
# or `ClientSession`.
W5_MCP_CLIENT_DAEMON_CODE = """\
import asyncio
import hashlib
import importlib.metadata
import json
import os
import time

import anyio.lowlevel
import mcp.types as types
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from pydantic import AnyUrl

MCP_URL = os.environ["W5_MCP_URL"]
SESSION_TAG = os.environ["W5_SESSION_TAG"]
STATE_SEED = os.environ.get("W5_STATE_SEED", "w5-seed")
EXPECTED_URIS = json.loads(os.environ["W5_EXPECTED_URIS_JSON"])
PRIMARY_DEADLINE_S = float(os.environ.get("W5_PRIMARY_DEADLINE_S", "0.5"))
FOLLOWUP_WINDOW_S = float(os.environ.get("W5_FOLLOWUP_WINDOW_S", "2.0"))
TOOL_CALL_TIMEOUT_S = float(os.environ.get("W5_TOOL_CALL_TIMEOUT_S", "45.0"))

MCP_SDK_VERSION = importlib.metadata.version("mcp")


class W5ClientRuntime:
    def __init__(self):
        self.turn_counter = 0
        self.state_token = hashlib.sha256(STATE_SEED.encode("utf-8")).hexdigest()
        self.session = None
        self.get_session_id = None
        self.session_task = None
        self.ready_evt = asyncio.Event()
        self.close_evt = asyncio.Event()
        self.startup_error = None

        self.negotiated_protocol_version = None
        self.resources_subscribe_advertised = False
        self.subscription_accepted = False
        self.subscribed_uris = []
        self.sdk_tool_calls_ok = True
        self.sdk_tool_calls_succeeded = 0
        self.received_event_ids = []
        self.received_timestamps = []
        self.observed_sdk_stream_exceptions = []

    async def _on_message(self, message):
        # Preserve stock ClientSession._default_message_handler semantics verbatim:
        # record ResourceUpdatedNotification URIs without swallowing or altering exceptions.
        if isinstance(message, types.ServerNotification):
            root = message.root
            if isinstance(root, types.ResourceUpdatedNotification):
                uri_str = str(root.params.uri)
                prefix = f"mcp://pause-bench/{SESSION_TAG}/events/"
                if uri_str.startswith(prefix):
                    eid = uri_str[len(prefix):]
                else:
                    eid = uri_str.rsplit("/", 1)[-1]
                self.received_event_ids.append(eid)
                self.received_timestamps.append(time.time())
        elif isinstance(message, Exception):
            self.observed_sdk_stream_exceptions.append(
                f"{type(message).__name__}: {message}"
            )
        await anyio.lowlevel.checkpoint()

    async def _session_lifecycle(self):
        try:
            async with streamable_http_client(MCP_URL) as (
                read_stream,
                write_stream,
                get_session_id,
            ):
                self.get_session_id = get_session_id
                async with ClientSession(
                    read_stream,
                    write_stream,
                    message_handler=self._on_message,
                ) as session:
                    self.session = session
                    init_res = await asyncio.wait_for(
                        session.initialize(), timeout=TOOL_CALL_TIMEOUT_S
                    )
                    self.negotiated_protocol_version = str(init_res.protocolVersion)
                    self.resources_subscribe_advertised = bool(
                        init_res.capabilities
                        and init_res.capabilities.resources
                        and init_res.capabilities.resources.subscribe
                    )
                    listed = await asyncio.wait_for(
                        session.list_resources(), timeout=TOOL_CALL_TIMEOUT_S
                    )
                    available = {str(r.uri) for r in listed.resources}
                    missing_defs = [u for u in EXPECTED_URIS if u not in available]
                    if missing_defs:
                        raise RuntimeError(
                            f"Expected W5 resource URIs missing from list_resources: {missing_defs}"
                        )
                    for u in EXPECTED_URIS:
                        await asyncio.wait_for(
                            session.subscribe_resource(AnyUrl(u)),
                            timeout=TOOL_CALL_TIMEOUT_S,
                        )
                        self.subscribed_uris.append(u)
                    self.subscription_accepted = (
                        self.resources_subscribe_advertised
                        and len(self.subscribed_uris) == len(EXPECTED_URIS)
                    )
                    self.ready_evt.set()
                    await self.close_evt.wait()
        except Exception as exc:
            self.startup_error = f"{type(exc).__name__}: {exc}"
            self.ready_evt.set()
        finally:
            self.session = None

    async def handle_init(self):
        if self.session_task is None:
            self.session_task = asyncio.create_task(self._session_lifecycle())
        await self.ready_evt.wait()
        if self.startup_error is not None or self.session is None:
            return 500, {
                "ok": False,
                "error": self.startup_error or "ClientSession failed to initialize",
                "mcp_sdk_version": MCP_SDK_VERSION,
            }
        self.turn_counter = 0
        self.state_token = hashlib.sha256(f"{STATE_SEED}:0".encode("utf-8")).hexdigest()
        mcp_sid = self.get_session_id() if self.get_session_id else None
        return 200, {
            "ok": True,
            "turn": 0,
            "ram_token": self.state_token,
            "mcp_sdk_version": MCP_SDK_VERSION,
            "negotiated_protocol_version": self.negotiated_protocol_version,
            "mcp_session_id": mcp_sid,
            "resources_subscribe_advertised": self.resources_subscribe_advertised,
            "subscription_accepted": self.subscription_accepted,
            "subscribed_count": len(self.subscribed_uris),
        }

    async def handle_step(self, req):
        cycle = int(req["turn"])
        if self.session is None:
            self.sdk_tool_calls_ok = False
            return 200, {
                "ok": False,
                "turn": cycle,
                "error_type": "SessionClosedError",
                "error": self.startup_error or "MCP ClientSession is not open",
            }
        t0 = time.monotonic()
        try:
            # Zero custom retry, reconnect, or exception swallowing around stock ClientSession.call_tool!
            res = await asyncio.wait_for(
                self.session.call_tool(
                    "ack_turn_checkpoint",
                    {"session_tag": SESSION_TAG, "turn": cycle},
                ),
                timeout=TOOL_CALL_TIMEOUT_S,
            )
            call_ms = round((time.monotonic() - t0) * 1000.0, 2)
        except Exception as exc:
            call_ms = round((time.monotonic() - t0) * 1000.0, 2)
            self.sdk_tool_calls_ok = False
            return 200, {
                "ok": False,
                "turn": cycle,
                "call_latency_ms": call_ms,
                "error_type": type(exc).__name__,
                "error": f"{type(exc).__name__}: {exc}",
                "received_count_so_far": len(self.received_event_ids),
            }

        if getattr(res, "isError", False):
            self.sdk_tool_calls_ok = False
            return 200, {
                "ok": False,
                "turn": cycle,
                "call_latency_ms": call_ms,
                "error_type": "McpToolIsError",
                "error": f"CallToolResult.isError=True: {res.content}",
                "received_count_so_far": len(self.received_event_ids),
            }

        self.sdk_tool_calls_succeeded += 1
        self.turn_counter = cycle
        self.state_token = hashlib.sha256(
            f"{self.state_token}:c{cycle}".encode("utf-8")
        ).hexdigest()
        return 200, {
            "ok": True,
            "turn": self.turn_counter,
            "ram_token": self.state_token,
            "call_latency_ms": call_ms,
            "sdk_tool_calls_succeeded": self.sdk_tool_calls_succeeded,
            "sdk_tool_calls_ok": self.sdk_tool_calls_ok,
            "received_so_far": list(self.received_event_ids),
        }

    async def handle_finalize(self):
        # 1. Primary 500ms observation deadline on live ClientSession
        await asyncio.sleep(PRIMARY_DEADLINE_S)
        at_500ms = list(self.received_event_ids)

        # 2. Keep session open for bounded follow-up (> 1,000ms SDK DEFAULT_RECONNECTION_DELAY_MS)
        # so late arrivals after ordinary SDK GET auto-reconnect remain observable!
        await asyncio.sleep(FOLLOWUP_WINDOW_S)
        after_followup = list(self.received_event_ids)

        mcp_sid = self.get_session_id() if self.get_session_id else None
        self.close_evt.set()
        if self.session_task is not None:
            try:
                await asyncio.wait_for(self.session_task, timeout=4.0)
            except Exception:
                pass

        return 200, {
            "ok": True,
            "mcp_sdk_version": MCP_SDK_VERSION,
            "negotiated_protocol_version": self.negotiated_protocol_version,
            "mcp_session_id": mcp_sid,
            "subscription_accepted": self.subscription_accepted,
            "subscribed_count": len(self.subscribed_uris),
            "sdk_tool_calls_ok": self.sdk_tool_calls_ok,
            "sdk_tool_calls_succeeded": self.sdk_tool_calls_succeeded,
            "delivered_at_500ms_event_ids": at_500ms,
            "delivered_after_followup_event_ids": after_followup,
            "observed_sdk_stream_exceptions": list(self.observed_sdk_stream_exceptions),
        }


RUNTIME = W5ClientRuntime()


async def handle_ctrl_conn(reader, writer):
    try:
        raw_head = await asyncio.wait_for(reader.readuntil(b"\\r\\n\\r\\n"), timeout=15.0)
        head_txt = raw_head.decode("iso-8859-1", errors="replace")
        lines = head_txt.split("\\r\\n")
        parts = lines[0].split(" ")
        method = parts[0].upper()
        path = parts[1]
        headers = {}
        for h in lines[1:]:
            if ":" in h:
                k, v = h.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        clen = int(headers.get("content-length", "0") or "0")
        body = await asyncio.wait_for(reader.readexactly(clen), timeout=15.0) if clen > 0 else b""
        req = json.loads(body.decode("utf-8") or "{}") if body else {}

        if method == "GET" and path == "/health":
            code, payload = 200, {
                "ok": True,
                "pid": os.getpid(),
                "turn": RUNTIME.turn_counter,
                "mcp_sdk_version": MCP_SDK_VERSION,
            }
        elif method == "POST" and path == "/init":
            code, payload = await RUNTIME.handle_init()
        elif method == "POST" and path == "/step":
            code, payload = await RUNTIME.handle_step(req)
        elif method == "POST" and path == "/finalize":
            code, payload = await RUNTIME.handle_finalize()
        else:
            code, payload = 404, {"ok": False, "error": f"not_found:{path}"}

        raw_body = json.dumps(payload).encode("utf-8")
        status_str = "200 OK" if code == 200 else f"{code} Error"
        resp = (
            f"HTTP/1.1 {status_str}\\r\\n"
            f"Content-Type: application/json\\r\\n"
            f"Content-Length: {len(raw_body)}\\r\\n"
            f"Connection: close\\r\\n\\r\\n"
        ).encode("ascii") + raw_body
        writer.write(resp)
        await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    ctrl_port = int(os.environ.get("W5_CONTROL_PORT", "8899"))
    srv = await asyncio.start_server(handle_ctrl_conn, "127.0.0.1", ctrl_port)
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
"""


async def _call_w5_daemon(
    sandbox: SandboxInstance,
    method: str,
    path: str,
    payload: dict | None = None,
    *,
    timeout: float = 60.0,
) -> tuple[dict, float]:
    ctrl_port = int(getattr(sandbox, "local_control_port", W5_CONTROL_PORT))
    body_json = json.dumps(payload or {})
    py = (
        "import json, urllib.request\n"
        f"data = {body_json!r}.encode('utf-8') if {method.upper()!r} == 'POST' else None\n"
        f"req = urllib.request.Request('http://127.0.0.1:{ctrl_port}{path}', data=data, "
        f"headers={{'Content-Type': 'application/json'}}, method={method.upper()!r})\n"
        f"with urllib.request.urlopen(req, timeout={max(3.0, timeout - 2.0)}) as r:\n"
        "    print(r.read().decode('utf-8'))\n"
    )
    res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=timeout)
    if res.exit_code != 0 or not res.stdout.strip():
        raise RuntimeError(
            f"w5_mcp_client_daemon {method} {path} failed (rc={res.exit_code}): "
            f"{(res.stderr or res.stdout).strip()[:280]}"
        )
    return json.loads(res.stdout.strip().splitlines()[-1]), res.duration_ms


class Workload5UnmodifiedMcpSdk(BaseWorkload):
    """Workload 5: Stock unmodified `mcp==1.26.0` SDK across True-Idle pause cycles."""

    workload_id = WorkloadId.W5_UNMODIFIED_MCP_SDK

    def _compute_matched_control_sleep(self, cycle: int, wild_rng: random.Random) -> float:
        """Sleep Control ① for max(wild_delay, T + Δt) so Control ① idles at least as long as ② & ③."""
        wild_d = sample_think_delay(
            self.think_delay_spec, self.contract.idle_window_t_seconds, wild_rng
        )
        if self.injector_spec.submode == InjectorSubmode.BOUNDARY_ARRIVAL:
            offs = self.injector_spec.boundary_offsets_seconds or [-0.5, 0.0, 0.5]
            eps = float(offs[(cycle - 1) % len(offs)])
            inj_total = max(0.1, self.contract.idle_window_t_seconds + eps)
        else:
            dts = self.injector_spec.sleep_durations_dt_seconds or [4.0]
            inj_dt = float(dts[(cycle - 1) % len(dts)])
            inj_total = self.contract.idle_window_t_seconds + inj_dt
        return max(wild_d, inj_total)

    async def _ensure_mcp_server(self) -> tuple[McpSdkHostServer, bool]:
        existing: McpSdkHostServer | None = getattr(self.backend, "mcp_sdk_server", None)
        if existing is not None:
            return existing, False
        # Guard concurrent cohort startup within the same trial with an asyncio lock on backend
        lock: asyncio.Lock | None = getattr(self.backend, "_mcp_srv_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            setattr(self.backend, "_mcp_srv_lock", lock)
        async with lock:
            existing = getattr(self.backend, "mcp_sdk_server", None)
            if existing is not None:
                return existing, False
            srv = McpSdkHostServer(idle_timeout_seconds=3600.0)
            await srv.start()
            setattr(self.backend, "mcp_sdk_server", srv)
            return srv, True

    async def run_cohort_trajectory(
        self,
        trial_id: int,
        cohort: CohortRole,
        seed: int,
    ) -> tuple[list[CheckpointRecord], CohortCycleStats]:
        rng = random.Random(seed)
        control_shadow_rng = random.Random(seed)
        records: list[CheckpointRecord] = []
        stats = CohortCycleStats()
        autopause_on = self.cohort_uses_native_autopause(cohort)
        never_timeout = cohort == CohortRole.CONTROL

        mcp_srv, created_local_srv = await self._ensure_mcp_server()
        hub: HostPeerHub | None = getattr(self.backend, "peer_hub", None)

        try:
            sandbox = await self.backend.create_sandbox(
                cohort=cohort,
                contract=self.contract,
                metadata={"workload": self.workload_id.value, "trial": str(trial_id)},
                autopause_on=autopause_on,
                never_timeout_preferred=never_timeout,
            )
        except Exception as exc:
            if created_local_srv and len(records) == 0:
                pass
            stats.failed_cycles = 1
            stats.agent_verdict = AgentVerdict.ERROR
            stats.ground_truth_verdict_hint = GroundTruthVerdict.WRONG
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w5_turn_0_initialized",
                    wall_timestamp=time.time(),
                    loud_error=str(exc),
                    loud_error_stage="create",
                )
            )
            return records, stats

        total_cycles = self.injector_spec.target_cycles_k
        expected_turns = tuple(range(1, total_cycles + 1))
        expected_events = tuple(
            eid
            for c in expected_turns
            for eid in (f"ev-c{c}-during", f"ev-c{c}-post")
        )
        session_tag = f"w5-t{trial_id}-{cohort.value}-{sandbox.sandbox_id[-6:]}"
        registered_uris = mcp_srv.register_trial_session(session_tag, expected_events)
        state_seed = f"w5-trial-{trial_id}"
        current_cycle_idx = 0

        followup_s = float(
            (self.extra_config.get("w5") or {}).get("followup_window_seconds", 2.0)
        )
        primary_deadline_s = float(
            (self.extra_config.get("w5") or {}).get("primary_deadline_seconds", 0.5)
        )

        try:
            from pause_bench.preflight import ensure_sandbox_dependencies

            await ensure_sandbox_dependencies(
                sandbox,
                [self.workload_id],
                auto_install=self.auto_install_deps,
                template_label=self.backend.name,
            )

            if hub is not None:
                ep = await hub.resolve_for_sandbox(sandbox)
                sandbox._resolved_peer_host = ep.host
                peer_host = ep.host
                initial_host_ip = ep.initial_observed_peer_ip
            else:
                peer_host, initial_host_ip = await mcp_srv.resolve_host_for_sandbox(sandbox)
                sandbox._resolved_peer_host = peer_host

            mcp_url = f"http://{peer_host}:{mcp_srv.port}/mcp"

            await sandbox.exec_command(f"rm -rf {W5_DIR} && mkdir -p {W5_DIR}")
            await sandbox.write_file(
                f"{W5_DIR}/w5_mcp_client_daemon.py", W5_MCP_CLIENT_DAEMON_CODE
            )
            ctrl_port = int(getattr(sandbox, "local_control_port", W5_CONTROL_PORT))
            env_exports = (
                f"W5_CONTROL_PORT={ctrl_port} "
                f"W5_MCP_URL={shlex.quote(mcp_url)} "
                f"W5_SESSION_TAG={shlex.quote(session_tag)} "
                f"W5_STATE_SEED={shlex.quote(state_seed)} "
                f"W5_EXPECTED_URIS_JSON={shlex.quote(json.dumps(registered_uris))} "
                f"W5_PRIMARY_DEADLINE_S={primary_deadline_s} "
                f"W5_FOLLOWUP_WINDOW_S={followup_s}"
            )
            await sandbox.exec_command(
                f"if command -v setsid >/dev/null 2>&1; then "
                f"setsid env {env_exports} python3 -u {W5_DIR}/w5_mcp_client_daemon.py </dev/null > {W5_LOG_FILE} 2>&1 & "
                f"else nohup env {env_exports} python3 -u {W5_DIR}/w5_mcp_client_daemon.py </dev/null > {W5_LOG_FILE} 2>&1 & fi; "
                f"echo $! > {W5_PID_FILE}",
                cwd=W5_DIR,
            )

            ready = False
            for _ in range(30):
                try:
                    h_res, _ = await _call_w5_daemon(
                        sandbox, "GET", "/health", timeout=4.0
                    )
                    if h_res.get("ok"):
                        ready = True
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.2)
            if not ready:
                raise RuntimeError(
                    f"w5_mcp_client_daemon failed to start on 127.0.0.1:{ctrl_port}"
                )

            init_res, _ = await _call_w5_daemon(
                sandbox, "POST", "/init", timeout=25.0
            )
            if not init_res.get("ok"):
                raise RuntimeError(f"W5 MCP ClientSession /init failed: {init_res}")

            get_stream_ready = await mcp_srv.wait_for_standalone_get_stream(
                session_tag, timeout=4.0
            )
            proc0 = await collect_process_continuity(
                sandbox,
                "w5_mcp_client_daemon",
                pid_file=W5_PID_FILE,
                ram_token=init_res.get("ram_token"),
                ram_counter=0,
            )

            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w5_turn_0_initialized",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    process=proc0,
                    custom_digest=init_res.get("ram_token"),
                    custom_metrics={
                        "mcp_url": mcp_url,
                        "mcp_sdk_version": init_res.get("mcp_sdk_version"),
                        "negotiated_protocol_version": init_res.get(
                            "negotiated_protocol_version"
                        ),
                        "mcp_session_id": init_res.get("mcp_session_id"),
                        "resources_subscribe_advertised": init_res.get(
                            "resources_subscribe_advertised"
                        ),
                        "subscription_accepted": init_res.get("subscription_accepted"),
                        "subscribed_count": init_res.get("subscribed_count"),
                        "standalone_get_stream_ready": get_stream_ready,
                        "initial_host_routing_ip": initial_host_ip,
                    },
                )
            )

            broke_loudly = False
            for cycle in range(1, total_cycles + 1):
                current_cycle_idx = cycle
                matched_ctrl_sleep = self._compute_matched_control_sleep(
                    cycle, control_shadow_rng
                )

                async def _publish_during_gap(_is_paused: bool) -> None:
                    await mcp_srv.publish_resource_update(
                        session_tag, f"ev-c{cycle}-during"
                    )

                outcome = await self.execute_inter_turn_gap(
                    sandbox,
                    cohort,
                    cycle,
                    rng,
                    during_pause_hook=_publish_during_gap,
                    control_sleep_seconds=matched_ctrl_sleep,
                )
                stats.record_outcome_metadata(outcome)

                if outcome.loud_error:
                    broke_loudly = True
                    stats.failed_cycles += 1
                    stats.agent_verdict = (
                        AgentVerdict.TIMEOUT
                        if "timeout" in outcome.loud_error.lower()
                        else AgentVerdict.ERROR
                    )
                    stats.ground_truth_verdict_hint = GroundTruthVerdict.WRONG
                    records.append(
                        CheckpointRecord(
                            trial_id=trial_id,
                            workload_id=self.workload_id,
                            cohort=cohort,
                            turn_id=cycle,
                            checkpoint_id=f"w5_turn_{cycle}_post_resume",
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

                await mcp_srv.publish_resource_update(
                    session_tag, f"ev-c{cycle}-post"
                )

                step_res, step_lat_ms = await _call_w5_daemon(
                    sandbox,
                    "POST",
                    "/step",
                    payload={"turn": cycle},
                    timeout=55.0,
                )

                host_ip_changed = bool(
                    outcome.pre_pause_host_ip
                    and outcome.post_resume_host_ip
                    and outcome.pre_pause_host_ip != outcome.post_resume_host_ip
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
                    host_routing_ip_changed=host_ip_changed,
                )

                if not step_res.get("ok"):
                    broke_loudly = True
                    if cohort != CohortRole.CONTROL and outcome.paused_executed:
                        stats.failed_cycles += 1
                    err_msg = str(step_res.get("error") or "MCP call_tool failed")
                    stats.agent_verdict = (
                        AgentVerdict.TIMEOUT
                        if any(
                            k in err_msg.lower()
                            for k in ("timeout", "timed out", "deadline")
                        )
                        else AgentVerdict.ERROR
                    )
                    stats.ground_truth_verdict_hint = GroundTruthVerdict.WRONG
                    records.append(
                        CheckpointRecord(
                            trial_id=trial_id,
                            workload_id=self.workload_id,
                            cohort=cohort,
                            turn_id=cycle,
                            checkpoint_id=f"w5_turn_{cycle}_post_resume",
                            pause_cycle_index=cycle,
                            actually_paused=outcome.paused_executed,
                            wall_timestamp=time.time(),
                            loud_error=f"Stock MCP ClientSession.call_tool error: {err_msg}",
                            loud_error_stage="exec",
                            network=net_obs,
                            control_plane=outcome.control_plane,
                            custom_metrics=step_res,
                        )
                    )
                    break

                proc_obs = await collect_process_continuity(
                    sandbox,
                    "w5_mcp_client_daemon",
                    pid_file=W5_PID_FILE,
                    ram_token=step_res.get("ram_token"),
                    ram_counter=step_res.get("turn"),
                )
                call_lat = float(step_res.get("call_latency_ms") or step_lat_ms)
                mid_turn_obs = await self.capture_mid_turn_end(
                    sandbox,
                    mt_ctx,
                    warm_step_latency_ms=call_lat,
                    subsequent_step_latencies_ms=[call_lat],
                )

                if cohort != CohortRole.CONTROL and outcome.paused_executed:
                    stats.completed_cycles += 1

                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=cycle,
                        checkpoint_id=f"w5_turn_{cycle}_post_resume",
                        pause_cycle_index=cycle,
                        actually_paused=outcome.paused_executed,
                        wall_timestamp=time.time(),
                        process=proc_obs,
                        network=net_obs,
                        control_plane=outcome.control_plane,
                        mid_turn_activity=mid_turn_obs,
                        custom_digest=step_res.get("ram_token"),
                        custom_metrics={
                            "call_latency_ms": call_lat,
                            "sdk_tool_calls_succeeded": step_res.get(
                                "sdk_tool_calls_succeeded"
                            ),
                            "received_so_far": step_res.get("received_so_far"),
                        },
                    )
                )

            if not broke_loudly and records:
                fin_res, _ = await _call_w5_daemon(
                    sandbox,
                    "POST",
                    "/finalize",
                    timeout=max(20.0, primary_deadline_s + followup_s + 12.0),
                )
                truth = mcp_srv.truth_recorder.get_or_create(session_tag)
                sdk_calls_ok = bool(fin_res.get("sdk_tool_calls_ok", True))
                sdk_calls_cnt = int(fin_res.get("sdk_tool_calls_succeeded", 0))
                deliv_obs = grade_w5_deliverable(
                    truth=truth,
                    expected_turn_ids=expected_turns,
                    sdk_tool_calls_ok=sdk_calls_ok,
                    sdk_tool_calls_succeeded=sdk_calls_cnt,
                    mcp_sdk_version=fin_res.get("mcp_sdk_version"),
                    negotiated_protocol_version=fin_res.get(
                        "negotiated_protocol_version"
                    ),
                    subscription_accepted=bool(fin_res.get("subscription_accepted")),
                    delivered_at_500ms_event_ids=list(
                        fin_res.get("delivered_at_500ms_event_ids") or []
                    ),
                    delivered_after_followup_event_ids=list(
                        fin_res.get("delivered_after_followup_event_ids") or []
                    ),
                )
                # Attach session-wide deliverable to a dedicated pause_cycle_index=0 finalize record
                # (or records[-1]) while keeping client verdict strictly independent of external truth!
                records[-1].deliverable = deliv_obs
                records[-1].custom_metrics["observed_sdk_stream_exceptions"] = fin_res.get(
                    "observed_sdk_stream_exceptions", []
                )
                stats.agent_verdict = (
                    AgentVerdict.SUCCESS if sdk_calls_ok else AgentVerdict.ERROR
                )
                stats.ground_truth_verdict_hint = (
                    GroundTruthVerdict.CORRECT
                    if deliv_obs.deliverable_matches
                    else GroundTruthVerdict.WRONG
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
            log_tail = ""
            try:
                lg = await sandbox.exec_command(
                    f"tail -n 25 {shlex.quote(W5_LOG_FILE)} 2>/dev/null || true",
                    timeout=4.0,
                )
                if lg.stdout.strip():
                    log_tail = f" [daemon.log: {lg.stdout.strip()[-260:]}]"
            except Exception:
                pass
            err_txt = f"{type(exc).__name__}: {exc}".rstrip(": ") + log_tail
            paused_so_far = bool(
                cohort != CohortRole.CONTROL and current_cycle_idx >= 1
            )
            if paused_so_far:
                stats.failed_cycles += 1
            stats.agent_verdict = (
                AgentVerdict.TIMEOUT
                if ("timeout" in err_txt.lower() or "timed out" in err_txt.lower())
                else AgentVerdict.ERROR
            )
            stats.ground_truth_verdict_hint = GroundTruthVerdict.WRONG
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=current_cycle_idx,
                    checkpoint_id="unexpected_workload_exception",
                    pause_cycle_index=current_cycle_idx,
                    actually_paused=paused_so_far,
                    wall_timestamp=time.time(),
                    loud_error=err_txt,
                    loud_error_stage="exec",
                )
            )
            await sandbox.kill()

        return records, stats
