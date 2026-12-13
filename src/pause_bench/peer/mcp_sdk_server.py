"""Official pinned `mcp==1.26.0` Streamable HTTP server & out-of-band 5-condition truth grader for W5.

In `mcp==1.26.0` (`MCP 2025-11-25` Streamable HTTP):
- `mcp.server.lowlevel.server.Server.get_capabilities()` hardcodes `resources.subscribe=False`
  even when `@server.subscribe_resource()` is registered (and `FastMCP` omits `@subscribe_resource`).
- `SubscribableMcpServer` explicitly advertises `resources.subscribe=True` when a `SubscribeRequest`
  handler is registered, defines the 6 exact child resource URIs as real resources, and sends
  `notifications/resources/updated` ONLY to the session subscribed to that exact URI over the
  standalone `GET /mcp` SSE stream (`GET_STREAM_KEY = "_GET_stream"`).
- `ExternalMcpTruthRecorder` and `grade_w5_deliverable` sit strictly outside the client execution
  path so client `sdk_tool_calls_ok` remains independent of external commit/event discrepancies.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.metadata
import json
import shlex
import socket
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import mcp.types as types
import uvicorn
from mcp.server.lowlevel.helper_types import ReadResourceContents
from mcp.server.lowlevel.server import NotificationOptions
from mcp.server.lowlevel.server import Server as LowLevelMCPServer
from mcp.server.session import ServerSession
from mcp.server.streamable_http import GET_STREAM_KEY
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import AnyUrl
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Mount, Route
from starlette.types import Receive, Scope, Send

from pause_bench.models import DeliverableObservation
from pause_bench.peer.host_peer_hub import discover_host_ipv4_candidates

if TYPE_CHECKING:
    from pause_bench.backends.base import SandboxInstance

EXPECTED_W5_TURN_IDS: tuple[int, ...] = (1, 2, 3)
EXPECTED_W5_EVENT_IDS: tuple[str, ...] = (
    "ev-c1-during",
    "ev-c1-post",
    "ev-c2-during",
    "ev-c2-post",
    "ev-c3-during",
    "ev-c3-post",
)


def get_installed_mcp_version() -> str:
    """Return installed `mcp` package version via `importlib.metadata.version('mcp')`."""
    return importlib.metadata.version("mcp")


def build_w5_event_resource_uri(session_tag: str, event_id: str) -> str:
    """Return the exact child resource URI subscribed by the client and updated by the server."""
    return f"mcp://pause-bench/{session_tag}/events/{event_id}"


def all_w5_resource_uris_for_session(
    session_tag: str,
    event_ids: tuple[str, ...] = EXPECTED_W5_EVENT_IDS,
) -> list[str]:
    return [build_w5_event_resource_uri(session_tag, eid) for eid in event_ids]


class SubscribableMcpServer(LowLevelMCPServer[Any, Request]):
    """Official low-level MCP `Server` advertising `resources.subscribe=True` when registered."""

    def get_capabilities(
        self,
        notification_options: NotificationOptions,
        experimental_capabilities: dict[str, dict[str, Any]],
    ) -> types.ServerCapabilities:
        caps = super().get_capabilities(notification_options, experimental_capabilities)
        if caps.resources is not None and types.SubscribeRequest in self.request_handlers:
            caps.resources.subscribe = True
        return caps


@dataclass
class CommittedCheckpointRecord:
    turn: int
    mcp_session_id: str
    host_timestamp: float


@dataclass
class SessionGroundTruthState:
    session_tag: str
    registered_uris: list[str] = field(default_factory=list)
    subscribed_uris: set[str] = field(default_factory=set)
    published_event_ids: list[str] = field(default_factory=list)
    published_timestamps: list[float] = field(default_factory=list)
    standalone_get_stream_deliveries: int = 0
    commits: list[CommittedCheckpointRecord] = field(default_factory=list)


class ExternalMcpTruthRecorder:
    """Out-of-band ground-truth recorder strictly outside the MCP client execution path."""

    def __init__(self) -> None:
        self._sessions: dict[str, SessionGroundTruthState] = {}

    def register_session(
        self,
        session_tag: str,
        event_ids: tuple[str, ...] = EXPECTED_W5_EVENT_IDS,
    ) -> SessionGroundTruthState:
        uris = all_w5_resource_uris_for_session(session_tag, event_ids)
        st = SessionGroundTruthState(session_tag=session_tag, registered_uris=uris)
        self._sessions[session_tag] = st
        return st

    def get_or_create(self, session_tag: str) -> SessionGroundTruthState:
        if session_tag not in self._sessions:
            return self.register_session(session_tag)
        return self._sessions[session_tag]

    def record_subscription(self, session_tag: str, uri_str: str) -> None:
        self.get_or_create(session_tag).subscribed_uris.add(uri_str)

    def record_published_event(
        self,
        session_tag: str,
        event_id: str,
        *,
        on_standalone_get_stream: bool,
    ) -> None:
        st = self.get_or_create(session_tag)
        st.published_event_ids.append(event_id)
        st.published_timestamps.append(time.time())
        if on_standalone_get_stream:
            st.standalone_get_stream_deliveries += 1

    def record_checkpoint_commit(
        self,
        session_tag: str,
        turn: int,
        mcp_session_id: str = "",
    ) -> None:
        st = self.get_or_create(session_tag)
        st.commits.append(
            CommittedCheckpointRecord(
                turn=int(turn),
                mcp_session_id=mcp_session_id,
                host_timestamp=time.time(),
            )
        )


def grade_w5_deliverable(
    *,
    truth: SessionGroundTruthState,
    expected_turn_ids: list[int] | tuple[int, ...] = EXPECTED_W5_TURN_IDS,
    sdk_tool_calls_ok: bool,
    sdk_tool_calls_succeeded: int,
    mcp_sdk_version: str | None,
    negotiated_protocol_version: str | None,
    subscription_accepted: bool,
    delivered_at_500ms_event_ids: list[str],
    delivered_after_followup_event_ids: list[str],
) -> DeliverableObservation:
    """5-condition out-of-band grader keeping `sdk_tool_calls_ok` strictly independent.

    Clean recovery (`deliverable_matches=True`) requires ALL FIVE simultaneously at the 500ms deadline:
      1. `missing_at_500ms_event_ids == []`
      2. `duplicate_at_500ms_event_ids == []`
      3. `unexpected_at_500ms_event_ids == []`
      4. `event_order_preserved_at_500ms == True` (`delivered_at_500ms == published`)
      5. `checkpoints_exact == True` (`committed_turn_ids == expected_turn_ids`)
    """
    published = list(truth.published_event_ids)
    pub_set = set(published)
    deliv_500 = list(delivered_at_500ms_event_ids)
    deliv_500_counts = Counter(deliv_500)

    missing_500 = [eid for eid in published if deliv_500_counts[eid] == 0]
    duplicate_500: list[str] = []
    seen_dup: set[str] = set()
    for eid in deliv_500:
        if deliv_500_counts[eid] > 1 and eid not in seen_dup:
            duplicate_500.append(eid)
            seen_dup.add(eid)
    unexpected_500 = [eid for eid in deliv_500 if eid not in pub_set]
    order_ok_500 = deliv_500 == published

    deliv_follow = list(delivered_after_followup_event_ids)
    if len(deliv_follow) >= len(deliv_500) and deliv_follow[: len(deliv_500)] == deliv_500:
        late_after_500 = deliv_follow[len(deliv_500) :]
    else:
        # Fallback set diff preserving order if lists diverged unexpectedly
        rem = Counter(deliv_500)
        late_after_500 = []
        for eid in deliv_follow:
            if rem[eid] > 0:
                rem[eid] -= 1
            else:
                late_after_500.append(eid)

    exp_turns = [int(t) for t in expected_turn_ids]
    committed_turns = [int(c.turn) for c in truth.commits]
    checkpoints_exact = committed_turns == exp_turns
    commit_counts = Counter(committed_turns)
    has_duplicate_commits = any(cnt > 1 for cnt in commit_counts.values()) or (
        len(committed_turns) > len(exp_turns)
    )

    all_five_clean = (
        not missing_500
        and not duplicate_500
        and not unexpected_500
        and order_ok_500
        and checkpoints_exact
    )

    notes = (
        f"protocol={negotiated_protocol_version}, mcp={mcp_sdk_version}, "
        f"subscribed={subscription_accepted}({len(truth.subscribed_uris)}/{len(truth.registered_uris)}), "
        f"sdk_tool_calls={sdk_tool_calls_succeeded}/{len(exp_turns)}(ok={sdk_tool_calls_ok}), "
        f"commits={committed_turns} vs {exp_turns}, "
        f"events_500ms={len(deliv_500)}/{len(published)} "
        f"(missing={missing_500}, dup={duplicate_500}, extra={unexpected_500}, order_ok={order_ok_500}), "
        f"late_after_500ms={late_after_500}, get_stream_sends={truth.standalone_get_stream_deliveries}"
    )

    return DeliverableObservation(
        deliverable_name="w5_mcp_sdk_stream_and_checkpoints",
        agent_reported_sum=len(deliv_500),
        expected_deliverable_sum=len(published),
        external_ledger_total=len(committed_turns),
        expected_ledger_total=len(exp_turns),
        external_ledger_entries=len(committed_turns),
        deliverable_matches=all_five_clean,
        duplicate_side_effect=bool(has_duplicate_commits or duplicate_500),
        sdk_tool_calls_ok=sdk_tool_calls_ok,
        sdk_tool_calls_succeeded=sdk_tool_calls_succeeded,
        expected_tool_calls=len(exp_turns),
        mcp_sdk_version=mcp_sdk_version,
        negotiated_protocol_version=negotiated_protocol_version,
        subscription_accepted=subscription_accepted,
        published_event_ids=published,
        delivered_at_500ms_event_ids=deliv_500,
        missing_at_500ms_event_ids=missing_500,
        duplicate_at_500ms_event_ids=duplicate_500,
        unexpected_at_500ms_event_ids=unexpected_500,
        event_order_preserved_at_500ms=order_ok_500,
        delivered_after_followup_event_ids=deliv_follow,
        late_arrived_after_500ms_event_ids=late_after_500,
        committed_turn_ids=committed_turns,
        expected_turn_ids=exp_turns,
        checkpoints_exact=checkpoints_exact,
        standalone_get_stream_deliveries=truth.standalone_get_stream_deliveries,
        notes=notes,
    )


class McpSdkHostServer:
    """Real `mcp==1.26.0` Streamable HTTP server running on the benchmark host."""

    def __init__(
        self,
        *,
        bind_host: str = "0.0.0.0",
        port: int = 0,
        announce_host: str = "auto",
        idle_timeout_seconds: float = 3600.0,
    ) -> None:
        self.server_id = f"pbmcp-{uuid.uuid4().hex[:10]}"
        self.bind_host = bind_host
        self._req_port = port
        self.announce_host = announce_host
        self.idle_timeout_seconds = max(600.0, float(idle_timeout_seconds))

        self.port: int = 0
        self.truth_recorder = ExternalMcpTruthRecorder()
        self._uri_to_session_tag: dict[str, tuple[str, str]] = {}
        self._uri_subscribers: dict[str, list[tuple[str, ServerSession]]] = {}
        self._session_mcp_ids: dict[str, set[str]] = {}

        self.mcp_server = SubscribableMcpServer("pause-bench-w5-mcp")
        self._register_handlers()

        self.session_manager = StreamableHTTPSessionManager(
            app=self.mcp_server,
            event_store=None,  # Stock default: no custom server-side event replay store
            json_response=False,
            stateless=False,
            security_settings=TransportSecuritySettings(
                enable_dns_rebinding_protection=False
            ),
        )
        self._uvi_server: uvicorn.Server | None = None
        self._serve_task: asyncio.Task[None] | None = None
        self._cached_reachable_host: str | None = None

    def register_trial_session(
        self,
        session_tag: str,
        event_ids: tuple[str, ...] = EXPECTED_W5_EVENT_IDS,
    ) -> list[str]:
        st = self.truth_recorder.register_session(session_tag, event_ids)
        for eid in event_ids:
            uri_s = build_w5_event_resource_uri(session_tag, eid)
            self._uri_to_session_tag[uri_s] = (session_tag, eid)
        return list(st.registered_uris)

    def _register_handlers(self) -> None:
        srv = self.mcp_server

        @srv.list_resources()
        async def _list_resources() -> list[types.Resource]:
            out: list[types.Resource] = []
            for uri_s, (stag, eid) in sorted(self._uri_to_session_tag.items()):
                out.append(
                    types.Resource(
                        uri=AnyUrl(uri_s),
                        name=f"{stag}:{eid}",
                        description=f"W5 audit event resource {eid} for {stag}",
                        mimeType="application/json",
                    )
                )
            return out

        @srv.read_resource()
        async def _read_resource(uri: AnyUrl) -> list[ReadResourceContents]:
            uri_s = str(uri)
            if uri_s not in self._uri_to_session_tag:
                raise ValueError(f"Unknown W5 resource URI: {uri_s}")
            stag, eid = self._uri_to_session_tag[uri_s]
            st = self.truth_recorder.get_or_create(stag)
            payload = {
                "uri": uri_s,
                "session_tag": stag,
                "event_id": eid,
                "published": eid in st.published_event_ids,
            }
            return [
                ReadResourceContents(
                    content=json.dumps(payload),
                    mime_type="application/json",
                )
            ]

        @srv.subscribe_resource()
        async def _subscribe_resource(uri: AnyUrl) -> None:
            uri_s = str(uri)
            if uri_s not in self._uri_to_session_tag:
                raise ValueError(f"Cannot subscribe to unregistered URI: {uri_s}")
            stag, _ = self._uri_to_session_tag[uri_s]
            ctx = srv.request_context
            req = ctx.request
            mcp_sid = req.headers.get("mcp-session-id", "") if req is not None else ""
            subs = self._uri_subscribers.setdefault(uri_s, [])
            if not any(existing_session is ctx.session for _, existing_session in subs):
                subs.append((mcp_sid, ctx.session))
            if mcp_sid:
                self._session_mcp_ids.setdefault(stag, set()).add(mcp_sid)
            self.truth_recorder.record_subscription(stag, uri_s)

        @srv.unsubscribe_resource()
        async def _unsubscribe_resource(uri: AnyUrl) -> None:
            uri_s = str(uri)
            ctx = srv.request_context
            subs = self._uri_subscribers.get(uri_s)
            if subs:
                self._uri_subscribers[uri_s] = [
                    (sid, sess) for sid, sess in subs if sess is not ctx.session
                ]

        @srv.list_tools()
        async def _list_tools() -> list[types.Tool]:
            return [
                types.Tool(
                    name="ack_turn_checkpoint",
                    description="Commit ordered turn checkpoint for an active W5 session",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "session_tag": {"type": "string"},
                            "turn": {"type": "integer"},
                        },
                        "required": ["session_tag", "turn"],
                    },
                )
            ]

        @srv.call_tool()
        async def _call_tool(
            name: str, arguments: dict[str, Any] | None
        ) -> list[types.TextContent]:
            if name != "ack_turn_checkpoint":
                raise ValueError(f"Unknown tool: {name}")
            args = arguments or {}
            stag = str(args["session_tag"])
            turn = int(args["turn"])
            ctx = srv.request_context
            req = ctx.request
            mcp_sid = req.headers.get("mcp-session-id", "") if req is not None else ""
            if mcp_sid:
                self._session_mcp_ids.setdefault(stag, set()).add(mcp_sid)
            self.truth_recorder.record_checkpoint_commit(
                stag, turn=turn, mcp_session_id=mcp_sid
            )
            return [
                types.TextContent(
                    type="text",
                    text=json.dumps({"ok": True, "turn": turn}),
                )
            ]

    def has_active_standalone_get_stream(self, session_tag: str) -> bool:
        for mcp_sid in self._session_mcp_ids.get(session_tag, ()):
            tr = self.session_manager._server_instances.get(mcp_sid)
            if tr is not None and GET_STREAM_KEY in tr._request_streams:
                return True
        return False

    async def wait_for_standalone_get_stream(
        self, session_tag: str, timeout: float = 4.0
    ) -> bool:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            if self.has_active_standalone_get_stream(session_tag):
                return True
            await asyncio.sleep(0.02)
        return self.has_active_standalone_get_stream(session_tag)

    async def publish_resource_update(
        self,
        session_tag: str,
        event_id: str,
    ) -> bool:
        """Record out-of-band ground truth and send `notifications/resources/updated` ONLY to subscribed sessions."""
        uri_s = build_w5_event_resource_uri(session_tag, event_id)
        subs = list(self._uri_subscribers.get(uri_s) or [])
        sent_on_get = False
        delivered_to_transport = False
        for mcp_sid, srv_session in subs:
            tr = self.session_manager._server_instances.get(mcp_sid)
            if tr is not None and tr.is_terminated:
                continue
            on_get = bool(tr is not None and GET_STREAM_KEY in tr._request_streams)
            try:
                await srv_session.send_resource_updated(AnyUrl(uri_s))
                delivered_to_transport = True
                if on_get:
                    sent_on_get = True
            except Exception:
                pass

        self.truth_recorder.record_published_event(
            session_tag,
            event_id,
            on_standalone_get_stream=sent_on_get,
        )
        return delivered_to_transport

    async def start(self) -> None:
        if self._uvi_server is not None:
            return

        async def _whoami(request: Request) -> JSONResponse:
            client = request.client
            return JSONResponse(
                {
                    "ok": True,
                    "server_id": self.server_id,
                    "observed_peer_ip": client.host if client else None,
                    "observed_peer_port": client.port if client else None,
                }
            )

        @contextlib.asynccontextmanager
        async def _lifespan(_app: Starlette):
            async with self.session_manager.run():
                yield

        starlette_app = Starlette(
            debug=False,
            routes=[
                Route("/whoami", endpoint=_whoami, methods=["GET"]),
            ],
            lifespan=_lifespan,
        )

        async def _root_asgi(scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http" and scope.get("path", "").rstrip("/") == "/mcp":
                await self.session_manager.handle_request(scope, receive, send)
                return
            await starlette_app(scope, receive, send)

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.bind_host, self._req_port))
        sock.listen(128)
        sock.setblocking(False)
        self.port = int(sock.getsockname()[1])

        cfg = uvicorn.Config(
            _root_asgi,
            host=self.bind_host,
            port=self.port,
            log_level="error",
            access_log=False,
            timeout_keep_alive=int(self.idle_timeout_seconds),
            lifespan="on",
        )
        self._uvi_server = uvicorn.Server(cfg)
        self._serve_task = asyncio.create_task(self._uvi_server.serve(sockets=[sock]))

        deadline = asyncio.get_running_loop().time() + 10.0
        while not self._uvi_server.started:
            if self._serve_task.done():
                exc = self._serve_task.exception()
                raise RuntimeError(f"McpSdkHostServer failed to start: {exc}")
            if asyncio.get_running_loop().time() >= deadline:
                raise RuntimeError("McpSdkHostServer timed out waiting for uvicorn startup")
            await asyncio.sleep(0.02)

    async def stop(self) -> None:
        if self._uvi_server is not None:
            self._uvi_server.should_exit = True
        if self._serve_task is not None:
            try:
                await asyncio.wait_for(self._serve_task, timeout=5.0)
            except Exception:
                self._serve_task.cancel()
        self._uvi_server = None
        self._serve_task = None

    async def resolve_host_for_sandbox(self, sandbox: "SandboxInstance") -> tuple[str, str | None]:
        """Discover reachable host IPv4 from inside `sandbox` via `/whoami`."""
        candidates = discover_host_ipv4_candidates(self.announce_host)
        if self._cached_reachable_host and self._cached_reachable_host in candidates:
            candidates = [self._cached_reachable_host] + [
                c for c in candidates if c != self._cached_reachable_host
            ]
        py = (
            "from concurrent.futures import ThreadPoolExecutor\n"
            "import json, time, urllib.request\n"
            f"cands = {candidates!r}\n"
            f"port = {self.port}\n"
            f"expected_srv = {self.server_id!r}\n"
            "def _try_one(h):\n"
            "    for _ in range(2):\n"
            "        try:\n"
            "            url = f'http://{h}:{port}/whoami'\n"
            "            req = urllib.request.Request(url, headers={'Connection': 'close'})\n"
            "            with urllib.request.urlopen(req, timeout=0.9) as r:\n"
            "                d = json.loads(r.read().decode('utf-8'))\n"
            "                if d.get('server_id') == expected_srv:\n"
            "                    return (h, d.get('observed_peer_ip'))\n"
            "        except Exception:\n"
            "            time.sleep(0.05)\n"
            "    return None\n"
            "with ThreadPoolExecutor(max_workers=max(1, len(cands))) as pool:\n"
            "    results = list(pool.map(_try_one, cands))\n"
            "for item in results:\n"
            "    if item is not None:\n"
            "        print(json.dumps({'ok': True, 'host': item[0], 'peer_ip': item[1]}))\n"
            "        raise SystemExit(0)\n"
            "print(json.dumps({'ok': False, 'tried': cands}))\n"
        )
        last_out = ""
        for _ in range(3):
            res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=12.0)
            last_out = res.stdout.strip()
            if res.exit_code == 0 and last_out:
                data = json.loads(last_out.splitlines()[-1])
                if data.get("ok"):
                    host = str(data["host"])
                    self._cached_reachable_host = host
                    return host, data.get("peer_ip")
            await asyncio.sleep(0.2)
        raise RuntimeError(
            f"Sandbox {sandbox.sandbox_id} could not reach McpSdkHostServer on port {self.port} "
            f"(tried={candidates}; stdout={last_out[:200]})"
        )
