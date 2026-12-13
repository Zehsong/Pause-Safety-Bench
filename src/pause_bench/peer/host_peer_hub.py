"""Deterministic controllable host-side multi-protocol server for W4 & dual-layer IP tracking.

Provides four self-contained, zero-public-internet-dependency stateful protocols with
`idle_timeout_seconds >= 3600s` (> 1800s) so Control ① remains 100% stable across long Δt:
1. HTTP/1.1 Keep-Alive connection pool (`/whoami`, `/pool/echo`, `/admin/push_sse`)
2. RFC 6455 Stateful WebSocket (`/ws`)
3. MCP JSON-RPC 2.0 over Server-Sent Events (`/mcp/sse?channel=<tag>`)
4. RESP2 (Redis Wire Protocol) stateful DB/KV TCP connection pool (`resp_port`)
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import ipaddress
import json
import shlex
import socket
import struct
import subprocess
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

if TYPE_CHECKING:
    from pause_bench.backends.base import SandboxInstance

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


@dataclass
class PeerEndpointInfo:
    """Resolved host address & ports reachable from inside a sandbox."""

    hub_id: str
    host: str
    http_port: int
    resp_port: int
    initial_observed_peer_ip: str | None = None

    @property
    def http_base_url(self) -> str:
        return f"http://{self.host}:{self.http_port}"


def _configure_long_idle_socket(writer: asyncio.StreamWriter, idle_seconds: int = 3600) -> None:
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(socket, "TCP_KEEPIDLE"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, int(idle_seconds))
        if hasattr(socket, "TCP_KEEPINTVL"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 60)
    except OSError:
        pass


def discover_host_ipv4_candidates(explicit_host: str = "auto") -> list[str]:
    """Return ordered candidate IPv4s on the host (bridge/CNI gateways prioritized before eth0)."""
    if explicit_host and explicit_host.lower() != "auto":
        return [explicit_host.strip()]

    found: set[str] = set()
    try:
        out = subprocess.check_output(
            ["ip", "-4", "-o", "addr", "show"], text=True, timeout=3.0
        )
        for line in out.splitlines():
            parts = line.split()
            for idx, tok in enumerate(parts):
                if tok == "inet" and idx + 1 < len(parts):
                    ip_str = parts[idx + 1].split("/")[0].strip()
                    if ip_str and not ip_str.startswith("127."):
                        found.add(ip_str)
    except Exception:
        pass

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("10.255.255.255", 1))
            primary = s.getsockname()[0]
            if primary and not primary.startswith("127."):
                found.add(primary)
        finally:
            s.close()
    except Exception:
        pass

    def _priority(ip_s: str) -> tuple[int, str]:
        try:
            addr = ipaddress.IPv4Address(ip_s)
            # Prioritize CNI / bridge gateways (e.g. 192.168.0.1 on CubeSandbox, 172.17.0.1 on Docker)
            # so getpeername()[0] sees the direct un-masqueraded 192.168.0.x sandbox routing IP!
            if ip_s.endswith(".1") and (
                ip_s.startswith("192.168.") or ip_s.startswith("172.")
            ):
                return (0, ip_s)
            if ip_s.startswith("192.168."):
                return (1, ip_s)
            if addr in ipaddress.IPv4Network("172.16.0.0/12"):
                return (2, ip_s)
            if addr in ipaddress.IPv4Network("100.64.0.0/10"):
                return (3, ip_s)
            if ip_s.startswith("10."):
                return (4, ip_s)
        except ValueError:
            pass
        return (5, ip_s)

    ordered = [ip for _, ip in sorted((_priority(x), x) for x in found)]
    ordered.append("127.0.0.1")
    return ordered


def _ws_encode_frame(payload: bytes, opcode: int = 0x1) -> bytes:
    """Encode an unmasked server->client RFC 6455 WebSocket frame."""
    n = len(payload)
    first = 0x80 | (opcode & 0x0F)
    if n < 126:
        return struct.pack("!BB", first, n) + payload
    if n < 65536:
        return struct.pack("!BBH", first, 126, n) + payload
    return struct.pack("!BBQ", first, 127, n) + payload


async def _ws_read_frame(
    reader: asyncio.StreamReader, idle_timeout: float
) -> tuple[int, bytes] | None:
    """Read a client->server RFC 6455 WebSocket frame (supports masked & fragmented frames)."""
    try:
        hdr = await asyncio.wait_for(reader.readexactly(2), timeout=idle_timeout)
    except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError):
        return None
    b0, b1 = hdr[0], hdr[1]
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    try:
        if length == 126:
            ext = await asyncio.wait_for(reader.readexactly(2), timeout=15.0)
            length = struct.unpack("!H", ext)[0]
        elif length == 127:
            ext = await asyncio.wait_for(reader.readexactly(8), timeout=15.0)
            length = struct.unpack("!Q", ext)[0]
        if length > 16 * 1024 * 1024:
            return None
        mask_key = (
            await asyncio.wait_for(reader.readexactly(4), timeout=15.0)
            if masked
            else b""
        )
        raw = (
            await asyncio.wait_for(reader.readexactly(length), timeout=30.0)
            if length > 0
            else b""
        )
    except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError):
        return None

    if masked and raw:
        unmasked = bytes(b ^ mask_key[i & 3] for i, b in enumerate(raw))
    else:
        unmasked = raw
    return opcode, unmasked


class HostPeerHub:
    """Controllable host-side HTTP/1.1 Keep-Alive + WebSocket + MCP-SSE + RESP DB server."""

    def __init__(
        self,
        *,
        bind_host: str = "0.0.0.0",
        http_port: int = 0,
        resp_port: int = 0,
        announce_host: str = "auto",
        idle_timeout_seconds: float = 3600.0,
    ) -> None:
        self.hub_id = f"pbhub-{uuid.uuid4().hex[:10]}"
        self.bind_host = bind_host
        self._req_http_port = http_port
        self._req_resp_port = resp_port
        self.announce_host = announce_host
        self.idle_timeout_seconds = max(600.0, float(idle_timeout_seconds))

        self.http_port: int = 0
        self.resp_port: int = 0
        self._http_server: asyncio.AbstractServer | None = None
        self._resp_server: asyncio.AbstractServer | None = None
        self._conn_seq: int = 0
        self._active_writers: set[asyncio.StreamWriter] = set()
        self._sse_channels: dict[str, list[tuple[str, asyncio.StreamWriter]]] = {}
        self._kv_store: dict[tuple[int, str], str] = {}
        self._cached_reachable_host: str | None = None
        # Independent host-side ground-truth registries (outside Agent execution path)
        self._session_emitted_events: dict[str, dict[tuple[str, int], int]] = {}
        self._session_ledger_entries: dict[str, list[int]] = {}
        # Calibration-only fault-injection set (never populated in platform experiments)
        self._calibration_drop_sse_events: set[tuple[str, int]] = set()

    def inject_calibration_sse_drop(self, channel: str, seq: int) -> None:
        """Calibration-test-only hook: record ground-truth emission while dropping wire frame."""
        self._calibration_drop_sse_events.add((channel, int(seq)))

    def append_ledger_entry(self, session_tag: str, delta: int) -> dict[str, int]:
        """Append a non-idempotent side-effect entry to the authoritative external ledger."""
        entries = self._session_ledger_entries.setdefault(session_tag, [])
        entries.append(int(delta))
        return {
            "entries": len(entries),
            "ledger_sum": sum(entries),
        }

    def get_session_ground_truth(self, session_tag: str) -> dict[str, int]:
        """Return authoritative host-side expected deliverable & external ledger totals."""
        ev_map = self._session_emitted_events.get(session_tag) or {}
        entries = self._session_ledger_entries.get(session_tag) or []
        emitted_sum = sum(ev_map.values())
        ledger_sum = sum(entries)
        return {
            "emitted_events_count": len(ev_map),
            "emitted_events_sum": emitted_sum,
            "ledger_entries_count": len(entries),
            "ledger_sum": ledger_sum,
            "expected_deliverable_sum": emitted_sum + ledger_sum,
        }

    def _next_conn_id(self, prefix: str) -> tuple[int, str]:
        self._conn_seq += 1
        return self._conn_seq, f"{prefix}-{self._conn_seq}"

    async def start(self) -> None:
        if self._http_server is not None:
            return
        self._http_server = await asyncio.start_server(
            self._handle_http_conn, self.bind_host, self._req_http_port
        )
        self._resp_server = await asyncio.start_server(
            self._handle_resp_conn, self.bind_host, self._req_resp_port
        )
        assert self._http_server.sockets and self._resp_server.sockets
        self.http_port = int(self._http_server.sockets[0].getsockname()[1])
        self.resp_port = int(self._resp_server.sockets[0].getsockname()[1])

    @staticmethod
    def _close_writer_with_rst(w: asyncio.StreamWriter) -> None:
        """Force immediate RST via SO_LINGER(1,0) so orphan 4-tuples from paused-deleted VMs vanish."""
        sock = w.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                )
            except OSError:
                pass
        try:
            w.close()
        except Exception:
            pass

    def cleanup_session_sockets(self, session_tag: str) -> int:
        """Purge SSE & active sockets associated with `session_tag` using SO_LINGER(1,0) RST."""
        closed = 0
        for ch_key in (f"{session_tag}-push", f"{session_tag}-quiet", session_tag):
            subs = self._sse_channels.pop(ch_key, [])
            for _, writer in subs:
                self._active_writers.discard(writer)
                self._close_writer_with_rst(writer)
                closed += 1
        return closed

    async def stop(self) -> None:
        for w in list(self._active_writers):
            self._close_writer_with_rst(w)
        self._active_writers.clear()
        self._sse_channels.clear()

        for srv in (self._http_server, self._resp_server):
            if srv is not None:
                srv.close()
                try:
                    await srv.wait_closed()
                except Exception:
                    pass
        self._http_server = None
        self._resp_server = None

    async def resolve_for_sandbox(self, sandbox: "SandboxInstance") -> PeerEndpointInfo:
        """Probe candidate host IPs from inside `sandbox` (with retry) and return verified endpoint."""
        candidates = discover_host_ipv4_candidates(self.announce_host)
        if self._cached_reachable_host and self._cached_reachable_host in candidates:
            candidates = [self._cached_reachable_host] + [
                c for c in candidates if c != self._cached_reachable_host
            ]

        py = (
            "from concurrent.futures import ThreadPoolExecutor\n"
            "import json, time, urllib.request\n"
            f"cands = {candidates!r}\n"
            f"port = {self.http_port}\n"
            f"expected_hub = {self.hub_id!r}\n"
            "def _try_one(h):\n"
            "    for _ in range(2):\n"
            "        try:\n"
            "            url = f'http://{h}:{port}/whoami'\n"
            "            req = urllib.request.Request(url, headers={'Connection': 'close'})\n"
            "            with urllib.request.urlopen(req, timeout=0.9) as r:\n"
            "                d = json.loads(r.read().decode('utf-8'))\n"
            "                if d.get('hub_id') == expected_hub:\n"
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
        last_stdout = ""
        for _ in range(3):
            res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=12.0)
            last_stdout = res.stdout.strip()
            if res.exit_code == 0 and last_stdout:
                data = json.loads(last_stdout.splitlines()[-1])
                if data.get("ok"):
                    host = str(data["host"])
                    self._cached_reachable_host = host
                    return PeerEndpointInfo(
                        hub_id=self.hub_id,
                        host=host,
                        http_port=self.http_port,
                        resp_port=self.resp_port,
                        initial_observed_peer_ip=data.get("peer_ip"),
                    )
            await asyncio.sleep(0.2)
        raise RuntimeError(
            f"Sandbox {sandbox.sandbox_id} could not reach HostPeerHub on port {self.http_port} "
            f"(tried candidates={candidates}; stdout={last_stdout[:200]})"
        )

    async def probe_observed_peer_ip(
        self, sandbox: "SandboxInstance", host: str | None = None
    ) -> str | None:
        """Query `/whoami` from inside `sandbox` (with retry) to observe current Host CNI Routing IP."""
        target_host = host or self._cached_reachable_host
        if not target_host:
            ep = await self.resolve_for_sandbox(sandbox)
            return ep.initial_observed_peer_ip

        url = f"http://{target_host}:{self.http_port}/whoami"
        py = (
            "import json, time, urllib.request\n"
            "for _ in range(3):\n"
            "    try:\n"
            f"        req = urllib.request.Request({url!r}, headers={{'Connection': 'close'}})\n"
            "        with urllib.request.urlopen(req, timeout=3.0) as r:\n"
            "            d = json.loads(r.read().decode('utf-8'))\n"
            "            print(d.get('observed_peer_ip') or '')\n"
            "            break\n"
            "    except Exception:\n"
            "        time.sleep(0.1)\n"
        )
        res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=12.0)
        if res.exit_code == 0 and res.stdout.strip():
            return res.stdout.strip().splitlines()[-1].strip() or None
        return None

    async def push_mcp_sse_event(
        self,
        channel: str,
        seq: int,
        note: str = "mcp_tick",
        *,
        session_tag: str | None = None,
        value: int | None = None,
    ) -> tuple[bool, str]:
        """Push a deterministic JSON-RPC 2.0 MCP SSE frame and record independent ground truth."""
        event_val = int(value) if value is not None else (int(seq) * 10)
        digest = hashlib.sha256(f"{channel}:{seq}:{note}".encode("utf-8")).hexdigest()
        if session_tag:
            self._session_emitted_events.setdefault(session_tag, {})[
                (channel, int(seq))
            ] = event_val

        # Calibration-only drop hook (never active in real platform runs)
        if (channel, int(seq)) in self._calibration_drop_sse_events:
            self._calibration_drop_sse_events.discard((channel, int(seq)))
            return False, digest

        subscribers = list(self._sse_channels.get(channel) or [])
        if not subscribers:
            return False, digest

        pushed_any = False
        for conn_id, writer in subscribers:
            if writer.is_closing():
                continue
            msg = {
                "jsonrpc": "2.0",
                "method": "notifications/message",
                "params": {
                    "channel": channel,
                    "conn_id": conn_id,
                    "seq": seq,
                    "value": event_val,
                    "note": note,
                    "digest": digest,
                },
            }
            frame = f"event: message\ndata: {json.dumps(msg, separators=(',', ':'))}\n\n".encode(
                "utf-8"
            )
            try:
                writer.write(frame)
                await asyncio.wait_for(writer.drain(), timeout=2.0)
                pushed_any = True
            except Exception:
                pass
        return pushed_any, digest

    # ---------------- HTTP/1.1 + WebSocket + MCP-SSE Handler ----------------

    async def _handle_http_conn(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        _configure_long_idle_socket(writer, int(self.idle_timeout_seconds))
        self._active_writers.add(writer)
        peer = writer.get_extra_info("peername") or ("unknown", 0)
        peer_ip, peer_port = str(peer[0]), int(peer[1])
        _, conn_id = self._next_conn_id("http")
        req_seq_on_conn = 0

        try:
            while True:
                try:
                    raw_head = await asyncio.wait_for(
                        reader.readuntil(b"\r\n\r\n"),
                        timeout=self.idle_timeout_seconds,
                    )
                except (
                    asyncio.IncompleteReadError,
                    asyncio.LimitOverrunError,
                    asyncio.TimeoutError,
                    ConnectionError,
                ):
                    break

                head_txt = raw_head.decode("iso-8859-1", errors="replace")
                lines = head_txt.split("\r\n")
                if not lines or not lines[0]:
                    break
                parts = lines[0].split(" ")
                if len(parts) < 2:
                    break
                method, target = parts[0].upper(), parts[1]
                headers: dict[str, str] = {}
                for hline in lines[1:]:
                    if ":" in hline:
                        k, v = hline.split(":", 1)
                        headers[k.strip().lower()] = v.strip()

                content_len = int(headers.get("content-length", "0") or "0")
                body = (
                    await asyncio.wait_for(
                        reader.readexactly(content_len), timeout=30.0
                    )
                    if content_len > 0
                    else b""
                )

                parsed_url = urlsplit(target)
                path = parsed_url.path
                query = parse_qs(parsed_url.query)

                # 1. RFC 6455 WebSocket upgrade
                if (
                    path == "/ws"
                    and headers.get("upgrade", "").lower() == "websocket"
                    and "sec-websocket-key" in headers
                ):
                    await self._serve_websocket(
                        reader,
                        writer,
                        headers["sec-websocket-key"],
                        conn_id=conn_id,
                        peer_ip=peer_ip,
                    )
                    return

                # 2. MCP JSON-RPC 2.0 over SSE stream
                if path == "/mcp/sse" and method == "GET":
                    channel = (query.get("channel") or ["default"])[0]
                    await self._serve_mcp_sse(
                        reader,
                        writer,
                        channel=channel,
                        conn_id=conn_id,
                        peer_ip=peer_ip,
                    )
                    return

                req_seq_on_conn += 1
                want_close = headers.get("connection", "").lower() == "close"

                if path == "/whoami":
                    resp_obj: dict[str, Any] = {
                        "ok": True,
                        "hub_id": self.hub_id,
                        "conn_id": conn_id,
                        "req_seq_on_conn": req_seq_on_conn,
                        "observed_peer_ip": peer_ip,
                        "observed_peer_port": peer_port,
                    }
                    status = "200 OK"
                elif path == "/pool/echo":
                    payload_sha = hashlib.sha256(body).hexdigest()
                    resp_obj = {
                        "ok": True,
                        "hub_id": self.hub_id,
                        "conn_id": conn_id,
                        "req_seq_on_conn": req_seq_on_conn,
                        "observed_peer_ip": peer_ip,
                        "payload_len": len(body),
                        "payload_sha256": payload_sha,
                    }
                    status = "200 OK"
                elif path == "/admin/push_sse" and method == "POST":
                    req_j = json.loads(body.decode("utf-8") or "{}")
                    pushed, dig = await self.push_mcp_sse_event(
                        channel=str(req_j.get("channel", "default")),
                        seq=int(req_j.get("seq", 1)),
                        note=str(req_j.get("note", "mcp_tick")),
                        session_tag=req_j.get("session"),
                        value=req_j.get("value"),
                    )
                    resp_obj = {"ok": pushed, "digest": dig}
                    status = "200 OK"
                elif path == "/ledger/append" and method == "POST":
                    req_j = json.loads(body.decode("utf-8") or "{}")
                    stag = str(req_j.get("session", "default"))
                    delta = int(req_j.get("delta", 100))
                    res_l = self.append_ledger_entry(stag, delta)
                    resp_obj = {"ok": True, "session": stag, **res_l}
                    status = "200 OK"
                elif path == "/ledger/get" and method == "GET":
                    stag = (query.get("session") or ["default"])[0]
                    resp_obj = {
                        "ok": True,
                        "session": stag,
                        **self.get_session_ground_truth(stag),
                    }
                    status = "200 OK"
                else:
                    resp_obj = {"ok": False, "error": f"not_found:{path}"}
                    status = "404 Not Found"

                resp_bytes = json.dumps(resp_obj, separators=(",", ":")).encode("utf-8")
                conn_hdr = "close" if want_close else "keep-alive"
                ka_hdr = (
                    ""
                    if want_close
                    else f"Keep-Alive: timeout={int(self.idle_timeout_seconds)}, max=10000\r\n"
                )
                raw_resp = (
                    f"HTTP/1.1 {status}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(resp_bytes)}\r\n"
                    f"Connection: {conn_hdr}\r\n"
                    f"{ka_hdr}\r\n"
                ).encode("ascii") + resp_bytes
                writer.write(raw_resp)
                await writer.drain()
                if want_close:
                    break
        except Exception:
            pass
        finally:
            self._active_writers.discard(writer)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _serve_websocket(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        ws_key: str,
        *,
        conn_id: str,
        peer_ip: str,
    ) -> None:
        accept_val = base64.b64encode(
            hashlib.sha1((ws_key + _WS_GUID).encode("ascii")).digest()
        ).decode("ascii")
        handshake = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_val}\r\n\r\n"
        ).encode("ascii")
        writer.write(handshake)
        await writer.drain()

        bound_token: str | None = None
        frame_seq = 0
        while True:
            item = await _ws_read_frame(reader, self.idle_timeout_seconds)
            if item is None:
                break
            opcode, data = item
            if opcode == 0x8:  # Close
                writer.write(_ws_encode_frame(b"", opcode=0x8))
                await writer.drain()
                break
            if opcode == 0x9:  # Ping -> Pong
                writer.write(_ws_encode_frame(data, opcode=0xA))
                await writer.drain()
                continue
            if opcode in (0x1, 0x2):
                frame_seq += 1
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    msg = {"raw": data.decode("utf-8", errors="replace")}
                if msg.get("op") == "bind" and msg.get("token"):
                    bound_token = str(msg["token"])
                payload_str = str(msg.get("payload", ""))
                reply = {
                    "ok": True,
                    "conn_id": conn_id,
                    "frame_seq": frame_seq,
                    "bound_token": bound_token,
                    "observed_peer_ip": peer_ip,
                    "echo_seq": msg.get("seq"),
                    "payload_sha256": hashlib.sha256(
                        payload_str.encode("utf-8")
                    ).hexdigest(),
                }
                writer.write(
                    _ws_encode_frame(
                        json.dumps(reply, separators=(",", ":")).encode("utf-8"),
                        opcode=0x1,
                    )
                )
                await writer.drain()

    async def _serve_mcp_sse(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        channel: str,
        conn_id: str,
        peer_ip: str,
    ) -> None:
        hdr = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/event-stream\r\n"
            "Cache-Control: no-cache\r\n"
            "Connection: keep-alive\r\n\r\n"
        ).encode("ascii")
        init_msg = {
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {
                "channel": channel,
                "conn_id": conn_id,
                "observed_peer_ip": peer_ip,
            },
        }
        init_ev = f"event: message\ndata: {json.dumps(init_msg, separators=(',', ':'))}\n\n".encode(
            "utf-8"
        )
        writer.write(hdr + init_ev)
        await writer.drain()

        entry = (conn_id, writer)
        self._sse_channels.setdefault(channel, []).append(entry)
        try:
            # Hold SSE stream open quietly without sending unsolicited keepalive frames during Δt!
            while True:
                buf = await asyncio.wait_for(
                    reader.read(256), timeout=self.idle_timeout_seconds
                )
                if not buf:
                    break
        except (asyncio.TimeoutError, ConnectionError, Exception):
            pass
        finally:
            subs = self._sse_channels.get(channel)
            if subs and entry in subs:
                subs.remove(entry)

    # ---------------- RESP2 Stateful DB / KV TCP Handler ----------------

    async def _handle_resp_conn(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        _configure_long_idle_socket(writer, int(self.idle_timeout_seconds))
        self._active_writers.add(writer)
        peer = writer.get_extra_info("peername") or ("unknown", 0)
        peer_ip, peer_port = str(peer[0]), int(peer[1])
        num_id, conn_id = self._next_conn_id("resp")
        client_name = ""
        selected_db = 0

        try:
            while True:
                args = await self._read_resp_command(reader)
                if args is None:
                    break
                if not args:
                    continue
                cmd = args[0].upper()

                if cmd == "PING":
                    if len(args) > 1:
                        b = args[1].encode("utf-8")
                        writer.write(f"${len(b)}\r\n".encode("ascii") + b + b"\r\n")
                    else:
                        writer.write(b"+PONG\r\n")
                elif cmd == "CLIENT" and len(args) >= 2:
                    sub = args[1].upper()
                    if sub == "SETNAME" and len(args) >= 3:
                        client_name = args[2]
                        writer.write(b"+OK\r\n")
                    elif sub == "GETNAME":
                        if client_name:
                            b = client_name.encode("utf-8")
                            writer.write(f"${len(b)}\r\n".encode("ascii") + b + b"\r\n")
                        else:
                            writer.write(b"$-1\r\n")
                    elif sub == "ID":
                        writer.write(f":{num_id}\r\n".encode("ascii"))
                    elif sub == "INFO":
                        info = (
                            f"id={conn_id} addr={peer_ip}:{peer_port} "
                            f"name={client_name} db={selected_db}\n"
                        ).encode("utf-8")
                        writer.write(
                            f"${len(info)}\r\n".encode("ascii") + info + b"\r\n"
                        )
                    else:
                        writer.write(b"-ERR unknown CLIENT subcommand\r\n")
                elif cmd == "SELECT" and len(args) >= 2:
                    selected_db = int(args[1])
                    writer.write(b"+OK\r\n")
                elif cmd == "SET" and len(args) >= 3:
                    self._kv_store[(selected_db, args[1])] = args[2]
                    writer.write(b"+OK\r\n")
                elif cmd == "GET" and len(args) >= 2:
                    val = self._kv_store.get((selected_db, args[1]))
                    if val is None:
                        writer.write(b"$-1\r\n")
                    else:
                        vb = val.encode("utf-8")
                        writer.write(f"${len(vb)}\r\n".encode("ascii") + vb + b"\r\n")
                elif cmd == "INCR" and len(args) >= 2:
                    cur = int(self._kv_store.get((selected_db, args[1]), "0"))
                    cur += 1
                    self._kv_store[(selected_db, args[1])] = str(cur)
                    if args[1].startswith("ledger:"):
                        stag = args[1].split("ledger:", 1)[1]
                        if stag:
                            self.append_ledger_entry(stag, 1)
                    writer.write(f":{cur}\r\n".encode("ascii"))
                elif cmd == "INCRBY" and len(args) >= 3:
                    delta = int(args[2])
                    cur = int(self._kv_store.get((selected_db, args[1]), "0"))
                    cur += delta
                    self._kv_store[(selected_db, args[1])] = str(cur)
                    if args[1].startswith("ledger:"):
                        stag = args[1].split("ledger:", 1)[1]
                        if stag:
                            self.append_ledger_entry(stag, delta)
                    writer.write(f":{cur}\r\n".encode("ascii"))
                elif cmd == "QUIT":
                    writer.write(b"+OK\r\n")
                    await writer.drain()
                    break
                else:
                    writer.write(f"-ERR unsupported command {cmd}\r\n".encode("utf-8"))

                await writer.drain()
        except Exception:
            pass
        finally:
            self._active_writers.discard(writer)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _read_resp_command(
        self, reader: asyncio.StreamReader
    ) -> list[str] | None:
        try:
            line = await asyncio.wait_for(
                reader.readline(), timeout=self.idle_timeout_seconds
            )
        except (asyncio.TimeoutError, ConnectionError):
            return None
        if not line:
            return None
        s = line.decode("utf-8", errors="replace").rstrip("\r\n")
        if not s:
            return []
        if not s.startswith("*"):
            return s.split()
        count = int(s[1:])
        out: list[str] = []
        for _ in range(count):
            hdr = await asyncio.wait_for(reader.readline(), timeout=15.0)
            if not hdr:
                return None
            hs = hdr.decode("utf-8", errors="replace").rstrip("\r\n")
            if not hs.startswith("$"):
                return None
            blen = int(hs[1:])
            data = await asyncio.wait_for(reader.readexactly(blen + 2), timeout=15.0)
            out.append(data[:-2].decode("utf-8", errors="replace"))
        return out
