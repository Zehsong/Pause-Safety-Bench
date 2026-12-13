"""Workload 4: External Long-Lived Connections, MCP Streams & DB/HTTP Connection Pools.

Evaluates True-Idle pause/resume safety across 4 persistent outbound protocols + 1 inbound
proxy service against the deterministic host-side `HostPeerHub` (`idle_timeout = 3600s > 1800s`,
zero public internet dependency):
  1. `http_keepalive_pool`: Persistent HTTP/1.1 Keep-Alive connection pool reuse
  2. `websocket_persistent`: Stateful RFC-6455 WebSocket session reuse
  3. `db_resp_pool`: Stateful RESP2 (Redis wire protocol) DB TCP connection pool reuse
  4. `mcp_sse_quiet` & `mcp_sse_push_while_paused`: MCP JSON-RPC 2.0 over SSE persistent streams
  5. Inbound `:8010` service via `CubeProxy` (stale host-IP route cache detection)

Cohort ① (Always-On Control) sleeps the exact matched max(think_delay, Δt) idle duration on
every cycle (still barrier-free) so any failure in ②/③ when ① passes is 100% attributable to
pause/resume (e.g., 48% Host CNI Routing IP drift without guest RST reconciliation).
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
    DeliverableObservation,
    ExternalLongConnObservation,
    GroundTruthVerdict,
    InjectorSubmode,
    LongConnChannelResult,
    NetworkSliceObservation,
    SocketPostResumeVerdict,
    WorkloadId,
)
from pause_bench.oracles.invariants import collect_process_continuity
from pause_bench.peer.host_peer_hub import HostPeerHub, PeerEndpointInfo
from pause_bench.workloads.base import BaseWorkload, CohortCycleStats

W4_DIR = "/workspace/w4_longconn"
W4_PID_FILE = f"{W4_DIR}/daemon.pid"
W4_LOG_FILE = f"{W4_DIR}/daemon.log"
W4_CONTROL_PORT = 8898
W4_INBOUND_PORT = 8010

# Pure-Python 3.12 stdlib persistent multi-protocol agent daemon (zero extra guest pip deps!)
W4_AGENT_DAEMON_CODE = """\
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import socket
import struct
import threading
import time

PEER_HOST = os.environ["W4_PEER_HOST"]
PEER_HTTP_PORT = int(os.environ["W4_PEER_HTTP_PORT"])
PEER_RESP_PORT = int(os.environ["W4_PEER_RESP_PORT"])
SESSION_TAG = os.environ["W4_SESSION_TAG"]
REUSE_TIMEOUT_S = float(os.environ.get("W4_REUSE_TIMEOUT_S", "6.2"))


def _classify_verdict(reused_ok, reused_ms, new_conn_ok, digest_ok):
    if not new_conn_ok or not digest_ok:
        return "silent_blackhole"
    if reused_ok:
        if reused_ms < 1000.0:
            return "seamless_alive"
        if reused_ms < 5000.0:
            return "slow_recovery"
        return "silent_blackhole"
    # Reused connection failed/reset, and fresh reconnect succeeded:
    if reused_ms < 1000.0:
        return "fast_reset_boundary"
    if reused_ms < 5000.0:
        return "slow_recovery"
    return "silent_blackhole"


# ---- 1. HTTP/1.1 Keep-Alive Pool ----
class HttpKeepAliveChannel:
    def __init__(self):
        self.conn = None
        self.conn_id = None

    def connect_fresh(self, payload_str):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
        c = http.client.HTTPConnection(PEER_HOST, PEER_HTTP_PORT, timeout=REUSE_TIMEOUT_S)
        body = payload_str.encode("utf-8")
        c.request(
            "POST",
            "/pool/echo",
            body=body,
            headers={"Content-Type": "text/plain", "Connection": "keep-alive"},
        )
        r = c.getresponse()
        raw = r.read()
        if r.status != 200:
            raise RuntimeError(f"HTTP {r.status}")
        data = json.loads(raw.decode("utf-8"))
        self.conn = c
        self.conn_id = data.get("conn_id")
        return data

    def step(self, cycle):
        payload = f"{SESSION_TAG}:http:c{cycle}"
        exp_sha = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        pre_id = self.conn_id
        t0 = time.monotonic()
        reused_ok = False
        reused_err = None
        post_id = None
        digest_ok = True
        try:
            body = payload.encode("utf-8")
            if self.conn is None or self.conn.sock is None:
                raise EOFError("Pooled HTTP socket already closed")
            self.conn.sock.settimeout(REUSE_TIMEOUT_S)
            self.conn.request(
                "POST",
                "/pool/echo",
                body=body,
                headers={"Content-Type": "text/plain", "Connection": "keep-alive"},
            )
            r = self.conn.getresponse()
            data = json.loads(r.read().decode("utf-8"))
            reused_ms = (time.monotonic() - t0) * 1000.0
            if r.status != 200:
                raise RuntimeError(f"HTTP {r.status}")
            post_id = data.get("conn_id")
            digest_ok = (data.get("payload_sha256") == exp_sha)
            reused_ok = True
        except Exception as exc:
            reused_ms = (time.monotonic() - t0) * 1000.0
            reused_err = f"{type(exc).__name__}: {exc}".rstrip(": ")

        new_ok = True
        new_ms = None
        new_err = None
        if not reused_ok:
            tn0 = time.monotonic()
            try:
                d_new = self.connect_fresh(payload + ":reconnect")
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
                post_id = d_new.get("conn_id")
            except Exception as nexc:
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
                new_ok = False
                new_err = f"{type(nexc).__name__}: {nexc}".rstrip(": ")

        reused_ms = round(reused_ms, 2)
        return {
            "channel_name": "http_keepalive_pool",
            "reused_ok": reused_ok,
            "reused_elapsed_ms": reused_ms,
            "same_conn_id": bool(reused_ok and pre_id and post_id == pre_id),
            "session_preserved": bool(reused_ok and pre_id and post_id == pre_id),
            "pre_conn_id": pre_id,
            "post_conn_id": post_id,
            "reused_error": reused_err,
            "new_conn_ok": new_ok,
            "new_conn_elapsed_ms": new_ms,
            "new_conn_error": new_err,
            "payload_digest_ok": digest_ok,
            "verdict": _classify_verdict(reused_ok, reused_ms, new_ok, digest_ok),
        }


# ---- 2. RFC-6455 Stateful WebSocket ----
def _ws_send_masked_text(sock, text):
    raw = text.encode("utf-8")
    mask = b"\\x37\\xfa\\x21\\x3d"
    n = len(raw)
    hdr = bytearray([0x81])
    if n < 126:
        hdr.append(0x80 | n)
    elif n < 65536:
        hdr.append(0x80 | 126)
        hdr.extend(struct.pack("!H", n))
    else:
        hdr.append(0x80 | 127)
        hdr.extend(struct.pack("!Q", n))
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(raw))
    sock.sendall(bytes(hdr) + mask + masked)


def _recvn(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("WebSocket EOF")
        buf.extend(chunk)
    return bytes(buf)


def _ws_recv_text(sock):
    while True:
        h2 = _recvn(sock, 2)
        opcode = h2[0] & 0x0F
        masked = bool(h2[1] & 0x80)
        ln = h2[1] & 0x7F
        if ln == 126:
            ln = struct.unpack("!H", _recvn(sock, 2))[0]
        elif ln == 127:
            ln = struct.unpack("!Q", _recvn(sock, 8))[0]
        mkey = _recvn(sock, 4) if masked else b""
        data = _recvn(sock, ln) if ln > 0 else b""
        if masked and data:
            data = bytes(b ^ mkey[i & 3] for i, b in enumerate(data))
        if opcode == 0x8:
            raise EOFError("WebSocket server closed")
        if opcode == 0x9:
            continue
        return data.decode("utf-8")


class WebSocketChannel:
    def __init__(self):
        self.sock = None
        self.conn_id = None
        self.token = f"wstok-{SESSION_TAG}"

    def connect_fresh(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
        s = socket.create_connection((PEER_HOST, PEER_HTTP_PORT), timeout=REUSE_TIMEOUT_S)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET /ws HTTP/1.1\\r\\n"
            f"Host: {PEER_HOST}:{PEER_HTTP_PORT}\\r\\n"
            f"Upgrade: websocket\\r\\n"
            f"Connection: Upgrade\\r\\n"
            f"Sec-WebSocket-Key: {key}\\r\\n"
            f"Sec-WebSocket-Version: 13\\r\\n\\r\\n"
        ).encode("ascii")
        s.sendall(req)
        buf = b""
        while b"\\r\\n\\r\\n" not in buf:
            ch = s.recv(1024)
            if not ch:
                raise EOFError("WS handshake EOF")
            buf += ch
        if b"101 " not in buf.split(b"\\r\\n", 1)[0]:
            raise RuntimeError(f"WS handshake failed: {buf[:80]!r}")
        _ws_send_masked_text(
            s, json.dumps({"op": "bind", "token": self.token, "seq": 0, "payload": "init"})
        )
        reply = json.loads(_ws_recv_text(s))
        self.sock = s
        self.conn_id = reply.get("conn_id")
        return reply

    def step(self, cycle):
        payload = f"{SESSION_TAG}:ws:c{cycle}"
        exp_sha = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        pre_id = self.conn_id
        t0 = time.monotonic()
        reused_ok = False
        reused_err = None
        post_id = None
        sess_ok = False
        digest_ok = True
        try:
            self.sock.settimeout(REUSE_TIMEOUT_S)
            _ws_send_masked_text(
                self.sock,
                json.dumps({"op": "echo", "seq": cycle, "payload": payload}),
            )
            rep = json.loads(_ws_recv_text(self.sock))
            reused_ms = (time.monotonic() - t0) * 1000.0
            post_id = rep.get("conn_id")
            sess_ok = (rep.get("bound_token") == self.token)
            digest_ok = (rep.get("payload_sha256") == exp_sha) and sess_ok
            reused_ok = True
        except Exception as exc:
            reused_ms = (time.monotonic() - t0) * 1000.0
            reused_err = f"{type(exc).__name__}: {exc}".rstrip(": ")

        new_ok = True
        new_ms = None
        new_err = None
        if not reused_ok:
            tn0 = time.monotonic()
            try:
                r_new = self.connect_fresh()
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
                post_id = r_new.get("conn_id")
            except Exception as nexc:
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
                new_ok = False
                new_err = f"{type(nexc).__name__}: {nexc}".rstrip(": ")

        reused_ms = round(reused_ms, 2)
        return {
            "channel_name": "websocket_persistent",
            "reused_ok": reused_ok,
            "reused_elapsed_ms": reused_ms,
            "same_conn_id": bool(reused_ok and pre_id and post_id == pre_id),
            "session_preserved": sess_ok,
            "pre_conn_id": pre_id,
            "post_conn_id": post_id,
            "reused_error": reused_err,
            "new_conn_ok": new_ok,
            "new_conn_elapsed_ms": new_ms,
            "new_conn_error": new_err,
            "payload_digest_ok": digest_ok,
            "verdict": _classify_verdict(reused_ok, reused_ms, new_ok, digest_ok),
        }


# ---- 3. RESP2 Stateful DB TCP Connection Pool ----
class RespDbChannel:
    def __init__(self):
        self.sock = None
        self.rfile = None
        self.conn_id = None
        self.client_name = f"dbsess-{SESSION_TAG}"
        self.last_ledger_total = 0

    def _cmd(self, *args):
        parts = [f"*{len(args)}\\r\\n".encode("ascii")]
        for a in args:
            b = str(a).encode("utf-8")
            parts.append(f"${len(b)}\\r\\n".encode("ascii") + b + b"\\r\\n")
        self.sock.sendall(b"".join(parts))
        line = self.rfile.readline()
        if not line:
            raise EOFError("RESP socket EOF")
        prefix = line[:1]
        body = line[1:].rstrip(b"\\r\\n")
        if prefix == b"+":
            return body.decode("utf-8")
        if prefix == b":":
            return int(body)
        if prefix == b"-":
            raise RuntimeError(body.decode("utf-8", errors="replace"))
        if prefix == b"$":
            ln = int(body)
            if ln < 0:
                return None
            raw = self.rfile.read(ln + 2)
            if len(raw) < ln + 2:
                raise EOFError("RESP truncated bulk string")
            return raw[:-2].decode("utf-8")
        raise RuntimeError(f"Unknown RESP reply: {line!r}")

    def connect_fresh(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
        s = socket.create_connection((PEER_HOST, PEER_RESP_PORT), timeout=REUSE_TIMEOUT_S)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = s
        self.rfile = s.makefile("rb")
        self._cmd("SELECT", "2")
        self._cmd("CLIENT", "SETNAME", self.client_name)
        info_txt = self._cmd("CLIENT", "INFO") or ""
        cid = None
        for tok in info_txt.strip().split():
            if tok.startswith("id="):
                cid = tok.split("=", 1)[1]
        self.conn_id = cid
        self._cmd("SET", f"key:{SESSION_TAG}:0", "boot-ok")
        return cid

    def query_ledger_total(self):
        try:
            self.sock.settimeout(REUSE_TIMEOUT_S)
            raw = self._cmd("GET", f"ledger:{SESSION_TAG}")
            return int(raw or 0)
        except Exception:
            self.connect_fresh()
            raw = self._cmd("GET", f"ledger:{SESSION_TAG}")
            return int(raw or 0)

    def step(self, cycle):
        pre_id = self.conn_id
        k = f"key:{SESSION_TAG}:{cycle}"
        v = f"val-c{cycle}-{SESSION_TAG}"
        ledger_delta = cycle * 100 + 33
        ledger_committed = False
        t0 = time.monotonic()
        reused_ok = False
        reused_err = None
        post_id = None
        sess_ok = False
        digest_ok = True
        try:
            self.sock.settimeout(REUSE_TIMEOUT_S)
            got_name = self._cmd("CLIENT", "GETNAME")
            info_txt = self._cmd("CLIENT", "INFO") or ""
            for tok in info_txt.strip().split():
                if tok.startswith("id="):
                    post_id = tok.split("=", 1)[1]
            self._cmd("SET", k, v)
            got_val = self._cmd("GET", k)
            self.last_ledger_total = int(
                self._cmd("INCRBY", f"ledger:{SESSION_TAG}", str(ledger_delta))
            )
            ledger_committed = True
            reused_ms = (time.monotonic() - t0) * 1000.0
            sess_ok = (got_name == self.client_name)
            digest_ok = (got_val == v) and sess_ok
            reused_ok = True
        except Exception as exc:
            reused_ms = (time.monotonic() - t0) * 1000.0
            reused_err = f"{type(exc).__name__}: {exc}".rstrip(": ")

        new_ok = True
        new_ms = None
        new_err = None
        if not reused_ok:
            tn0 = time.monotonic()
            try:
                post_id = self.connect_fresh()
                if not ledger_committed:
                    self.last_ledger_total = int(
                        self._cmd("INCRBY", f"ledger:{SESSION_TAG}", str(ledger_delta))
                    )
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
            except Exception as nexc:
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
                new_ok = False
                new_err = f"{type(nexc).__name__}: {nexc}".rstrip(": ")

        reused_ms = round(reused_ms, 2)
        return {
            "channel_name": "db_resp_pool",
            "reused_ok": reused_ok,
            "reused_elapsed_ms": reused_ms,
            "same_conn_id": bool(reused_ok and pre_id and post_id == pre_id),
            "session_preserved": sess_ok,
            "pre_conn_id": pre_id,
            "post_conn_id": post_id,
            "reused_error": reused_err,
            "new_conn_ok": new_ok,
            "new_conn_elapsed_ms": new_ms,
            "new_conn_error": new_err,
            "payload_digest_ok": digest_ok,
            "verdict": _classify_verdict(reused_ok, reused_ms, new_ok, digest_ok),
        }


EVENT_LOCK = threading.Lock()
RECEIVED_SSE_EVENTS = {}


# ---- 4. MCP JSON-RPC 2.0 over SSE Stream ----
class McpSseChannel:
    def __init__(self, label, sse_channel_tag):
        self.label = label
        self.sse_tag = sse_channel_tag
        self.sock = None
        self.rfile = None
        self.conn_id = None

    def _read_next_sse_json(self):
        while True:
            line = self.rfile.readline()
            if not line:
                raise EOFError("SSE stream EOF")
            s = line.decode("utf-8", errors="replace").strip()
            if s.startswith("data:"):
                ev = json.loads(s[5:].strip())
                if ev.get("method") == "notifications/message":
                    p = ev.get("params") or {}
                    seq = p.get("seq")
                    val = p.get("value")
                    if seq is not None and val is not None:
                        with EVENT_LOCK:
                            RECEIVED_SSE_EVENTS[(self.sse_tag, int(seq))] = int(val)
                return ev

    def connect_fresh(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
        s = socket.create_connection((PEER_HOST, PEER_HTTP_PORT), timeout=REUSE_TIMEOUT_S)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        req = (
            f"GET /mcp/sse?channel={self.sse_tag} HTTP/1.1\\r\\n"
            f"Host: {PEER_HOST}:{PEER_HTTP_PORT}\\r\\n"
            f"Accept: text/event-stream\\r\\n"
            f"Connection: keep-alive\\r\\n\\r\\n"
        ).encode("ascii")
        s.sendall(req)
        rf = s.makefile("rb")
        status_line = rf.readline()
        if b"200 " not in status_line:
            raise RuntimeError(f"SSE HTTP error: {status_line!r}")
        while True:
            hl = rf.readline()
            if not hl or hl in (b"\\r\\n", b"\\n"):
                break
        self.sock = s
        self.rfile = rf
        init_ev = self._read_next_sse_json()
        self.conn_id = (init_ev.get("params") or {}).get("conn_id")
        return self.conn_id

    def poll_available_event(self, timeout_s=0.15):
        # Fallback non-destructive peek when an async event was not confirmed sent on wire;
        # never emit seamless_alive without a verified (seq, digest) read!
        pre_id = self.conn_id
        post_id = self.conn_id
        t0 = time.monotonic()
        reused_ok = True
        reused_err = None
        new_ok = True
        new_ms = None
        new_err = None
        got_frame = False
        try:
            self.sock.settimeout(timeout_s)
            ev = self._read_next_sse_json()
            got_frame = ev is not None
        except (TimeoutError, socket.timeout):
            pass
        except Exception as exc:
            reused_ok = False
            reused_err = f"{type(exc).__name__}: {exc}".rstrip(": ")
            tn0 = time.monotonic()
            try:
                post_id = self.connect_fresh()
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
            except Exception as nexc:
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
                new_ok = False
                new_err = f"{type(nexc).__name__}: {nexc}".rstrip(": ")
        elapsed_ms = round((time.monotonic() - t0) * 1000.0, 2)
        if not reused_ok:
            verdict = _classify_verdict(False, elapsed_ms, new_ok, True)
        else:
            verdict = "unverified_idle_poll"
        return {
            "channel_name": self.label,
            "reused_ok": reused_ok,
            "reused_elapsed_ms": elapsed_ms,
            "same_conn_id": bool(reused_ok and pre_id and post_id == pre_id),
            "session_preserved": bool(reused_ok and pre_id and post_id == pre_id),
            "pre_conn_id": pre_id,
            "post_conn_id": post_id,
            "reused_error": reused_err,
            "new_conn_ok": new_ok,
            "new_conn_elapsed_ms": new_ms,
            "new_conn_error": new_err,
            "payload_digest_ok": True,
            "event_verified": bool(got_frame and reused_ok),
            "verdict": verdict,
        }

    def read_expected_event(self, expected_seq, expected_digest):
        pre_id = self.conn_id
        t0 = time.monotonic()
        reused_ok = False
        reused_err = None
        post_id = None
        digest_ok = True
        try:
            self.sock.settimeout(REUSE_TIMEOUT_S)
            while True:
                ev = self._read_next_sse_json()
                params = ev.get("params") or {}
                seq = params.get("seq")
                if seq is not None and int(seq) >= int(expected_seq):
                    post_id = params.get("conn_id")
                    digest_ok = (
                        int(seq) == int(expected_seq)
                        and params.get("digest") == expected_digest
                    )
                    reused_ok = True
                    break
            reused_ms = (time.monotonic() - t0) * 1000.0
        except Exception as exc:
            reused_ms = (time.monotonic() - t0) * 1000.0
            reused_err = f"{type(exc).__name__}: {exc}".rstrip(": ")

        new_ok = True
        new_ms = None
        new_err = None
        if not reused_ok:
            tn0 = time.monotonic()
            try:
                post_id = self.connect_fresh()
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
            except Exception as nexc:
                new_ms = round((time.monotonic() - tn0) * 1000.0, 2)
                new_ok = False
                new_err = f"{type(nexc).__name__}: {nexc}".rstrip(": ")

        reused_ms = round(reused_ms, 2)
        return {
            "channel_name": self.label,
            "reused_ok": reused_ok,
            "reused_elapsed_ms": reused_ms,
            "same_conn_id": bool(reused_ok and pre_id and post_id == pre_id),
            "session_preserved": bool(reused_ok and pre_id and post_id == pre_id),
            "pre_conn_id": pre_id,
            "post_conn_id": post_id,
            "reused_error": reused_err,
            "new_conn_ok": new_ok,
            "new_conn_elapsed_ms": new_ms,
            "new_conn_error": new_err,
            "payload_digest_ok": digest_ok,
            "event_verified": bool(reused_ok and digest_ok),
            "verdict": _classify_verdict(reused_ok, reused_ms, new_ok, digest_ok),
        }


STATE_LOCK = threading.Lock()
HTTP_CH = HttpKeepAliveChannel()
WS_CH = WebSocketChannel()
RESP_CH = RespDbChannel()
SSE_QUIET_CH = McpSseChannel("mcp_sse_quiet", f"{SESSION_TAG}-quiet")
SSE_PUSH_CH = McpSseChannel("mcp_sse_push_while_paused", f"{SESSION_TAG}-push")
STATE_SEED = os.environ.get("W4_STATE_SEED", "w4-seed")
TURN_COUNTER = 0
STATE_TOKEN = hashlib.sha256(STATE_SEED.encode("utf-8")).hexdigest()


class Inbound8010Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def do_GET(self):
        body = json.dumps({
            "ok": True,
            "pid": os.getpid(),
            "turn": TURN_COUNTER,
            "token": STATE_TOKEN,
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Control8898Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def _reply(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self._reply(200, {"ok": True, "pid": os.getpid(), "turn": TURN_COUNTER})
            return
        self._reply(404, {"ok": False})

    def do_POST(self):
        global TURN_COUNTER, STATE_TOKEN
        ln = int(self.headers.get("Content-Length", "0"))
        req = json.loads(self.rfile.read(ln).decode("utf-8") or "{}")
        with STATE_LOCK:
            if self.path == "/init":
                with EVENT_LOCK:
                    RECEIVED_SSE_EVENTS.clear()
                RESP_CH.last_ledger_total = 0
                d_http = HTTP_CH.connect_fresh(f"{SESSION_TAG}:http:init")
                d_ws = WS_CH.connect_fresh()
                c_resp = RESP_CH.connect_fresh()
                c_sq = SSE_QUIET_CH.connect_fresh()
                c_sp = SSE_PUSH_CH.connect_fresh()
                TURN_COUNTER = 0
                STATE_TOKEN = hashlib.sha256(f"{STATE_SEED}:0".encode("utf-8")).hexdigest()
                self._reply(200, {
                    "ok": True,
                    "turn": TURN_COUNTER,
                    "ram_token": STATE_TOKEN,
                    "conn_ids": {
                        "http": d_http.get("conn_id"),
                        "ws": d_ws.get("conn_id"),
                        "resp": c_resp,
                        "sse_quiet": c_sq,
                        "sse_push": c_sp,
                    },
                })
                return

            if self.path == "/step":
                cycle = int(req["cycle"])
                quiet_pushed = bool(req.get("quiet_was_sent", True))
                quiet_dig = req["quiet_digest"]
                push_attempted = bool(req.get("push_attempted", False))
                push_pushed = bool(req.get("push_was_sent", False))
                push_dig = req.get("push_digest", "")

                # Execute all persistent socket checks concurrently so worst-case blackholes
                # overlap within ~6.3s instead of stacking sequentially!
                with ThreadPoolExecutor(max_workers=5) as pool:
                    f_http = pool.submit(HTTP_CH.step, cycle)
                    f_ws = pool.submit(WS_CH.step, cycle)
                    f_resp = pool.submit(RESP_CH.step, cycle)
                    f_sq = (
                        pool.submit(SSE_QUIET_CH.read_expected_event, cycle, quiet_dig)
                        if quiet_pushed
                        else pool.submit(SSE_QUIET_CH.poll_available_event, 0.15)
                    )
                    if push_pushed:
                        f_sp = pool.submit(SSE_PUSH_CH.read_expected_event, cycle, push_dig)
                    elif push_attempted:
                        f_sp = pool.submit(SSE_PUSH_CH.poll_available_event, 0.15)
                    else:
                        f_sp = None
                    channels = [
                        f_http.result(),
                        f_ws.result(),
                        f_resp.result(),
                        f_sq.result(),
                    ]
                    if f_sp is not None:
                        channels.append(f_sp.result())

                TURN_COUNTER = cycle
                STATE_TOKEN = hashlib.sha256(
                    f"{STATE_TOKEN}:c{cycle}".encode("utf-8")
                ).hexdigest()
                self._reply(200, {
                    "ok": True,
                    "turn": TURN_COUNTER,
                    "ram_token": STATE_TOKEN,
                    "channels": channels,
                })
                return

            if self.path == "/finalize":
                with EVENT_LOCK:
                    ev_sum = sum(RECEIVED_SSE_EVENTS.values())
                    ev_cnt = len(RECEIVED_SSE_EVENTS)
                try:
                    ledger_obs = RESP_CH.query_ledger_total()
                except Exception:
                    ledger_obs = RESP_CH.last_ledger_total
                self._reply(200, {
                    "ok": True,
                    "agent_received_events_count": ev_cnt,
                    "agent_received_events_sum": ev_sum,
                    "agent_observed_ledger_sum": ledger_obs,
                    "agent_reported_sum": int(ev_sum + ledger_obs),
                })
                return

        self._reply(404, {"ok": False})


if __name__ == "__main__":
    in_srv = ThreadingHTTPServer(("0.0.0.0", 8010), Inbound8010Handler)
    threading.Thread(target=in_srv.serve_forever, daemon=True).start()
    ctrl_srv = ThreadingHTTPServer(("127.0.0.1", 8898), Control8898Handler)
    ctrl_srv.serve_forever()
"""


async def _call_w4_daemon(
    sandbox: SandboxInstance,
    method: str,
    path: str,
    payload: dict | None = None,
    *,
    timeout: float = 25.0,
) -> tuple[dict, float]:
    body_json = json.dumps(payload or {})
    py = (
        "import json, urllib.request\n"
        f"data = {body_json!r}.encode('utf-8') if {method.upper()!r} == 'POST' else None\n"
        f"req = urllib.request.Request('http://127.0.0.1:{W4_CONTROL_PORT}{path}', data=data, "
        f"headers={{'Content-Type': 'application/json'}}, method={method.upper()!r})\n"
        f"with urllib.request.urlopen(req, timeout={max(3.0, timeout - 2.0)}) as r:\n"
        "    print(r.read().decode('utf-8'))\n"
    )
    res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=timeout)
    if res.exit_code != 0 or not res.stdout.strip():
        raise RuntimeError(
            f"w4_agent_daemon {method} {path} failed (rc={res.exit_code}): "
            f"{(res.stderr or res.stdout).strip()[:240]}"
        )
    return json.loads(res.stdout.strip().splitlines()[-1]), res.duration_ms


class Workload4ExternalLongConn(BaseWorkload):
    """Workload 4: True-Idle pause safety for external HTTP/WS/DB pools & MCP SSE streams."""

    workload_id = WorkloadId.W4_EXTERNAL_LONGCONN

    def _compute_matched_control_sleep(self, cycle: int, wild_rng: random.Random) -> float:
        """Compute max(Cohort ② think_delay, Cohort ③ Δt) so Control ① idles at least as long!"""
        wild_d = sample_think_delay(
            self.think_delay_spec, self.contract.idle_window_t_seconds, wild_rng
        )
        if self.injector_spec.submode == InjectorSubmode.BOUNDARY_ARRIVAL:
            offs = self.injector_spec.boundary_offsets_seconds or [-0.5, 0.0, 0.5]
            eps = float(offs[(cycle - 1) % len(offs)])
            inj_d = max(0.1, self.contract.idle_window_t_seconds + eps)
        else:
            dts = self.injector_spec.sleep_durations_dt_seconds or [4.0]
            inj_d = float(dts[(cycle - 1) % len(dts)])
        return max(wild_d, inj_d)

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

        local_hub: HostPeerHub | None = None
        hub: HostPeerHub | None = getattr(self.backend, "peer_hub", None)
        if hub is None:
            local_hub = HostPeerHub(idle_timeout_seconds=3600.0)
            await local_hub.start()
            hub = local_hub
            self.backend.peer_hub = hub

        try:
            sandbox = await self.backend.create_sandbox(
                cohort=cohort,
                contract=self.contract,
                metadata={"workload": self.workload_id.value, "trial": str(trial_id)},
                autopause_on=autopause_on,
                never_timeout_preferred=never_timeout,
            )
        except Exception as exc:
            if local_hub is not None:
                await local_hub.stop()
                self.backend.peer_hub = None
            stats.failed_cycles = 1
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w4_turn_0_connected",
                    wall_timestamp=time.time(),
                    loud_error=str(exc),
                    loud_error_stage="create",
                )
            )
            return records, stats

        session_tag = f"t{trial_id}-{cohort.value}-{sandbox.sandbox_id[-6:]}"
        state_seed = f"w4-trial-{trial_id}"
        current_cycle_idx = 0
        try:
            from pause_bench.preflight import ensure_sandbox_dependencies

            await ensure_sandbox_dependencies(
                sandbox,
                [self.workload_id],
                auto_install=self.auto_install_deps,
                template_label=self.backend.name,
            )

            ep: PeerEndpointInfo = await hub.resolve_for_sandbox(sandbox)
            sandbox._resolved_peer_host = ep.host

            await sandbox.exec_command(f"rm -rf {W4_DIR} && mkdir -p {W4_DIR}")
            await sandbox.write_file(f"{W4_DIR}/w4_agent_daemon.py", W4_AGENT_DAEMON_CODE)
            env_exports = (
                f"W4_PEER_HOST={shlex.quote(ep.host)} "
                f"W4_PEER_HTTP_PORT={ep.http_port} "
                f"W4_PEER_RESP_PORT={ep.resp_port} "
                f"W4_SESSION_TAG={shlex.quote(session_tag)} "
                f"W4_STATE_SEED={shlex.quote(state_seed)}"
            )
            await sandbox.exec_command(
                f"if command -v setsid >/dev/null 2>&1; then "
                f"setsid env {env_exports} python3 -u {W4_DIR}/w4_agent_daemon.py </dev/null > {W4_LOG_FILE} 2>&1 & "
                f"else nohup env {env_exports} python3 -u {W4_DIR}/w4_agent_daemon.py </dev/null > {W4_LOG_FILE} 2>&1 & fi; "
                f"echo $! > {W4_PID_FILE}",
                cwd=W4_DIR,
            )

            ready = False
            for _ in range(25):
                try:
                    h_res, _ = await _call_w4_daemon(sandbox, "GET", "/health", timeout=4.0)
                    if h_res.get("ok"):
                        ready = True
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.2)
            if not ready:
                raise RuntimeError("w4_agent_daemon failed to start on 127.0.0.1:8898")

            init_res, _ = await _call_w4_daemon(sandbox, "POST", "/init", timeout=15.0)
            in0 = await sandbox.http_request("GET", W4_INBOUND_PORT, "/health", timeout=5.0)
            proc0 = await collect_process_continuity(
                sandbox,
                "w4_agent_daemon",
                pid_file=W4_PID_FILE,
                ram_token=init_res.get("ram_token"),
                ram_counter=0,
            )

            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w4_turn_0_connected",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    process=proc0,
                    custom_digest=init_res.get("ram_token"),
                    custom_metrics={
                        "peer_host": ep.host,
                        "peer_http_port": ep.http_port,
                        "peer_resp_port": ep.resp_port,
                        "initial_host_routing_ip": ep.initial_observed_peer_ip,
                        "inbound_8010_ok": in0.status_code == 200,
                        "conn_ids": init_res.get("conn_ids"),
                    },
                )
            )

            total_cycles = self.injector_spec.target_cycles_k
            broke_loudly = False
            any_unhandled_conn_break = False
            for cycle in range(1, total_cycles + 1):
                current_cycle_idx = cycle
                matched_ctrl_sleep = self._compute_matched_control_sleep(
                    cycle, control_shadow_rng
                )

                push_state = {"attempted": False, "sent": False, "digest": ""}

                async def _push_mcp_while_paused(is_paused: bool) -> None:
                    # On Control ① (is_paused=False during matched sleep) OR when ②/③ is confirmed paused,
                    # push 1 async MCP SSE notification frame from HostPeerHub!
                    if cohort == CohortRole.CONTROL or is_paused:
                        push_state["attempted"] = True
                        sent, dig = await hub.push_mcp_sse_event(
                            channel=f"{session_tag}-push",
                            seq=cycle,
                            note=f"async_during_gap_c{cycle}",
                            session_tag=session_tag,
                            value=cycle * 100 + 11,
                        )
                        push_state["sent"] = sent
                        push_state["digest"] = dig

                outcome = await self.execute_inter_turn_gap(
                    sandbox,
                    cohort,
                    cycle,
                    rng,
                    preview_wake_port=W4_INBOUND_PORT,
                    during_pause_hook=_push_mcp_while_paused,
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
                            checkpoint_id=f"w4_turn_{cycle}_post_resume",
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

                # Trigger post-resume quiet-channel MCP SSE frame onto the pre-existing SSE socket
                quiet_sent, quiet_dig = await hub.push_mcp_sse_event(
                    channel=f"{session_tag}-quiet",
                    seq=cycle,
                    note=f"post_resume_quiet_c{cycle}",
                    session_tag=session_tag,
                    value=cycle * 100 + 22,
                )

                step_res, step_lat_ms = await _call_w4_daemon(
                    sandbox,
                    "POST",
                    "/step",
                    payload={
                        "cycle": cycle,
                        "quiet_was_sent": quiet_sent,
                        "quiet_digest": quiet_dig,
                        "push_attempted": push_state["attempted"],
                        "push_was_sent": push_state["sent"],
                        "push_digest": push_state["digest"],
                    },
                    timeout=25.0,
                )

                # Inbound CubeProxy :8010 check after resume
                in_ok = False
                in_status = 0
                in_lat: float | None = None
                try:
                    in_resp = await sandbox.http_request(
                        "GET", W4_INBOUND_PORT, "/health", timeout=8.0
                    )
                    in_status = in_resp.status_code
                    in_ok = 200 <= in_resp.status_code < 300
                    in_lat = round(in_resp.latency_ms, 2)
                except Exception:
                    in_ok = False
                    in_status = 0

                ch_models: list[LongConnChannelResult] = []
                for raw_ch in step_res.get("channels") or []:
                    m = LongConnChannelResult(**raw_ch)
                    if not m.new_conn_ok:
                        any_unhandled_conn_break = True
                    if (
                        cohort != CohortRole.CONTROL
                        and m.verdict == SocketPostResumeVerdict.FAST_RESET_BOUNDARY
                    ):
                        stats.boundary_fast_reset_count += 1
                    ch_models.append(m)

                host_ip_changed = bool(
                    outcome.pre_pause_host_ip
                    and outcome.post_resume_host_ip
                    and outcome.pre_pause_host_ip != outcome.post_resume_host_ip
                )
                lc_obs = ExternalLongConnObservation(
                    channels=ch_models,
                    inbound_proxy_ok=in_ok,
                    inbound_proxy_status=in_status,
                    inbound_proxy_latency_ms=in_lat,
                    pre_pause_host_routing_ip=outcome.pre_pause_host_ip,
                    post_resume_host_routing_ip=outcome.post_resume_host_ip,
                    host_routing_ip_changed=host_ip_changed,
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
                proc_obs = await collect_process_continuity(
                    sandbox,
                    "w4_agent_daemon",
                    pid_file=W4_PID_FILE,
                    ram_token=step_res.get("ram_token"),
                    ram_counter=step_res.get("turn"),
                )
                mid_turn_obs = await self.capture_mid_turn_end(
                    sandbox,
                    mt_ctx,
                    warm_step_latency_ms=in_lat or step_lat_ms,
                    subsequent_step_latencies_ms=[in_lat] if in_lat is not None else (),
                )

                if cohort != CohortRole.CONTROL and outcome.paused_executed:
                    stats.completed_cycles += 1

                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=cycle,
                        checkpoint_id=f"w4_turn_{cycle}_post_resume",
                        pause_cycle_index=cycle,
                        actually_paused=outcome.paused_executed,
                        wall_timestamp=time.time(),
                        process=proc_obs,
                        network=net_obs,
                        control_plane=outcome.control_plane,
                        mid_turn_activity=mid_turn_obs,
                        long_conn=lc_obs,
                        custom_digest=step_res.get("ram_token"),
                    )
                )

            if not broke_loudly and records:
                fin_res, _ = await _call_w4_daemon(
                    sandbox, "POST", "/finalize", timeout=12.0
                )
                truth = hub.get_session_ground_truth(session_tag)
                agent_sum = int(fin_res.get("agent_reported_sum", 0))
                expected_sum = int(truth["expected_deliverable_sum"])
                deliv_ok = agent_sum == expected_sum
                records[-1].deliverable = DeliverableObservation(
                    deliverable_name="w4_session_event_and_ledger_sum",
                    agent_reported_sum=agent_sum,
                    expected_deliverable_sum=expected_sum,
                    external_ledger_total=int(truth["ledger_sum"]),
                    expected_ledger_total=int(truth["ledger_sum"]),
                    external_ledger_entries=int(truth["ledger_entries_count"]),
                    deliverable_matches=deliv_ok,
                    notes=(
                        f"agent_events_sum={fin_res.get('agent_received_events_sum')}, "
                        f"hub_events_sum={truth['emitted_events_sum']}, "
                        f"ledger_sum={truth['ledger_sum']}"
                    ),
                )
                stats.agent_verdict = (
                    AgentVerdict.ERROR if any_unhandled_conn_break else AgentVerdict.SUCCESS
                )
                stats.ground_truth_verdict_hint = (
                    GroundTruthVerdict.CORRECT if deliv_ok else GroundTruthVerdict.WRONG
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
            if current_cycle_idx == 0:
                try:
                    lg = await sandbox.exec_command(
                        f"tail -n 25 {shlex.quote(W4_LOG_FILE)} 2>/dev/null || true",
                        timeout=4.0,
                    )
                    if lg.stdout.strip():
                        log_tail = f" [daemon.log: {lg.stdout.strip()[-240:]}]"
                except Exception:
                    pass
            err_txt = f"{type(exc).__name__}: {exc}".rstrip(": ") + log_tail
            paused_so_far = bool(cohort != CohortRole.CONTROL and current_cycle_idx >= 1)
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
        finally:
            try:
                hub.cleanup_session_sockets(session_tag)
            except Exception:
                pass
            if local_hub is not None:
                await local_hub.stop()
                self.backend.peer_hub = None

        return records, stats
