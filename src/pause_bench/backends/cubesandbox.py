"""Dual-mode Tencent Cloud CubeSandbox v0.8.0 / E2B-compatible backend adapter.

Verified byte-for-byte against official `cubesandbox==0.8.0` Python SDK wire protocol:
1. Local/Self-Hosted CubeProxy direct routing (`CUBE_PROXY_NODE_IP=127.0.0.1`, port `80`)
   injecting `Host: <port>-<sandbox_id>.<domain>` (default domain `cube.app`) and connecting
   control plane to `http://127.0.0.1:3000`.
2. Public Cloud Managed / Official HTTPS domain routing when `CUBE_PROXY_NODE_IP` is unset.
3. Exact `envd` (:49983) Connect-RPC `POST /process.Process/Start` framing:
   - `Authorization: Basic <base64(user:)>` (default `root` -> `Basic cm9vdDo=`)
   - `X-Access-Token` (when `envdAccessToken` is returned)
   - `X-API-Key` + `e2b-traffic-access-token` / `cube-traffic-access-token`
   - `Connect-Protocol-Version: 1`, `Connect-Content-Encoding: identity`,
     `Connect-Timeout-Ms` (omitted on unbounded streams), `"stdin": False`,
     and base64 `event.data.stdout` / `stderr` protobuf-JSON decoding.
4. Exact `envd` (:49983) `/files` upload (`application/octet-stream` primary +
   `multipart/form-data` automatic fallback).
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import struct
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import httpx

from pause_bench.backends.base import (
    ExecResult,
    HttpResponseInfo,
    SandboxBackend,
    SandboxInfo,
    SandboxInstance,
    StreamHandle,
)
from pause_bench.contract.tracker import ContractTracker
from pause_bench.models import CalibrationResult, CohortRole, ContractSpec

ENVD_PORT = 49983
CONNECT_PROTOCOL_VERSION = "1"
CONNECT_CONTENT_TYPE = "application/connect+json"
CONNECT_COMPRESSED_FLAG = 0x01
CONNECT_END_STREAM_FLAG = 0x02
MAX_CONNECT_ENVELOPE_SIZE = 64 * 1024 * 1024

# Route budgets matching CubeAPI/src/routes.rs & cubesandbox/_config.py
PAUSE_RESUME_REQUEST_TIMEOUT_S = 160.0
SNAPSHOT_REQUEST_TIMEOUT_S = 280.0


def _basic_auth_user(user: str) -> str:
    token = base64.b64encode(f"{user}:".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


@dataclass
class CubeSandboxConfig:
    api_url: str = "http://127.0.0.1:3000"
    api_key: str = ""
    sandbox_domain: str = "cube.app"
    default_template_id: str = "base"
    proxy_node_ip: str | None = None
    proxy_port_http: int = 80
    dataplane_scheme: str = "http"
    traffic_access_token: str | None = None
    envd_access_token: str | None = None
    envd_username: str = "root"
    fallback_control_ttl_seconds: int = 3600
    pause_settle_wait: bool = True
    pause_settle_timeout_seconds: float = 60.0
    verify_tls: bool = True
    network_allow_out: list[str] | None = None

    @classmethod
    def from_env(cls, overrides: dict[str, Any] | None = None) -> "CubeSandboxConfig":
        ov = overrides or {}
        is_e2b_cloud_only = bool(
            os.getenv("E2B_API_KEY")
            and not os.getenv("CUBE_API_URL")
            and not os.getenv("CUBE_PROXY_NODE_IP")
            and not ov.get("api_url")
            and not ov.get("proxy_node_ip")
        )
        default_domain = "e2b.app" if is_e2b_cloud_only else "cube.app"
        domain = (
            ov.get("sandbox_domain")
            or os.getenv("CUBE_SANDBOX_DOMAIN")
            or os.getenv("E2B_DOMAIN")
            or default_domain
        )
        default_api_url = (
            f"https://api.{domain}" if is_e2b_cloud_only else "http://127.0.0.1:3000"
        )
        api_url = (
            ov.get("api_url")
            or os.getenv("CUBE_API_URL")
            or os.getenv("E2B_API_URL")
            or default_api_url
        )
        api_key = (
            ov.get("api_key")
            or os.getenv("CUBE_API_KEY")
            or os.getenv("E2B_API_KEY")
            or ""
        )
        proxy_ip = ov.get("proxy_node_ip") or os.getenv("CUBE_PROXY_NODE_IP") or None
        proxy_port = int(
            ov.get("proxy_port_http") or os.getenv("CUBE_PROXY_PORT_HTTP") or 80
        )
        default_scheme = (
            "http"
            if (proxy_ip or api_url.startswith("http://"))
            else "https"
        )
        scheme = ov.get("dataplane_scheme") or os.getenv(
            "CUBE_DATAPLANE_SCHEME", default_scheme
        )
        template_id = (
            ov.get("default_template_id")
            or os.getenv("CUBE_TEMPLATE_ID")
            or os.getenv("E2B_TEMPLATE_ID")
            or "base"
        )
        default_user = "user" if is_e2b_cloud_only else "root"
        raw_allow_out = (
            ov.get("network_allow_out")
            or (ov.get("network") or {}).get("allowOut")
            or os.getenv("CUBE_NETWORK_ALLOW_OUT")
        )
        allow_out: list[str] | None
        if isinstance(raw_allow_out, str):
            allow_out = [x.strip() for x in raw_allow_out.split(",") if x.strip()]
        elif isinstance(raw_allow_out, list):
            allow_out = [str(x).strip() for x in raw_allow_out if str(x).strip()]
        elif proxy_ip and not is_e2b_cloud_only:
            # Self-hosted CubeSandbox blocks RFC1918 egress via eBPF unless network.allowOut is set
            allow_out = ["0.0.0.0/0"]
        else:
            allow_out = None
        return cls(
            api_url=str(api_url).rstrip("/"),
            api_key=str(api_key),
            sandbox_domain=str(domain),
            default_template_id=str(template_id),
            proxy_node_ip=proxy_ip,
            proxy_port_http=proxy_port,
            dataplane_scheme=str(scheme),
            traffic_access_token=ov.get("traffic_access_token")
            or os.getenv("CUBE_TRAFFIC_ACCESS_TOKEN"),
            envd_access_token=ov.get("envd_access_token")
            or os.getenv("CUBE_ENVD_ACCESS_TOKEN"),
            envd_username=str(
                ov.get("envd_username") or os.getenv("CUBE_ENVD_USER") or default_user
            ),
            fallback_control_ttl_seconds=int(
                ov.get("fallback_control_ttl_seconds", 3600)
            ),
            pause_settle_wait=bool(ov.get("pause_settle_wait", True)),
            pause_settle_timeout_seconds=float(
                ov.get("pause_settle_timeout_seconds", 60.0)
            ),
            verify_tls=bool(ov.get("verify_tls", True)),
            network_allow_out=allow_out,
        )

    def build_dataplane_target(
        self,
        sandbox_id: str,
        port: int,
        path: str,
        *,
        domain_override: str | None = None,
        traffic_token: str | None = None,
        envd_token: str | None = None,
        include_envd_user_auth: bool = True,
    ) -> tuple[str, dict[str, str]]:
        """Return (url, headers) honoring Managed Cloud vs. Self-Hosted CubeProxy routing."""
        clean_path = path if path.startswith("/") else f"/{path}"
        domain = domain_override or self.sandbox_domain
        virtual_host = f"{port}-{sandbox_id}.{domain}"

        headers: dict[str, str] = {}
        # CubeProxy forwards to auth middleware when auth-callback is enabled on CubeAPI
        if self.api_key:
            headers["X-API-Key"] = self.api_key

        eff_traffic = traffic_token or self.traffic_access_token
        if eff_traffic:
            headers["e2b-traffic-access-token"] = eff_traffic
            headers["cube-traffic-access-token"] = eff_traffic

        eff_envd = envd_token or self.envd_access_token
        if port == ENVD_PORT:
            if eff_envd:
                headers["X-Access-Token"] = eff_envd
            if include_envd_user_auth and self.envd_username:
                headers["Authorization"] = _basic_auth_user(self.envd_username)

        if self.proxy_node_ip:
            port_part = "" if self.proxy_port_http == 80 else f":{self.proxy_port_http}"
            url = f"http://{self.proxy_node_ip}{port_part}{clean_path}"
            headers["Host"] = virtual_host
        else:
            url = f"{self.dataplane_scheme}://{virtual_host}{clean_path}"

        return url, headers


def encode_connect_envelope(payload: dict[str, Any], flags: int = 0) -> bytes:
    """Encode a Connect-RPC streaming envelope: [flags:1B][length:4B BE][json]."""
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return struct.pack(">BI", flags, len(raw)) + raw


def iter_connect_envelopes(buffer: bytearray) -> list[tuple[int, dict[str, Any]]]:
    """Drain complete Connect-RPC envelopes from a byte buffer."""
    frames: list[tuple[int, dict[str, Any]]] = []
    while len(buffer) >= 5:
        flags, length = struct.unpack(">BI", buffer[:5])
        if length > MAX_CONNECT_ENVELOPE_SIZE:
            raise RuntimeError(f"Connect stream frame too large: {length} bytes")
        if len(buffer) < 5 + length:
            break
        if flags & CONNECT_COMPRESSED_FLAG:
            raise RuntimeError("Unsupported compressed Connect stream frame")
        body = bytes(buffer[5 : 5 + length])
        del buffer[: 5 + length]
        if body:
            frames.append((flags, json.loads(body.decode("utf-8", errors="replace"))))
        else:
            frames.append((flags, {}))
    return frames


def _exit_code_from_status(status: object) -> int | None:
    if not isinstance(status, str):
        return None
    m = re.search(r"(?:exit status|exited with code)\s+(-?\d+)", status)
    if m:
        return int(m.group(1))
    sig = re.search(r"(?:signal|terminated by signal)\s+(\d+)", status)
    if sig:
        return 128 + int(sig.group(1))
    if status == "exited":
        return 0
    return None


def _decode_proto_bytes(val: str | bytes) -> bytes:
    """Decode protobuf JSON `bytes` field (always standard base64 in Connect-JSON)."""
    if isinstance(val, bytes):
        return val
    return base64.b64decode(val)


def _extract_envd_event(msg: dict[str, Any]) -> tuple[bytes, bytes, int | None, str | None]:
    """Parse stdout, stderr, exit_code, error from an envd Process/Start stream frame."""
    if "error" in msg and isinstance(msg["error"], dict):
        err_obj = msg["error"]
        code = err_obj.get("code")
        err_msg = (err_obj.get("message") or "Connect stream error").strip()
        return b"", b"", None, (f"{code}: {err_msg}" if code else err_msg)

    ev = msg.get("event") or {}
    data_ev = ev.get("data") or {}
    stdout_b = b""
    stderr_b = b""
    if isinstance(data_ev, dict):
        if data_ev.get("stdout"):
            stdout_b = _decode_proto_bytes(data_ev["stdout"])
        if data_ev.get("stderr"):
            stderr_b = _decode_proto_bytes(data_ev["stderr"])

    end_ev = ev.get("end")
    exit_code: int | None = None
    end_err: str | None = None
    if isinstance(end_ev, dict):
        if "exitCode" in end_ev:
            exit_code = int(end_ev["exitCode"])
        elif "exit_code" in end_ev:
            exit_code = int(end_ev["exit_code"])
        elif _exit_code_from_status(end_ev.get("status")) is not None:
            exit_code = _exit_code_from_status(end_ev.get("status"))
        elif end_ev.get("exited") is True:
            # Proto3 JSON omits exitCode when value == 0 unless EmitUnpopulated is set
            exit_code = 0
        if end_ev.get("error"):
            end_err = str(end_ev["error"])

    return stdout_b, stderr_b, exit_code, end_err


class CubeSandboxInstance(SandboxInstance):
    """Live CubeSandbox v0.8.0 / E2B sandbox backed by REST control plane + envd :49983."""

    def __init__(
        self,
        sandbox_id: str,
        cohort: CohortRole,
        tracker: ContractTracker,
        backend: "CubeSandboxBackend",
        *,
        domain: str | None = None,
        traffic_access_token: str | None = None,
        envd_access_token: str | None = None,
        initial_metadata: dict[str, str] | None = None,
        enable_ttl_renew_loop: bool = False,
        ttl_renew_seconds: int = 3600,
    ) -> None:
        super().__init__(
            sandbox_id=sandbox_id,
            cohort=cohort,
            tracker=tracker,
            initial_metadata=initial_metadata,
        )
        self._backend = backend
        self._domain = domain
        self._traffic_token = traffic_access_token
        self._envd_token = envd_access_token
        self._dp_client: httpx.AsyncClient = self._backend.new_dataplane_client()
        self._renew_task: asyncio.Task[None] | None = None
        if enable_ttl_renew_loop:
            self._renew_task = asyncio.create_task(
                self._control_plane_ttl_renew_loop(ttl_renew_seconds)
            )

    async def _reset_dataplane_client(self) -> None:
        """Close & recreate this sandbox's pooled HTTP connections (required after rollback)."""
        old = self._dp_client
        self._dp_client = self._backend.new_dataplane_client()
        try:
            await old.aclose()
        except Exception:
            pass

    async def _control_plane_ttl_renew_loop(self, ttl_seconds: int) -> None:
        interval = max(10.0, ttl_seconds * 0.5)
        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    await self._extend_timeout_impl(ttl_seconds)
                except Exception:
                    pass
        except asyncio.CancelledError:
            return

    def _dp_target(
        self, port: int, path: str, *, include_envd_user_auth: bool = True
    ) -> tuple[str, dict[str, str]]:
        return self._backend.config.build_dataplane_target(
            self.sandbox_id,
            port,
            path,
            domain_override=self._domain,
            traffic_token=self._traffic_token,
            envd_token=self._envd_token,
            include_envd_user_auth=include_envd_user_auth,
        )

    async def _exec_command_impl(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        """Execute command over envd :49983 Connect-RPC Process/Start (never Jupyter :49999)."""
        url, headers = self._dp_target(ENVD_PORT, "/process.Process/Start")
        headers["Content-Type"] = CONNECT_CONTENT_TYPE
        headers["Connect-Protocol-Version"] = CONNECT_PROTOCOL_VERSION
        headers["Connect-Content-Encoding"] = "identity"

        eff_timeout = timeout if (timeout is not None and timeout > 0) else None
        if eff_timeout is not None:
            headers["Connect-Timeout-Ms"] = str(int(eff_timeout * 1000))

        req_payload: dict[str, Any] = {
            "process": {
                "cmd": "/bin/bash",
                "args": ["-l", "-c", command],
                "envs": env or {},
                "cwd": cwd or "",
            },
            "stdin": False,
        }
        body = encode_connect_envelope(req_payload, flags=0)

        t0 = time.perf_counter()
        stdout_chunks: list[bytes] = []
        stderr_chunks: list[bytes] = []
        exit_code: int | None = None
        buf = bytearray()

        req_timeout = httpx.Timeout(
            connect=30.0, read=eff_timeout, write=30.0, pool=30.0
        )
        async with self._dp_client.stream(
            "POST", url, content=body, headers=headers, timeout=req_timeout
        ) as resp:
            if resp.status_code >= 400:
                err_text = (await resp.aread()).decode("utf-8", errors="replace")
                raise RuntimeError(
                    f"envd Process/Start HTTP {resp.status_code}: {err_text[:300]}"
                )
            async for chunk in resp.aiter_bytes():
                if not chunk:
                    continue
                buf.extend(chunk)
                for flags, msg in iter_connect_envelopes(buf):
                    if flags & CONNECT_END_STREAM_FLAG:
                        _, _, _, trailer_err = _extract_envd_event(msg)
                        if trailer_err:
                            raise RuntimeError(f"envd trailer error: {trailer_err}")
                        continue
                    out_b, err_b, ec, end_err = _extract_envd_event(msg)
                    if out_b:
                        stdout_chunks.append(out_b)
                    if err_b:
                        stderr_chunks.append(err_b)
                    if ec is not None:
                        exit_code = ec
                    elif end_err:
                        raise RuntimeError(f"envd process failed: {end_err}")

        if buf:
            raise RuntimeError("envd Connect stream ended with truncated envelope")
        if exit_code is None:
            raise RuntimeError("envd process stream ended without EndEvent")

        dur_ms = (time.perf_counter() - t0) * 1000.0
        return ExecResult(
            exit_code=exit_code,
            stdout=b"".join(stdout_chunks).decode("utf-8", errors="replace"),
            stderr=b"".join(stderr_chunks).decode("utf-8", errors="replace"),
            duration_ms=dur_ms,
        )

    async def _start_stream_command_impl(
        self,
        command: str,
        *,
        name: str = "stdout_stream",
        cwd: str | None = None,
    ) -> StreamHandle:
        """Open an unbounded envd :49983 streaming Process/Start subscription (no Connect-Timeout-Ms)."""
        url, headers = self._dp_target(ENVD_PORT, "/process.Process/Start")
        headers["Content-Type"] = CONNECT_CONTENT_TYPE
        headers["Connect-Protocol-Version"] = CONNECT_PROTOCOL_VERSION
        headers["Connect-Content-Encoding"] = "identity"
        # Deliberately omit Connect-Timeout-Ms for unbounded streams (0 means immediate deadline!)

        req_payload: dict[str, Any] = {
            "process": {
                "cmd": "/bin/bash",
                "args": ["-l", "-c", command],
                "envs": {},
                "cwd": cwd or "",
            },
            "stdin": False,
        }
        body = encode_connect_envelope(req_payload, flags=0)

        cancel_ev = asyncio.Event()

        async def _close_task() -> None:
            cancel_ev.set()
            if not reader_task.done():
                reader_task.cancel()
                try:
                    await asyncio.wait_for(reader_task, timeout=0.5)
                except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                    pass

        handle = StreamHandle(name=name, close_coro=_close_task)

        async def _reader() -> None:
            buf = bytearray()
            line_partial = ""
            stream_timeout = httpx.Timeout(
                connect=30.0, read=None, write=30.0, pool=30.0
            )
            try:
                async with self._dp_client.stream(
                    "POST", url, content=body, headers=headers, timeout=stream_timeout
                ) as resp:
                    if resp.status_code >= 400:
                        txt = (await resp.aread()).decode("utf-8", errors="replace")
                        handle.mark_eof(f"HTTP {resp.status_code}: {txt[:200]}")
                        return
                    async for chunk in resp.aiter_bytes():
                        if cancel_ev.is_set():
                            break
                        if not chunk:
                            continue
                        buf.extend(chunk)
                        for flags, msg in iter_connect_envelopes(buf):
                            if flags & CONNECT_END_STREAM_FLAG:
                                _, _, _, tr_err = _extract_envd_event(msg)
                                if tr_err:
                                    handle.mark_eof(tr_err)
                                    return
                                continue
                            out_b, _, _, end_err = _extract_envd_event(msg)
                            if out_b:
                                line_partial += out_b.decode("utf-8", errors="replace")
                                while "\n" in line_partial:
                                    line, line_partial = line_partial.split("\n", 1)
                                    handle.push_line(line.rstrip("\r"))
                            if end_err:
                                handle.mark_eof(end_err)
                                return
                if line_partial.strip():
                    handle.push_line(line_partial.strip())
                handle.mark_eof()
            except asyncio.CancelledError:
                handle.mark_eof()
            except Exception as exc:
                handle.mark_eof(f"{type(exc).__name__}: {exc}".rstrip(": "))

        reader_task = asyncio.create_task(_reader())
        return handle

    async def _write_file_impl(self, path: str, content: str | bytes) -> None:
        """Write file via envd :49983 /files (octet-stream primary + multipart fallback, matching SDK 0.8.0)."""
        qpath = quote(path, safe="")
        qser = quote(self._backend.config.envd_username, safe="")
        url, base_headers = self._dp_target(
            ENVD_PORT, f"/files?path={qpath}&username={qser}"
        )
        data_bytes = content.encode("utf-8") if isinstance(content, str) else content

        octet_headers = dict(base_headers)
        octet_headers["Content-Type"] = "application/octet-stream"
        resp = await self._dp_client.post(
            url, headers=octet_headers, content=data_bytes, timeout=30.0
        )
        if resp.status_code >= 400:
            # Automatic fallback to multipart/form-data for E2B / older envd compatibility
            resp = await self._dp_client.post(
                url,
                headers=dict(base_headers),
                files={"file": (path, data_bytes)},
                timeout=30.0,
            )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"envd write_file({path}) HTTP {resp.status_code}: {resp.text[:200]}"
            )

    async def _read_file_impl(self, path: str) -> str:
        qpath = quote(path, safe="")
        qser = quote(self._backend.config.envd_username, safe="")
        url, headers = self._dp_target(
            ENVD_PORT, f"/files?path={qpath}&username={qser}"
        )
        resp = await self._dp_client.get(url, headers=headers, timeout=30.0)
        if resp.status_code >= 400:
            raise RuntimeError(
                f"envd read_file({path}) HTTP {resp.status_code}: {resp.text[:200]}"
            )
        if resp.headers.get("content-length") == "0":
            return ""
        return resp.text

    async def _http_request_impl(
        self,
        method: str,
        port: int,
        path: str,
        *,
        json_body: Any = None,
        timeout: float = 10.0,
    ) -> HttpResponseInfo:
        url, headers = self._dp_target(port, path, include_envd_user_auth=False)
        t0 = time.perf_counter()
        resp = await self._dp_client.request(
            method.upper(),
            url,
            headers=headers,
            json=json_body,
            timeout=timeout,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        return HttpResponseInfo(
            status_code=resp.status_code,
            text=resp.text,
            headers={k.lower(): v for k, v in resp.headers.items()},
            latency_ms=latency_ms,
        )

    async def _get_info_impl(self) -> SandboxInfo:
        resp = await self._backend.cp_request("GET", f"/sandboxes/{self.sandbox_id}")
        if resp.status_code >= 400:
            raise RuntimeError(
                f"GET /sandboxes/{self.sandbox_id} HTTP {resp.status_code}: {resp.text[:200]}"
            )
        return _parse_sandbox_info(resp.json())

    async def _pause_impl(self) -> None:
        resp = await self._backend.cp_request(
            "POST",
            f"/sandboxes/{self.sandbox_id}/pause",
            timeout=PAUSE_RESUME_REQUEST_TIMEOUT_S,
        )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"POST /sandboxes/{self.sandbox_id}/pause HTTP {resp.status_code}: {resp.text[:200]}"
            )
        if self._backend.config.pause_settle_wait and not self.tracker.get_info_refreshes_idle:
            deadline = time.monotonic() + self._backend.config.pause_settle_timeout_seconds
            while time.monotonic() < deadline:
                r_info = await self._backend.cp_request(
                    "GET", f"/sandboxes/{self.sandbox_id}"
                )
                if r_info.status_code < 300:
                    st = _parse_sandbox_info(r_info.json()).state
                    if st == "paused":
                        return
                await asyncio.sleep(0.5)
            raise TimeoutError(
                f"Sandbox {self.sandbox_id} did not settle into 'paused' state within "
                f"{self._backend.config.pause_settle_timeout_seconds}s"
            )

    async def _resume_impl(self, timeout: int | None = None) -> None:
        """Wake via /sandboxes/{id}/connect with 160s budget & bounded 503 Retry-After support."""
        body: dict[str, Any] = {}
        if timeout is not None:
            body["timeout"] = timeout

        for attempt in range(6):
            resp = await self._backend.cp_request(
                "POST",
                f"/sandboxes/{self.sandbox_id}/connect",
                json_body=body,
                timeout=PAUSE_RESUME_REQUEST_TIMEOUT_S,
            )
            if resp.status_code == 503 and attempt < 5:
                retry_after = float(resp.headers.get("Retry-After", "2"))
                await asyncio.sleep(min(10.0, max(0.5, retry_after)))
                continue
            if resp.status_code >= 400:
                raise RuntimeError(
                    f"POST /sandboxes/{self.sandbox_id}/connect HTTP {resp.status_code}: {resp.text[:200]}"
                )
            if resp.text.strip():
                data = resp.json()
                if data.get("envdAccessToken"):
                    self._envd_token = data["envdAccessToken"]
                if data.get("trafficAccessToken"):
                    self._traffic_token = data["trafficAccessToken"]
                if data.get("domain"):
                    self._domain = data["domain"]
            return

    async def _extend_timeout_impl(self, timeout_seconds: int) -> None:
        resp = await self._backend.cp_request(
            "POST",
            f"/sandboxes/{self.sandbox_id}/timeout",
            json_body={"timeout": int(timeout_seconds)},
        )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"POST /sandboxes/{self.sandbox_id}/timeout HTTP {resp.status_code}: {resp.text[:200]}"
            )

    async def create_snapshot(
        self, name: str | None = None, *, mode: str | None = None
    ) -> str:
        body: dict[str, Any] = {}
        if name is not None:
            body["name"] = name
        if mode is not None:
            body["mode"] = mode
        resp = await self._backend.cp_request(
            "POST",
            f"/sandboxes/{self.sandbox_id}/snapshots",
            json_body=body,
            timeout=SNAPSHOT_REQUEST_TIMEOUT_S,
        )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"create_snapshot HTTP {resp.status_code}: {resp.text[:200]}"
            )
        data = resp.json()
        return str(data.get("snapshotID") or data.get("snapshot_id") or data.get("id") or "")

    async def rollback(self, snapshot_id: str) -> None:
        resp = await self._backend.cp_request(
            "POST",
            f"/sandboxes/{self.sandbox_id}/rollback",
            json_body={"snapshotID": snapshot_id},
            timeout=SNAPSHOT_REQUEST_TIMEOUT_S,
        )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"rollback HTTP {resp.status_code}: {resp.text[:200]}"
            )
        if resp.text.strip():
            try:
                data = resp.json()
                if data.get("envdAccessToken"):
                    self._envd_token = data["envdAccessToken"]
                if data.get("trafficAccessToken"):
                    self._traffic_token = data["trafficAccessToken"]
                if data.get("domain"):
                    self._domain = data["domain"]
            except Exception:
                pass
        # Official cubesandbox v0.8.0 requirement: rollback restarts the VM process and
        # invalidates pooled client keep-alive sockets; reset this sandbox's pool cleanly.
        await self._reset_dataplane_client()
        self.tracker.mark_lifecycle_start_or_resume()

    async def delete_snapshot(self, snapshot_id: str) -> tuple[bool, str | None]:
        """Delete snapshot template via DELETE /templates/{snapshot_id} (Cat 5 audit & cleanup)."""
        if not snapshot_id:
            return True, None
        for attempt in range(5):
            resp = await self._backend.cp_request(
                "DELETE", f"/templates/{snapshot_id}"
            )
            if resp.status_code in (200, 204, 404):
                return True, None
            if resp.status_code == 503 and attempt < 4:
                wait_s = float(resp.headers.get("Retry-After", "2"))
                await asyncio.sleep(min(10.0, max(0.5, wait_s)))
                continue
            return (
                False,
                f"DELETE /templates/{snapshot_id} HTTP {resp.status_code}: {resp.text[:200]}",
            )
        return False, f"DELETE /templates/{snapshot_id} exhausted 503 retries"

    async def _kill_impl(self) -> tuple[bool, int, str | None]:
        if self._renew_task is not None:
            self._renew_task.cancel()
            try:
                await self._renew_task
            except (asyncio.CancelledError, Exception):
                pass
            self._renew_task = None

        try:
            await self._dp_client.aclose()
        except Exception:
            pass

        retries = 0
        for attempt in range(6):
            resp = await self._backend.cp_request(
                "DELETE", f"/sandboxes/{self.sandbox_id}"
            )
            if resp.status_code in (200, 204, 404):
                return True, retries, None
            if resp.status_code == 503 and attempt < 5:
                retries += 1
                wait_s = float(resp.headers.get("Retry-After", "2"))
                await asyncio.sleep(min(10.0, max(0.5, wait_s)))
                continue
            return (
                False,
                retries,
                f"DELETE /sandboxes/{self.sandbox_id} HTTP {resp.status_code}: {resp.text[:200]}",
            )
        return False, retries, "DELETE /sandboxes exhausted 503 retries"


def _parse_sandbox_info(raw: dict[str, Any]) -> SandboxInfo:
    sb_id = str(raw.get("sandboxID") or raw.get("sandboxId") or raw.get("id") or "")
    net_obj = raw.get("network") if isinstance(raw.get("network"), dict) else {}
    host_ip = (
        raw.get("ip")
        or raw.get("sandboxIP")
        or raw.get("hostIP")
        or raw.get("podIP")
        or raw.get("clientIP")
        or net_obj.get("ip")
    )
    return SandboxInfo(
        sandbox_id=sb_id,
        state=str(raw.get("state") or raw.get("status") or "unknown").lower(),
        started_at=raw.get("startedAt") or raw.get("started_at"),
        end_at=raw.get("endAt") or raw.get("end_at"),
        host_routing_ip=str(host_ip) if host_ip else None,
        metadata=dict(raw.get("metadata") or {}),
        lifecycle=dict(raw.get("lifecycle") or {}),
        raw=raw,
    )


class CubeSandboxBackend(SandboxBackend):
    """Control-plane + data-plane adapter for Tencent Cloud CubeSandbox v0.8.0 & E2B."""

    name = "cubesandbox"
    is_calibration_only = False

    def __init__(
        self,
        config: CubeSandboxConfig | None = None,
        *,
        cp_transport: httpx.AsyncBaseTransport | None = None,
        dp_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config or CubeSandboxConfig.from_env()
        self._dp_transport = dp_transport
        cp_headers = {"Content-Type": "application/json"}
        if self.config.api_key:
            cp_headers["X-API-Key"] = self.config.api_key

        self.cp_client = httpx.AsyncClient(
            base_url=self.config.api_url,
            headers=cp_headers,
            verify=self.config.verify_tls,
            transport=cp_transport,
            timeout=60.0,
        )
        self.dp_client = self.new_dataplane_client()
        self._supports_never_timeout: bool | None = None
        self._get_info_refreshes_idle: bool = False

    def new_dataplane_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            verify=self.config.verify_tls,
            transport=self._dp_transport,
            follow_redirects=True,
            timeout=60.0,
        )

    async def cp_request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: Any = None,
        timeout: float | None = None,
    ) -> httpx.Response:
        kwargs: dict[str, Any] = {"params": params}
        if json_body is not None:
            kwargs["json"] = json_body
        if timeout is not None:
            kwargs["timeout"] = timeout
        return await self.cp_client.request(method.upper(), path, **kwargs)

    async def calibrate(self, contract: ContractSpec) -> CalibrationResult:
        """Probe CubeAPI health, timeout=-1 support, and whether GET /sandboxes/{id} refreshes endAt."""
        notes: list[str] = []
        supports_never = True

        # 0. Optional /health check on CubeAPI (:3000)
        try:
            h_resp = await self.cp_request("GET", "/health", timeout=10.0)
            if h_resp.status_code < 300:
                notes.append(f"CubeAPI /health OK ({self.config.api_url}).")
        except Exception as exc:
            notes.append(f"CubeAPI /health probe warning: {exc}")

        # 1. Test timeout = -1 (NEVER_TIMEOUT)
        resp = await self.cp_request(
            "POST",
            "/sandboxes",
            json_body={
                "templateID": self.config.default_template_id,
                "timeout": -1,
                "metadata": {"pause_bench_canary": "never_timeout"},
            },
        )
        if resp.status_code in (400, 422):
            supports_never = False
            notes.append(
                f"timeout=-1 rejected (HTTP {resp.status_code}); Cohort ① will use "
                "autopause OFF + background control-plane TTL renewal."
            )
        elif resp.status_code < 300:
            sb_id = _parse_sandbox_info(resp.json()).sandbox_id
            if sb_id:
                await self.cp_request("DELETE", f"/sandboxes/{sb_id}")
            notes.append("timeout=-1 (NEVER_TIMEOUT) natively supported.")
        else:
            raise RuntimeError(
                f"Canary POST /sandboxes failed on {self.config.api_url} with templateID="
                f"{self.config.default_template_id!r}: HTTP {resp.status_code} {resp.text[:250]}"
            )

        # 2. Test whether GET /sandboxes/{id} refreshes endAt
        refreshes_idle = False
        probe_ttl = max(30, int(contract.idle_window_t_seconds))
        resp2 = await self.cp_request(
            "POST",
            "/sandboxes",
            json_body={
                "templateID": self.config.default_template_id,
                "timeout": probe_ttl,
                "metadata": {"pause_bench_canary": "get_info_side_effect"},
                "lifecycle": {"onTimeout": "kill", "autoResume": False},
            },
        )
        if resp2.status_code < 300:
            info0 = _parse_sandbox_info(resp2.json())
            sb_id2 = info0.sandbox_id
            try:
                r_first = await self.cp_request("GET", f"/sandboxes/{sb_id2}")
                end1 = (
                    _parse_sandbox_info(r_first.json()).end_at
                    if r_first.status_code < 300
                    else None
                )
                await asyncio.sleep(1.2)
                r_second = await self.cp_request("GET", f"/sandboxes/{sb_id2}")
                end2 = (
                    _parse_sandbox_info(r_second.json()).end_at
                    if r_second.status_code < 300
                    else None
                )
                if end1 and end2 and end2 != end1:
                    refreshes_idle = True
                    notes.append(
                        f"WARNING: GET /sandboxes/{{id}} moved endAt ({end1} -> {end2}); "
                        "blocking get_info() inside Zero-Probe Silence Windows."
                    )
                else:
                    notes.append("Verified GET /sandboxes/{id} does NOT refresh endAt.")
            finally:
                if sb_id2:
                    await self.cp_request("DELETE", f"/sandboxes/{sb_id2}")

        self._supports_never_timeout = supports_never
        self._get_info_refreshes_idle = refreshes_idle
        return CalibrationResult(
            backend_name=self.name,
            is_calibration_only_backend=False,
            supports_never_timeout=supports_never,
            get_info_refreshes_idle=refreshes_idle,
            notes=notes,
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
        tpl = template_id or self.config.default_template_id
        meta = dict(metadata or {})
        meta["pause_bench_cohort"] = cohort.value
        envs = dict(env_vars or {})

        use_ttl_renew_loop = False
        payload: dict[str, Any] = {
            "templateID": tpl,
            "envVars": envs,
            "metadata": meta,
        }
        if self.config.network_allow_out:
            payload["network"] = {"allowOut": list(self.config.network_allow_out)}

        if autopause_on:
            payload["timeout"] = max(1, int(round(contract.idle_window_t_seconds)))
            payload["lifecycle"] = {"onTimeout": "pause", "autoResume": True}
        elif never_timeout_preferred:
            if self._supports_never_timeout is False:
                payload["timeout"] = self.config.fallback_control_ttl_seconds
                payload["lifecycle"] = {"onTimeout": "kill", "autoResume": False}
                use_ttl_renew_loop = True
            else:
                payload["timeout"] = -1
        else:
            if self._supports_never_timeout is False:
                payload["timeout"] = self.config.fallback_control_ttl_seconds
                payload["lifecycle"] = {"onTimeout": "kill", "autoResume": False}
                use_ttl_renew_loop = True
            else:
                payload["timeout"] = -1

        resp = await self.cp_request("POST", "/sandboxes", json_body=payload)
        if resp.status_code in (400, 422) and payload.get("timeout") == -1:
            self._supports_never_timeout = False
            payload["timeout"] = self.config.fallback_control_ttl_seconds
            payload["lifecycle"] = {"onTimeout": "kill", "autoResume": False}
            use_ttl_renew_loop = True
            resp = await self.cp_request("POST", "/sandboxes", json_body=payload)

        if resp.status_code >= 400:
            raise RuntimeError(
                f"POST /sandboxes HTTP {resp.status_code}: {resp.text[:300]}"
            )

        data = resp.json()
        info = _parse_sandbox_info(data)
        tracker = ContractTracker(
            contract=contract,
            get_info_refreshes_idle=self._get_info_refreshes_idle,
        )
        return CubeSandboxInstance(
            sandbox_id=info.sandbox_id,
            cohort=cohort,
            tracker=tracker,
            backend=self,
            domain=data.get("domain"),
            traffic_access_token=data.get("trafficAccessToken"),
            envd_access_token=data.get("envdAccessToken"),
            initial_metadata=meta,
            enable_ttl_renew_loop=use_ttl_renew_loop,
            ttl_renew_seconds=self.config.fallback_control_ttl_seconds,
        )

    async def list_sandboxes(self, *, state: str | None = None) -> list[SandboxInfo]:
        """List sandboxes via /v2/sandboxes?state=... following x-next-token pagination."""
        wanted = {s.strip().lower() for s in state.split(",")} if state else None
        collected: list[SandboxInfo] = []
        next_token = ""

        while True:
            params: dict[str, Any] = {}
            if state:
                params["state"] = state
            if next_token:
                params["nextToken"] = next_token

            resp = await self.cp_request("GET", "/v2/sandboxes", params=params or None)
            if resp.status_code == 404 and not next_token:
                resp = await self.cp_request("GET", "/sandboxes", params=params or None)
            if resp.status_code >= 400:
                raise RuntimeError(
                    f"GET /v2/sandboxes HTTP {resp.status_code}: {resp.text[:200]}"
                )
            payload = resp.json()
            items = (
                payload.get("sandboxes", payload)
                if isinstance(payload, dict)
                else payload
            )
            for raw_item in items or []:
                parsed = _parse_sandbox_info(raw_item)
                if wanted is None or parsed.state in wanted:
                    collected.append(parsed)

            next_token = resp.headers.get("x-next-token", "").strip()
            if not next_token:
                break

        return collected

    async def close(self) -> None:
        await self.cp_client.aclose()
        await self.dp_client.aclose()
