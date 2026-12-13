"""Abstract SandboxBackend and SandboxInstance interfaces (Phase 2)."""

from __future__ import annotations

import abc
import asyncio
import json
import shlex
from dataclasses import dataclass, field
from typing import Any

from pause_bench.contract.tracker import ContractTracker
from pause_bench.models import (
    CalibrationResult,
    CohortRole,
    ContractSpec,
    NetworkIdentitySnapshot,
)


@dataclass
class ExecResult:
    exit_code: int
    stdout: str
    stderr: str
    duration_ms: float


@dataclass
class HttpResponseInfo:
    status_code: int
    text: str
    headers: dict[str, str] = field(default_factory=dict)
    latency_ms: float = 0.0


@dataclass
class SandboxInfo:
    sandbox_id: str
    state: str
    started_at: str | None = None
    end_at: str | None = None
    host_routing_ip: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    lifecycle: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)


class StreamHandle:
    """Async handle representing an open streaming stdout subscription."""

    def __init__(self, name: str, close_coro: Any = None) -> None:
        self.name = name
        self._queue: asyncio.Queue[str | None] = asyncio.Queue()
        self._buffer: list[str] = []
        self._closed = False
        self._close_coro = close_coro
        self.error: str | None = None

    def push_line(self, line: str) -> None:
        if not self._closed:
            self._buffer.append(line)
            self._queue.put_nowait(line)

    def mark_eof(self, error: str | None = None) -> None:
        if error:
            self.error = error
        self._queue.put_nowait(None)

    def drain_lines(self) -> list[str]:
        out: list[str] = []
        while not self._queue.empty():
            item = self._queue.get_nowait()
            if item is not None:
                out.append(item)
        return out

    async def wait_for_new_lines(self, min_count: int = 2, timeout: float = 4.0) -> list[str]:
        collected = self.drain_lines()
        if len(collected) >= min_count:
            return collected
        deadline = asyncio.get_running_loop().time() + timeout
        while len(collected) < min_count:
            rem = deadline - asyncio.get_running_loop().time()
            if rem <= 0:
                break
            try:
                item = await asyncio.wait_for(self._queue.get(), timeout=rem)
            except asyncio.TimeoutError:
                break
            if item is None:
                break
            collected.append(item)
        return collected

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._close_coro is not None:
            await self._close_coro()


class SandboxInstance(abc.ABC):
    """A single running/paused sandbox instance wrapped with contract & silence guards."""

    def __init__(
        self,
        sandbox_id: str,
        cohort: CohortRole,
        tracker: ContractTracker,
        initial_metadata: dict[str, str] | None = None,
    ) -> None:
        self.sandbox_id = sandbox_id
        self.cohort = cohort
        self.tracker = tracker
        self.initial_metadata = dict(initial_metadata or {})
        self.last_known_ip: str | None = None
        self.last_known_host_ip: str | None = None
        self._resolved_peer_host: str | None = None

    @property
    def peer_hub(self) -> Any:
        backend = getattr(self, "_backend", None)
        return getattr(backend, "peer_hub", None) if backend is not None else None

    async def exec_command(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        self.tracker.on_request_start(operation=f"exec:{command[:40]}")
        try:
            return await self._exec_command_impl(command, cwd=cwd, timeout=timeout, env=env)
        finally:
            self.tracker.on_request_end()

    async def write_file(self, path: str, content: str | bytes) -> None:
        self.tracker.on_request_start(operation=f"write_file:{path}")
        try:
            await self._write_file_impl(path, content)
        finally:
            self.tracker.on_request_end()

    async def read_file(self, path: str) -> str:
        self.tracker.on_request_start(operation=f"read_file:{path}")
        try:
            return await self._read_file_impl(path)
        finally:
            self.tracker.on_request_end()

    async def http_request(
        self,
        method: str,
        port: int,
        path: str,
        *,
        json_body: Any = None,
        timeout: float = 10.0,
    ) -> HttpResponseInfo:
        self.tracker.on_request_start(operation=f"http:{method}:{port}{path}")
        try:
            return await self._http_request_impl(
                method, port, path, json_body=json_body, timeout=timeout
            )
        finally:
            self.tracker.on_request_end()

    async def start_stream_command(
        self,
        command: str,
        *,
        name: str = "stdout_stream",
        cwd: str | None = None,
    ) -> StreamHandle:
        # Starting a stream counts as one initial request; ongoing frames do NOT refresh C.
        self.tracker.on_request_start(operation=f"start_stream:{name}")
        try:
            return await self._start_stream_command_impl(command, name=name, cwd=cwd)
        finally:
            self.tracker.on_request_end()

    async def get_sandbox_ip(self) -> str | None:
        snap = await self.get_network_identity()
        return snap.guest_internal_ip

    async def get_network_identity(self) -> NetworkIdentitySnapshot:
        """Capture both Guest Internal IP and Host CNI Routing IP in a single guest probe."""
        hub = self.peer_hub
        whoami_url: str | None = None
        if hub is not None and getattr(hub, "http_port", 0) > 0:
            if not self._resolved_peer_host:
                try:
                    ep = await hub.resolve_for_sandbox(self)
                    self._resolved_peer_host = ep.host
                except Exception:
                    self._resolved_peer_host = None
            if self._resolved_peer_host:
                whoami_url = f"http://{self._resolved_peer_host}:{hub.http_port}/whoami"

        py = (
            "import json, socket, urllib.request\n"
            "s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n"
            "g_ip = '127.0.0.1'\n"
            "try:\n"
            "    s.connect(('10.255.255.255', 1))\n"
            "    g_ip = s.getsockname()[0]\n"
            "except Exception:\n"
            "    pass\n"
            "finally:\n"
            "    s.close()\n"
            "h_ip = None\n"
            f"w_url = {whoami_url!r}\n"
            "if w_url:\n"
            "    try:\n"
            "        req = urllib.request.Request(w_url, headers={'Connection': 'close'})\n"
            "        with urllib.request.urlopen(req, timeout=2.5) as r:\n"
            "            h_ip = json.loads(r.read().decode('utf-8')).get('observed_peer_ip')\n"
            "    except Exception:\n"
            "        pass\n"
            "print(json.dumps({'guest_ip': g_ip, 'host_ip': h_ip}))\n"
        )
        res = await self.exec_command(f"python3 -c {shlex.quote(py)}", timeout=12.0)
        guest_ip: str | None = None
        host_ip: str | None = None
        if res.exit_code == 0 and res.stdout.strip():
            raw_line = res.stdout.strip().splitlines()[-1].strip()
            try:
                parsed = json.loads(raw_line)
                guest_ip = parsed.get("guest_ip")
                host_ip = parsed.get("host_ip")
            except Exception:
                # Fallback for mock transports returning a plain IP line
                guest_ip = raw_line

        if host_ip is None and not self.tracker.in_silence_window and not self.tracker.get_info_refreshes_idle:
            try:
                info = await self.get_info()
                if info.host_routing_ip:
                    host_ip = info.host_routing_ip
            except Exception:
                pass

        if guest_ip:
            self.last_known_ip = guest_ip
        if host_ip:
            self.last_known_host_ip = host_ip
        return NetworkIdentitySnapshot(
            guest_internal_ip=guest_ip,
            host_routing_ip=host_ip,
        )

    async def get_info(self) -> SandboxInfo:
        self.tracker.assert_get_info_allowed()
        return await self._get_info_impl()

    async def pause(self) -> None:
        await self._pause_impl()

    async def resume(self, timeout: int | None = None) -> None:
        await self._resume_impl(timeout=timeout)
        self.tracker.mark_lifecycle_start_or_resume()

    async def extend_timeout(self, timeout_seconds: int) -> None:
        """Control-plane-only TTL renewal (must never touch guest processes)."""
        await self._extend_timeout_impl(timeout_seconds)

    async def create_snapshot(
        self, name: str | None = None, *, mode: str | None = None
    ) -> str:
        """Create a live VM/container snapshot; returns snapshot_id."""
        raise NotImplementedError("Snapshot creation is not enabled on this backend.")

    async def rollback(self, snapshot_id: str) -> None:
        """Rollback running sandbox to `snapshot_id` and reset lifecycle activity mark."""
        raise NotImplementedError("Rollback is not enabled on this backend.")

    async def delete_snapshot(self, snapshot_id: str) -> tuple[bool, str | None]:
        """Delete snapshot/template artifact (`DELETE /templates/{id}`) to audit Cat 5 & free disk."""
        return True, None

    async def kill(self) -> tuple[bool, int, str | None]:
        """Delete sandbox (running or paused). Returns (ok, retry_count, error_message)."""
        return await self._kill_impl()

    @abc.abstractmethod
    async def _exec_command_impl(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult: ...

    @abc.abstractmethod
    async def _write_file_impl(self, path: str, content: str | bytes) -> None: ...

    @abc.abstractmethod
    async def _read_file_impl(self, path: str) -> str: ...

    @abc.abstractmethod
    async def _http_request_impl(
        self,
        method: str,
        port: int,
        path: str,
        *,
        json_body: Any = None,
        timeout: float = 10.0,
    ) -> HttpResponseInfo: ...

    @abc.abstractmethod
    async def _start_stream_command_impl(
        self,
        command: str,
        *,
        name: str = "stdout_stream",
        cwd: str | None = None,
    ) -> StreamHandle: ...

    @abc.abstractmethod
    async def _get_info_impl(self) -> SandboxInfo: ...

    @abc.abstractmethod
    async def _pause_impl(self) -> None: ...

    @abc.abstractmethod
    async def _resume_impl(self, timeout: int | None = None) -> None: ...

    @abc.abstractmethod
    async def _extend_timeout_impl(self, timeout_seconds: int) -> None: ...

    @abc.abstractmethod
    async def _kill_impl(self) -> tuple[bool, int, str | None]: ...


class SandboxBackend(abc.ABC):
    """Abstract factory and cluster-level inspector for a sandbox platform."""

    name: str = "abstract"
    is_calibration_only: bool = False
    peer_hub: Any = None

    @abc.abstractmethod
    async def calibrate(self, contract: ContractSpec) -> CalibrationResult: ...

    @abc.abstractmethod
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
    ) -> SandboxInstance: ...

    @abc.abstractmethod
    async def list_sandboxes(self, *, state: str | None = None) -> list[SandboxInfo]: ...

    async def close(self) -> None:
        return None
