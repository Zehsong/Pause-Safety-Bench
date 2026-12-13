"""Local Docker backend strictly for harness self-calibration & oracle verification.

NOTE: `is_calibration_only = True`. Results from this backend calibrate the
differential harness and CI tests; they are NEVER counted as cloud microVM
empirical findings.
"""

from __future__ import annotations

import asyncio
import base64
import shlex
import time
import uuid
from typing import Any, Literal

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
from pause_bench.models import CalibrationResult, CohortRole, ConditionType, ContractSpec


async def _run_host_cmd(args: list[str], timeout: float = 60.0) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        raise
    return (
        proc.returncode or 0,
        out_b.decode("utf-8", errors="replace"),
        err_b.decode("utf-8", errors="replace"),
    )


class LocalDockerInstance(SandboxInstance):
    """Docker-backed calibration sandbox supporting cgroup_freeze & rootfs_recreate."""

    def __init__(
        self,
        sandbox_id: str,
        container_name: str,
        image: str,
        cohort: CohortRole,
        tracker: ContractTracker,
        backend: "LocalDockerBackend",
        *,
        autopause_on: bool = False,
        initial_metadata: dict[str, str] | None = None,
        env_vars: dict[str, str] | None = None,
    ) -> None:
        super().__init__(
            sandbox_id=sandbox_id,
            cohort=cohort,
            tracker=tracker,
            initial_metadata=initial_metadata,
        )
        self.container_name = container_name
        self.current_image = image
        self._backend = backend
        self.autopause_on = autopause_on
        self.env_vars = dict(env_vars or {})
        self.state: str = "running"
        self.started_at: str = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self._gateway_last_activity: float = time.monotonic()
        self._op_lock = asyncio.Lock()
        self._sweeper_task: asyncio.Task[None] | None = None
        self._committed_images: list[str] = []
        if autopause_on:
            self._sweeper_task = asyncio.create_task(self._simulated_sweeper_loop())

    def _touch_gateway_activity(self) -> None:
        self._gateway_last_activity = time.monotonic()

    async def _simulated_sweeper_loop(self) -> None:
        """Simulates a platform idle sweeper (like cube-lifecycle-manager) locally."""
        sweep_cadence = min(0.5, max(0.1, self.tracker.contract.idle_window_t_seconds / 8.0))
        try:
            while True:
                await asyncio.sleep(sweep_cadence)
                async with self._op_lock:
                    if self.state != "running":
                        continue
                    idle_s = time.monotonic() - self._gateway_last_activity
                    if (
                        self.tracker.contract.condition == ConditionType.ACTIVE_REQUESTS_ZERO
                        and self.tracker.active_requests > 0
                    ):
                        continue
                    if idle_s >= self.tracker.contract.idle_window_t_seconds:
                        await self._do_pause_locked()
        except asyncio.CancelledError:
            return

    async def _auto_wake_if_needed(self) -> None:
        if not self.autopause_on:
            return
        async with self._op_lock:
            if self.state == "paused":
                await self._do_resume_locked()

    async def _get_container_ip(self) -> str:
        rc, out, _ = await _run_host_cmd(
            [
                "docker",
                "inspect",
                "-f",
                "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                self.container_name,
            ],
            timeout=10.0,
        )
        if rc == 0 and out.strip():
            return out.strip()
        return "127.0.0.1"

    async def _exec_command_impl(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        await self._auto_wake_if_needed()
        self._touch_gateway_activity()
        cmd = ["docker", "exec"]
        if cwd:
            cmd.extend(["-w", cwd])
        for k, v in (env or {}).items():
            cmd.extend(["-e", f"{k}={v}"])
        cmd.extend([self.container_name, "/bin/bash", "-lc", command])

        t0 = time.perf_counter()
        try:
            rc, out, err = await _run_host_cmd(cmd, timeout=timeout)
        finally:
            if self.tracker.contract.condition in (
                ConditionType.INGRESS_START_END_SILENCE,
                ConditionType.ACTIVE_REQUESTS_ZERO,
            ):
                self._touch_gateway_activity()
        dur_ms = (time.perf_counter() - t0) * 1000.0
        return ExecResult(exit_code=rc, stdout=out, stderr=err, duration_ms=dur_ms)

    async def _write_file_impl(self, path: str, content: str | bytes) -> None:
        await self._auto_wake_if_needed()
        self._touch_gateway_activity()
        raw = content.encode("utf-8") if isinstance(content, str) else content
        b64 = base64.b64encode(raw).decode("ascii")
        py_code = (
            "import base64, pathlib; "
            f"p = pathlib.Path({path!r}); "
            "p.parent.mkdir(parents=True, exist_ok=True); "
            f"p.write_bytes(base64.b64decode({b64!r}))"
        )
        rc, _, err = await _run_host_cmd(
            [
                "docker",
                "exec",
                self.container_name,
                "python3",
                "-c",
                py_code,
            ],
            timeout=30.0,
        )
        self._touch_gateway_activity()
        if rc != 0:
            raise RuntimeError(f"write_file({path}) failed: {err[:200]}")

    async def _read_file_impl(self, path: str) -> str:
        await self._auto_wake_if_needed()
        self._touch_gateway_activity()
        rc, out, err = await _run_host_cmd(
            ["docker", "exec", self.container_name, "cat", path], timeout=30.0
        )
        self._touch_gateway_activity()
        if rc != 0:
            raise RuntimeError(f"read_file({path}) failed: {err[:200]}")
        return out

    async def _http_request_impl(
        self,
        method: str,
        port: int,
        path: str,
        *,
        json_body: Any = None,
        timeout: float = 10.0,
    ) -> HttpResponseInfo:
        await self._auto_wake_if_needed()
        self._touch_gateway_activity()
        ip = await self._get_container_ip()
        clean_path = path if path.startswith("/") else f"/{path}"
        url = f"http://{ip}:{port}{clean_path}"
        t0 = time.perf_counter()
        try:
            resp = await self._backend.http_client.request(
                method.upper(), url, json=json_body, timeout=timeout
            )
            latency_ms = (time.perf_counter() - t0) * 1000.0
            return HttpResponseInfo(
                status_code=resp.status_code,
                text=resp.text,
                headers={k.lower(): v for k, v in resp.headers.items()},
                latency_ms=latency_ms,
            )
        finally:
            self._touch_gateway_activity()

    async def _start_stream_command_impl(
        self,
        command: str,
        *,
        name: str = "stdout_stream",
        cwd: str | None = None,
    ) -> StreamHandle:
        await self._auto_wake_if_needed()
        self._touch_gateway_activity()
        cmd = ["docker", "exec"]
        if cwd:
            cmd.extend(["-w", cwd])
        cmd.extend([self.container_name, "/bin/bash", "-lc", command])

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )

        async def _close_proc() -> None:
            if not reader_task.done():
                reader_task.cancel()
                try:
                    await asyncio.wait_for(reader_task, timeout=0.3)
                except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                    pass
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=0.5)
                except (asyncio.TimeoutError, Exception):
                    pass

        handle = StreamHandle(name=name, close_coro=_close_proc)

        async def _reader() -> None:
            assert proc.stdout is not None
            try:
                while True:
                    line_b = await proc.stdout.readline()
                    if not line_b:
                        break
                    handle.push_line(
                        line_b.decode("utf-8", errors="replace").rstrip("\r\n")
                    )
                handle.mark_eof()
            except asyncio.CancelledError:
                handle.mark_eof()
            except Exception as exc:
                handle.mark_eof(str(exc))

        reader_task = asyncio.create_task(_reader())
        return handle

    async def _get_info_impl(self) -> SandboxInfo:
        return SandboxInfo(
            sandbox_id=self.sandbox_id,
            state=self.state,
            started_at=self.started_at,
            end_at=None,
            metadata=dict(self.initial_metadata),
            lifecycle=(
                {"onTimeout": "pause", "autoResume": True}
                if self.autopause_on
                else {"onTimeout": "kill", "autoResume": False}
            ),
        )

    async def _do_pause_locked(self) -> None:
        if self.state == "paused":
            return
        if self._backend.pause_mechanism == "cgroup_freeze":
            rc, _, err = await _run_host_cmd(["docker", "pause", self.container_name])
            if rc != 0:
                raise RuntimeError(f"docker pause failed: {err[:200]}")
        else:
            # Filesystem-only stop & commit (discards RAM/processes on next resume)
            snap_tag = f"pause-bench-snap:{self.sandbox_id}-{len(self._committed_images)}"
            rc, _, err = await _run_host_cmd(
                ["docker", "commit", self.container_name, snap_tag]
            )
            if rc != 0:
                raise RuntimeError(f"docker commit failed: {err[:200]}")
            self._committed_images.append(snap_tag)
            self.current_image = snap_tag
            await _run_host_cmd(["docker", "rm", "-f", self.container_name])
        self.state = "paused"

    async def _do_resume_locked(self) -> None:
        if self.state == "running":
            return
        if self._backend.pause_mechanism == "cgroup_freeze":
            rc, _, err = await _run_host_cmd(["docker", "unpause", self.container_name])
            if rc != 0:
                raise RuntimeError(f"docker unpause failed: {err[:200]}")
        else:
            args = ["docker", "run", "-d", "--name", self.container_name]
            for k, v in self.env_vars.items():
                args.extend(["-e", f"{k}={v}"])
            args.extend([self.current_image, "sleep", "infinity"])
            rc, _, err = await _run_host_cmd(args)
            if rc != 0:
                raise RuntimeError(f"docker run on resume failed: {err[:200]}")
        self.state = "running"
        self._touch_gateway_activity()

    async def _pause_impl(self) -> None:
        async with self._op_lock:
            await self._do_pause_locked()

    async def _resume_impl(self, timeout: int | None = None) -> None:
        async with self._op_lock:
            await self._do_resume_locked()

    async def _extend_timeout_impl(self, timeout_seconds: int) -> None:
        self._touch_gateway_activity()

    async def create_snapshot(
        self, name: str | None = None, *, mode: str | None = None
    ) -> str:
        safe_suffix = (name or f"snap-{len(self._committed_images)}").lower().replace("_", "-")
        snap_tag = f"pause-bench-snap:{self.sandbox_id}-{safe_suffix}"
        async with self._op_lock:
            rc, _, err = await _run_host_cmd(
                ["docker", "commit", self.container_name, snap_tag]
            )
            if rc != 0:
                raise RuntimeError(f"docker commit snapshot failed: {err[:200]}")
            self._committed_images.append(snap_tag)
        return snap_tag

    async def rollback(self, snapshot_id: str) -> None:
        async with self._op_lock:
            await _run_host_cmd(["docker", "rm", "-f", self.container_name])
            args = ["docker", "run", "-d", "--name", self.container_name]
            for k, v in self.env_vars.items():
                args.extend(["-e", f"{k}={v}"])
            args.extend([snapshot_id, "sleep", "infinity"])
            rc, _, err = await _run_host_cmd(args)
            if rc != 0:
                raise RuntimeError(f"docker rollback recreate failed: {err[:200]}")
            self.current_image = snapshot_id
            self.state = "running"
            self._touch_gateway_activity()
        self.tracker.mark_lifecycle_start_or_resume()

    async def delete_snapshot(self, snapshot_id: str) -> tuple[bool, str | None]:
        async with self._op_lock:
            rc, _, err = await _run_host_cmd(["docker", "rmi", "-f", snapshot_id])
            if snapshot_id in self._committed_images:
                self._committed_images.remove(snapshot_id)
            if rc != 0:
                return False, err[:200]
            return True, None

    async def _kill_impl(self) -> tuple[bool, int, str | None]:
        if self._sweeper_task is not None:
            self._sweeper_task.cancel()
            try:
                await self._sweeper_task
            except (asyncio.CancelledError, Exception):
                pass
            self._sweeper_task = None

        async with self._op_lock:
            await _run_host_cmd(["docker", "rm", "-f", self.container_name])
            for img in self._committed_images:
                await _run_host_cmd(["docker", "rmi", "-f", img])
            self._committed_images.clear()
            self.state = "terminated"
        self._backend.unregister(self.sandbox_id)
        return True, 0, None


class LocalDockerBackend(SandboxBackend):
    """Calibration-only local Docker backend (`cgroup_freeze` or `rootfs_recreate`)."""

    name = "local_docker"
    is_calibration_only = True

    def __init__(
        self,
        image: str = "pause-bench-calib:latest",
        pause_mechanism: Literal["cgroup_freeze", "rootfs_recreate"] = "cgroup_freeze",
    ) -> None:
        self.image = image
        self.pause_mechanism = pause_mechanism
        self._instances: dict[str, LocalDockerInstance] = {}
        self.http_client = httpx.AsyncClient(timeout=30.0)

    def unregister(self, sandbox_id: str) -> None:
        self._instances.pop(sandbox_id, None)

    async def ensure_calibration_image(self) -> None:
        """Build the local calibration image once if not already present."""
        rc, _, _ = await _run_host_cmd(["docker", "image", "inspect", self.image])
        if rc == 0:
            return
        dockerfile = (
            "FROM python:3.12-slim\n"
            "RUN apt-get update && apt-get install -y --no-install-recommends "
            "git ca-certificates procps && rm -rf /var/lib/apt/lists/*\n"
            "RUN pip install --no-cache-dir fastapi uvicorn pytest pandas numpy httpx\n"
            "WORKDIR /workspace\n"
        )
        proc = await asyncio.create_subprocess_exec(
            "docker",
            "build",
            "-t",
            self.image,
            "-",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, err_b = await proc.communicate(dockerfile.encode("utf-8"))
        if proc.returncode != 0:
            raise RuntimeError(
                f"Failed to build calibration image {self.image}: "
                f"{err_b.decode('utf-8', errors='replace')[:400]}"
            )

    async def calibrate(self, contract: ContractSpec) -> CalibrationResult:
        await self.ensure_calibration_image()
        return CalibrationResult(
            backend_name=f"{self.name}({self.pause_mechanism})",
            is_calibration_only_backend=True,
            supports_never_timeout=True,
            get_info_refreshes_idle=False,
            notes=[
                "CALIBRATION-ONLY BACKEND: used solely to verify harness & differential oracles.",
                f"Pause mechanism: {self.pause_mechanism}",
            ],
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
        await self.ensure_calibration_image()
        sb_id = f"calib-{cohort.value[:4]}-{uuid.uuid4().hex[:8]}"
        cname = f"pb-{sb_id}"
        img = template_id or self.image
        envs = dict(env_vars or {})
        meta = dict(metadata or {})
        meta["pause_bench_cohort"] = cohort.value

        args = ["docker", "run", "-d", "--name", cname]
        for k, v in envs.items():
            args.extend(["-e", f"{k}={v}"])
        args.extend([img, "sleep", "infinity"])
        rc, _, err = await _run_host_cmd(args)
        if rc != 0:
            raise RuntimeError(f"docker run failed: {err[:300]}")

        tracker = ContractTracker(contract=contract, get_info_refreshes_idle=False)
        inst = LocalDockerInstance(
            sandbox_id=sb_id,
            container_name=cname,
            image=img,
            cohort=cohort,
            tracker=tracker,
            backend=self,
            autopause_on=autopause_on,
            initial_metadata=meta,
            env_vars=envs,
        )
        self._instances[sb_id] = inst
        return inst

    async def list_sandboxes(self, *, state: str | None = None) -> list[SandboxInfo]:
        infos: list[SandboxInfo] = []
        wanted = {s.strip().lower() for s in state.split(",")} if state else None
        for inst in list(self._instances.values()):
            info = await inst._get_info_impl()
            if wanted is None or info.state.lower() in wanted:
                infos.append(info)
        return infos

    async def close(self) -> None:
        for inst in list(self._instances.values()):
            try:
                await inst.kill()
            except Exception:
                pass
        await self.http_client.aclose()
