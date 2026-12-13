"""Unit tests verifying CubeSandbox v0.8.0 wire parity & template dependency preflight."""

from __future__ import annotations

import base64
import json
from typing import Any

import httpx
import pytest

from pause_bench.backends.cubesandbox import (
    ENVD_PORT,
    CubeSandboxBackend,
    CubeSandboxConfig,
    encode_connect_envelope,
    iter_connect_envelopes,
)
from pause_bench.models import CohortRole, ContractSpec, WorkloadId
from pause_bench.preflight import TemplateDependencyError, ensure_sandbox_dependencies


def test_dual_mode_dataplane_routing_and_v080_auth_headers():
    # 1. Public Cloud / Standard HTTPS domain mode (CUBE_PROXY_NODE_IP unset)
    cloud_cfg = CubeSandboxConfig(
        api_url="https://api.cubesandbox.example",
        api_key="ck-123",
        sandbox_domain="cubesandbox.example",
        dataplane_scheme="https",
        proxy_node_ip=None,
        traffic_access_token="traf-tok-99",
        envd_access_token="envd-tok-77",
        envd_username="root",
    )
    url_envd, hdr_envd = cloud_cfg.build_dataplane_target(
        "sbx-abc", ENVD_PORT, "/process.Process/Start"
    )
    assert url_envd == "https://49983-sbx-abc.cubesandbox.example/process.Process/Start"
    assert "Host" not in hdr_envd
    assert hdr_envd["X-API-Key"] == "ck-123"
    assert hdr_envd["e2b-traffic-access-token"] == "traf-tok-99"
    assert hdr_envd["cube-traffic-access-token"] == "traf-tok-99"
    assert hdr_envd["X-Access-Token"] == "envd-tok-77"
    # Verify exact Basic Auth header required by envd (`root:` -> `Basic cm9vdDo=`)
    assert hdr_envd["Authorization"] == "Basic cm9vdDo="

    url_app, hdr_app = cloud_cfg.build_dataplane_target(
        "sbx-abc", 8000, "/health", include_envd_user_auth=False
    )
    assert url_app == "https://8000-sbx-abc.cubesandbox.example/health"
    assert "X-Access-Token" not in hdr_app
    assert "Authorization" not in hdr_app
    assert hdr_app["cube-traffic-access-token"] == "traf-tok-99"

    # 2. Self-Hosted Frankfurt Loopback CubeProxy mode (127.0.0.1:3000 & 127.0.0.1:80)
    selfhost_cfg = CubeSandboxConfig(
        api_url="http://127.0.0.1:3000",
        api_key="",
        sandbox_domain="cube.app",
        proxy_node_ip="127.0.0.1",
        proxy_port_http=80,
        envd_username="root",
    )
    sh_url, sh_hdr = selfhost_cfg.build_dataplane_target(
        "sbx-xyz", ENVD_PORT, "/process.Process/Start"
    )
    assert sh_url == "http://127.0.0.1/process.Process/Start"
    assert sh_hdr["Host"] == "49983-sbx-xyz.cube.app"
    assert sh_hdr["Authorization"] == "Basic cm9vdDo="


@pytest.mark.asyncio
async def test_v080_connect_rpc_base64_files_fallback_and_pagination():
    cp_calls: list[tuple[str, str, dict[str, str], Any]] = []
    dp_calls: list[tuple[str, str, dict[str, str], bytes]] = []
    sandbox_state = {"state": "running"}
    octet_rejected_once = {"done": False}

    async def cp_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode()) if request.content else None
        cp_calls.append(
            (request.method, str(request.url.raw_path, "ascii"), dict(request.headers), body)
        )
        if request.method == "POST" and request.url.path == "/sandboxes":
            if body.get("timeout") == -1:
                return httpx.Response(400, json={"error": "negative timeout unsupported"})
            return httpx.Response(
                201,
                json={
                    "sandboxID": "sb-001",
                    "state": "running",
                    "trafficAccessToken": "tok-traffic",
                    "envdAccessToken": "tok-envd",
                    "metadata": body.get("metadata", {}),
                    "lifecycle": body.get("lifecycle", {}),
                },
            )
        if request.method == "GET" and request.url.path == "/sandboxes/sb-001":
            return httpx.Response(
                200,
                json={"sandboxID": "sb-001", "state": sandbox_state["state"]},
            )
        if request.method == "GET" and request.url.path == "/v2/sandboxes":
            if not request.url.params.get("nextToken"):
                return httpx.Response(
                    200,
                    headers={"x-next-token": "page-2"},
                    json=[{"sandboxID": "sb-running", "state": "running"}],
                )
            return httpx.Response(
                200,
                json=[{"sandboxID": "sb-001", "state": "paused"}],
            )
        if request.method == "POST" and request.url.path == "/sandboxes/sb-001/pause":
            sandbox_state["state"] = "paused"
            return httpx.Response(204)
        if request.method == "POST" and request.url.path == "/sandboxes/sb-001/connect":
            sandbox_state["state"] = "running"
            return httpx.Response(
                200,
                json={"sandboxID": "sb-001", "envdAccessToken": "tok-envd-refreshed"},
            )
        if request.method == "DELETE" and request.url.path == "/sandboxes/sb-001":
            return httpx.Response(204)
        return httpx.Response(404)

    async def dp_handler(request: httpx.Request) -> httpx.Response:
        raw_req = await request.aread()
        dp_calls.append((request.method, str(request.url), dict(request.headers), raw_req))
        if request.url.path == "/process.Process/Start":
            # Verify request envelope carries exact v0.8.0 fields (`stdin: False`, `args: ["-l", "-c", ...]`)
            frames = iter_connect_envelopes(bytearray(raw_req))
            assert len(frames) == 1
            req_msg = frames[0][1]
            assert req_msg["stdin"] is False
            assert req_msg["process"]["cmd"] == "/bin/bash"
            assert req_msg["process"]["args"][:2] == ["-l", "-c"]

            # Real envd encodes protobuf `bytes` stdout as standard base64!
            b64_out = base64.b64encode(b"hello-envd\n").decode("ascii")
            frame1 = encode_connect_envelope(
                {"event": {"data": {"stdout": b64_out}}}, flags=0
            )
            # Test proto3 omitted exitCode=0 (`exited: True` without `exitCode` field!)
            frame2 = encode_connect_envelope(
                {"event": {"end": {"exited": True, "status": "exit status 0"}}}, flags=0
            )
            trailer = encode_connect_envelope({}, flags=0x02)
            return httpx.Response(200, content=frame1 + frame2 + trailer)

        if request.url.path == "/files" and request.method == "POST":
            if (
                request.headers.get("content-type") == "application/octet-stream"
                and not octet_rejected_once["done"]
            ):
                octet_rejected_once["done"] = True
                return httpx.Response(415, text="unsupported media type")
            return httpx.Response(200, json={"ok": True})

        return httpx.Response(200, text="file-content-ok")

    cfg = CubeSandboxConfig(
        api_url="http://127.0.0.1:3000",
        api_key="secret-key",
        sandbox_domain="cube.app",
        default_template_id="tpl-python",
        proxy_node_ip="127.0.0.1",
        proxy_port_http=80,
    )
    backend = CubeSandboxBackend(
        config=cfg,
        cp_transport=httpx.MockTransport(cp_handler),
        dp_transport=httpx.MockTransport(dp_handler),
    )
    contract = ContractSpec(idle_window_t_seconds=30.0)

    try:
        sb_wild = await backend.create_sandbox(
            CohortRole.IN_THE_WILD, contract, autopause_on=True
        )
        res = await sb_wild.exec_command("echo hello-envd", timeout=15.0)
        assert res.exit_code == 0
        assert res.stdout.strip() == "hello-envd"
        last_hdrs = dp_calls[-1][2]
        assert last_hdrs["host"] == "49983-sb-001.cube.app"
        assert last_hdrs["authorization"] == "Basic cm9vdDo="
        assert last_hdrs["connect-content-encoding"] == "identity"
        assert last_hdrs["connect-timeout-ms"] == "15000"

        # Verify write_file tries octet-stream first and cleanly falls back to multipart
        await sb_wild.write_file("/workspace/a.txt", "abc")
        assert octet_rejected_once["done"] is True

        # Verify pause polls until state == paused, and /v2/sandboxes follows x-next-token pagination
        await sb_wild.pause()
        paused = await backend.list_sandboxes(state="paused")
        assert len(paused) == 1 and paused[0].sandbox_id == "sb-001"

        await sb_wild.resume()
        ok, _, _ = await sb_wild.kill()
        assert ok
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_template_dependency_preflight_gives_clear_actionable_error():
    async def dp_handler(request: httpx.Request) -> httpx.Response:
        # Simulate slim template missing fastapi, uvicorn, and pandas
        probe_json = json.dumps(
            {
                "py": "3.12.4",
                "bins": {"python3": True, "git": False, "setsid": True, "tail": True},
                "mods": {
                    "fastapi": False,
                    "uvicorn": False,
                    "pytest": True,
                    "sqlite3": True,
                    "pandas": False,
                    "numpy": True,
                    "ipykernel": False,
                    "httpx": False,
                },
            }
        ).encode("utf-8")
        b64 = base64.b64encode(probe_json + b"\n").decode("ascii")
        f1 = encode_connect_envelope({"event": {"data": {"stdout": b64}}}, flags=0)
        f2 = encode_connect_envelope({"event": {"end": {"exitCode": 0}}}, flags=0)
        f3 = encode_connect_envelope({}, flags=0x02)
        return httpx.Response(200, content=f1 + f2 + f3)

    async def cp_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/sandboxes":
            return httpx.Response(201, json={"sandboxID": "sb-slim", "state": "running"})
        return httpx.Response(204)

    backend = CubeSandboxBackend(
        config=CubeSandboxConfig(proxy_node_ip="127.0.0.1"),
        cp_transport=httpx.MockTransport(cp_handler),
        dp_transport=httpx.MockTransport(dp_handler),
    )
    sb = await backend.create_sandbox(
        CohortRole.CONTROL, ContractSpec(idle_window_t_seconds=30.0)
    )
    try:
        with pytest.raises(TemplateDependencyError) as exc_info:
            await ensure_sandbox_dependencies(
                sb,
                [WorkloadId.W1_CODING_DEVSERVER, WorkloadId.W2A_IDLE_RAM_RETENTION],
                auto_install=False,
                template_label="tpl-slim",
            )
        msg = str(exc_info.value)
        assert "Missing system binaries: git" in msg
        assert "fastapi" in msg and "pandas" in msg
        assert "--auto-install-deps" in msg
    finally:
        await sb.kill()
        await backend.close()
