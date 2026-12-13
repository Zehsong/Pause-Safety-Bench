"""Command-line interface for running 3-cohort pause-safety experiments, pre-flight checks & template baking."""

from __future__ import annotations

import argparse
import asyncio
import pathlib
from typing import Any

import yaml

from pause_bench.backends.base import SandboxBackend
from pause_bench.backends.cubesandbox import CubeSandboxBackend, CubeSandboxConfig
from pause_bench.backends.local_docker import LocalDockerBackend
from pause_bench.models import (
    CohortRole,
    ContractSpec,
    InjectorSpec,
    PeerHubConfig,
    ThinkDelaySpec,
    WorkloadId,
)
from pause_bench.peer.host_peer_hub import HostPeerHub
from pause_bench.peer.mcp_sdk_server import McpSdkHostServer
from pause_bench.preflight import inspect_sandbox_dependencies
from pause_bench.reporting import write_experiment_artifacts
from pause_bench.runner import ThreeCohortRunner

WORKLOAD_ALIASES: dict[str, WorkloadId] = {
    "w1": WorkloadId.W1_CODING_DEVSERVER,
    "w1_coding_devserver": WorkloadId.W1_CODING_DEVSERVER,
    "w1r": WorkloadId.W1_ROLLBACK,
    "w1_rollback": WorkloadId.W1_ROLLBACK,
    "w2a": WorkloadId.W2A_IDLE_RAM_RETENTION,
    "w2a_idle_ram_retention": WorkloadId.W2A_IDLE_RAM_RETENTION,
    "w2b": WorkloadId.W2B_SILENT_LONG_COMPUTE,
    "w2b_silent_long_compute": WorkloadId.W2B_SILENT_LONG_COMPUTE,
    "w2br": WorkloadId.W2B_RETRY,
    "w2b_retry": WorkloadId.W2B_RETRY,
    "w3": WorkloadId.W3_BROWSER_GUI,
    "w3_browser_gui": WorkloadId.W3_BROWSER_GUI,
    "w4": WorkloadId.W4_EXTERNAL_LONGCONN,
    "w4_external_longconn": WorkloadId.W4_EXTERNAL_LONGCONN,
    "w5": WorkloadId.W5_UNMODIFIED_MCP_SDK,
    "w5_unmodified_mcp_sdk": WorkloadId.W5_UNMODIFIED_MCP_SDK,
    "w6": WorkloadId.W6_PAPERMILL_SKLEARN_REPORT,
    "w6_papermill_sklearn_report": WorkloadId.W6_PAPERMILL_SKLEARN_REPORT,
}


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="pause-bench",
        description="Contract-Gated Pause Injector & 3-Way Differential Evaluation Harness (Phase 4 Pilot)",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    # 1. check-env subcommand (canary connectivity, HostPeerHub dual-layer IP & template dep audit)
    chk_p = sub.add_parser(
        "check-env",
        help="Verify CubeAPI + CubeProxy + envd (:49983) + HostPeerHub / McpSdkHostServer + template deps",
    )
    chk_p.add_argument("--config", type=str, default=None, help="Path to YAML config")
    chk_p.add_argument(
        "--backend", choices=["local_docker", "cubesandbox"], default=None
    )
    chk_p.add_argument(
        "--workloads",
        type=str,
        default=None,
        help="Comma-separated workload IDs (e.g. w6 or w1,w1_rollback,w2a,w4,w3,w5)",
    )

    # 2. bake-template subcommand (one-click reusable CubeSandbox template builder)
    bake_p = sub.add_parser(
        "bake-template",
        help="Boot a temporary sandbox, install workload dependencies (W6 lightweight profile or W1/W2/W4/W5 + optional W3), and snapshot a reusable template",
    )
    bake_p.add_argument("--config", type=str, default=None, help="Path to YAML config")
    bake_p.add_argument(
        "--backend", choices=["local_docker", "cubesandbox"], default=None
    )
    bake_p.add_argument(
        "--base-template",
        type=str,
        default=None,
        help="Base templateID to boot from (default: config default_template_id or 'base')",
    )
    bake_p.add_argument(
        "--name",
        type=str,
        default="pause-bench-p4-w6",
        help="Name for the baked snapshot template",
    )
    bake_p.add_argument(
        "--workloads",
        type=str,
        default=None,
        help="Optional workload subset to bake for (e.g. --workloads w6 for clean W6-only template without Playwright/Chromium)",
    )
    bake_p.add_argument(
        "--with-playwright",
        action="store_true",
        help="Also install Playwright + Chromium (+ system deps & Xvfb) for Workload 3 GUI tests",
    )

    # 3. serve-peer subcommand (optional standalone HostPeerHub daemon)
    peer_p = sub.add_parser(
        "serve-peer",
        help="Run standalone HostPeerHub external HTTP/WebSocket/MCP-SSE/RESP server (idle_timeout >= 3600s)",
    )
    peer_p.add_argument("--bind-host", type=str, default="0.0.0.0")
    peer_p.add_argument("--http-port", type=int, default=18990)
    peer_p.add_argument("--resp-port", type=int, default=18991)
    peer_p.add_argument("--idle-timeout", type=float, default=3600.0)

    # 4. run subcommand
    run_p = sub.add_parser("run", help="Run a 3-cohort differential experiment")
    run_p.add_argument("--config", type=str, default=None, help="Path to YAML config")
    run_p.add_argument(
        "--backend", choices=["local_docker", "cubesandbox"], default=None
    )
    run_p.add_argument(
        "--docker-mechanism",
        choices=["cgroup_freeze", "rootfs_recreate"],
        default=None,
        help="Pause mechanism when using local_docker calibration backend",
    )
    run_p.add_argument(
        "--workloads",
        type=str,
        default=None,
        help="Comma-separated workload IDs (e.g. w6 or w1,w1_rollback,w2a,w2b,w4,w3,w5)",
    )
    run_p.add_argument(
        "--cohorts",
        type=str,
        default=None,
        help="Comma-separated cohorts to run (default: control,in_the_wild,injector; e.g. --cohorts control for Always-On pilot)",
    )
    run_p.add_argument(
        "--trials",
        type=int,
        default=None,
        help="Number of independent repeated trials N (--trials N)",
    )
    run_p.add_argument(
        "--auto-install-deps",
        action="store_true",
        help="Automatically install missing Python/Playwright packages inside each sandbox at Turn 0",
    )
    run_p.add_argument(
        "--output-dir",
        type=str,
        default="runs/latest",
        help="Output directory for JSONL logs and Markdown report",
    )
    run_p.add_argument(
        "--skip-calibration",
        action="store_true",
        help="Skip pre-flight canary calibration & dependency check",
    )
    return p


def _load_backend_and_specs(
    args: argparse.Namespace,
) -> tuple[SandboxBackend, dict[str, Any], ContractSpec, list[WorkloadId]]:
    cfg: dict[str, Any] = {}
    if getattr(args, "config", None):
        cfg = yaml.safe_load(pathlib.Path(args.config).read_text(encoding="utf-8")) or {}

    backend_name = getattr(args, "backend", None) or cfg.get("backend", "local_docker")
    contract = ContractSpec(**(cfg.get("contract") or {}))

    if backend_name == "cubesandbox":
        cs_cfg = CubeSandboxConfig.from_env(cfg.get("cubesandbox"))
        backend: SandboxBackend = CubeSandboxBackend(config=cs_cfg)
    else:
        mech = (
            getattr(args, "docker_mechanism", None)
            or (cfg.get("local_docker") or {}).get("pause_mechanism")
            or "cgroup_freeze"
        )
        img = (cfg.get("local_docker") or {}).get("image", "pause-bench-calib:latest")
        backend = LocalDockerBackend(image=img, pause_mechanism=mech)

    raw_wl = (
        args.workloads.split(",")
        if getattr(args, "workloads", None)
        else cfg.get("workloads", ["w1", "w2a", "w2b"])
    )
    workloads = [WORKLOAD_ALIASES[w.strip().lower()] for w in raw_wl if w.strip()]
    if cfg.get("enable_checkpoint_rollback") and WorkloadId.W1_ROLLBACK not in workloads:
        workloads.append(WorkloadId.W1_ROLLBACK)
    return backend, cfg, contract, workloads


async def _check_env_from_args(args: argparse.Namespace) -> int:
    backend, cfg, contract, workloads = _load_backend_and_specs(args)
    peer_cfg = PeerHubConfig(**(cfg.get("peer_hub") or {}))
    hub: HostPeerHub | None = None
    mcp_srv: McpSdkHostServer | None = None
    if peer_cfg.enabled:
        hub = HostPeerHub(
            bind_host=peer_cfg.bind_host,
            http_port=peer_cfg.http_port,
            resp_port=peer_cfg.resp_port,
            announce_host=peer_cfg.announce_host,
            idle_timeout_seconds=peer_cfg.idle_timeout_seconds,
        )
        await hub.start()
        backend.peer_hub = hub
    if WorkloadId.W5_UNMODIFIED_MCP_SDK in workloads:
        mcp_srv = McpSdkHostServer(
            bind_host=peer_cfg.bind_host,
            announce_host=peer_cfg.announce_host,
            idle_timeout_seconds=peer_cfg.idle_timeout_seconds,
        )
        await mcp_srv.start()
        setattr(backend, "mcp_sdk_server", mcp_srv)

    try:
        print(f"[1/3] Running control-plane calibration on backend='{backend.name}'...")
        cal = await backend.calibrate(contract)
        for note in cal.notes:
            print(f"      - {note}")

        print("[2/3] Booting canary sandbox to test CubeProxy + envd (:49983) + template packages...")
        sb = await backend.create_sandbox(
            cohort=CohortRole.CONTROL,
            contract=contract,
            metadata={"pause_bench_canary": "check_env"},
        )
        try:
            rep = await inspect_sandbox_dependencies(sb, workloads)
            content_probe = "envd-file-roundtrip-ok"
            await sb.write_file("/tmp/pb_check.txt", content_probe)
            read_back = await sb.read_file("/tmp/pb_check.txt")
            assert read_back == content_probe, f"File roundtrip mismatch: {read_back!r}"
            print(
                f"      - envd (:49983) Process/Start & /files roundtrip: OK "
                f"(Python {rep.python_version}, mcp={rep.mcp_version}, sklearn={rep.sklearn_version})"
            )
            if rep.package_versions:
                print(f"      - Pinned package versions: {rep.package_versions}")
            if rep.python3_kernelspec_ready is not None:
                print(f"      - Python3 Jupyter kernelspec ready: {rep.python3_kernelspec_ready}")
            if rep.rootfs_df_summary:
                print(f"      - Rootfs usage (`df -h /`): {rep.rootfs_df_summary}")
            print(f"      - Binaries: {rep.binaries}")
            print(f"      - Python modules: {rep.python_modules}")
            if rep.playwright_chromium_ready is not None:
                print(
                    f"      - Playwright Chromium executable ready: {rep.playwright_chromium_ready}"
                )

            if hub is not None:
                print(
                    f"[3/3] Verifying HostPeerHub (http_port={hub.http_port}, resp_port={hub.resp_port}) & dual-layer IP..."
                )
                ep = await hub.resolve_for_sandbox(sb)
                net_id = await sb.get_network_identity()
                print(
                    f"      - HostPeerHub reachable at host='{ep.host}' (idle_timeout={int(hub.idle_timeout_seconds)}s)"
                )
                print(
                    f"      - Dual-Layer IP: guest_internal_ip={net_id.guest_internal_ip!r}, "
                    f"host_routing_ip={net_id.host_routing_ip!r}"
                )
            if mcp_srv is not None:
                mcp_host, mcp_peer_ip = await mcp_srv.resolve_host_for_sandbox(sb)
                print(
                    f"      - McpSdkHostServer reachable at http://{mcp_host}:{mcp_srv.port}/mcp (peer_ip={mcp_peer_ip!r})"
                )

            if rep.ok:
                print(
                    "\nREADY: Template & HostPeerHub satisfy all requirements for",
                    [w.value for w in workloads],
                )
                return 0
            print("\nMISSING TEMPLATE DEPENDENCIES:")
            if rep.missing_binaries:
                print("  Missing binaries:", ", ".join(rep.missing_binaries))
            if rep.missing_python_modules:
                print(
                    "  Missing Python packages:",
                    ", ".join(rep.missing_python_modules),
                )
            if rep.python3_kernelspec_ready is False:
                print(
                    "  Missing 'python3' Jupyter kernelspec (`python3 -m ipykernel install --sys-prefix --name python3`)."
                )
            if rep.playwright_chromium_ready is False:
                print(
                    "  Missing Playwright Chromium binary (`python3 -m playwright install --with-deps chromium`)."
                )
            print(
                "  -> Tip: run `pause-bench bake-template --config <cfg> --name pause-bench-p4-w6` once!"
            )
            return 2
        finally:
            await sb.kill()
    finally:
        if mcp_srv is not None:
            await mcp_srv.stop()
        if hub is not None:
            await hub.stop()
        await backend.close()


async def _bake_template_from_args(args: argparse.Namespace) -> int:
    args_copy = argparse.Namespace(**vars(args))
    if not getattr(args, "workloads", None):
        cfg_preview: dict[str, Any] = {}
        if getattr(args, "config", None):
            cfg_preview = (
                yaml.safe_load(pathlib.Path(args.config).read_text(encoding="utf-8"))
                or {}
            )
        cfg_wls = [str(w).strip().lower() for w in (cfg_preview.get("workloads") or [])]
        if (
            cfg_wls
            and not args.with_playwright
            and set(cfg_wls).issubset({"w6", "w6_papermill_sklearn_report"})
        ):
            args_copy.workloads = "w6"
        else:
            args_copy.workloads = (
                "w1,w1_rollback,w2a,w4,w3,w5"
                if args.with_playwright
                else "w1,w1_rollback,w2a,w4,w5"
            )

    backend, _, contract, target_workloads = _load_backend_and_specs(args_copy)
    is_w6_only = set(target_workloads) == {WorkloadId.W6_PAPERMILL_SKLEARN_REPORT}
    needs_w6 = WorkloadId.W6_PAPERMILL_SKLEARN_REPORT in target_workloads
    needs_w3 = args.with_playwright or (WorkloadId.W3_BROWSER_GUI in target_workloads)

    try:
        print(
            f"[1/4] Booting builder sandbox on backend='{backend.name}' "
            f"(base_template={args.base_template or 'config default'}, workloads={[w.value for w in target_workloads]})..."
        )
        sb = await backend.create_sandbox(
            cohort=CohortRole.CONTROL,
            contract=contract,
            template_id=args.base_template,
            metadata={"pause_bench_builder": args.name},
            autopause_on=False,
            never_timeout_preferred=True,
        )
        try:
            if is_w6_only:
                print(
                    "[2/4] Installing lightweight W6 scientific report dependencies "
                    "(scikit-learn==1.9.1, numpy, scipy, matplotlib, papermill, nbformat, ipykernel — NO Playwright/Chromium)..."
                )
                pip_pkgs = (
                    "'scikit-learn==1.9.1' numpy scipy matplotlib papermill nbformat ipykernel"
                )
            else:
                print(
                    "[2/4] Installing system & Python dependencies "
                    "(git, fastapi, uvicorn, pytest, pandas, numpy, httpx, mcp==1.26.0"
                    + (", scikit-learn==1.9.1, papermill" if needs_w6 else "")
                    + ")..."
                )
                sys_res = await sb.exec_command(
                    "if ! command -v git >/dev/null 2>&1; then "
                    "apt-get update -qq && apt-get install -y -qq git ca-certificates procps; "
                    "fi",
                    timeout=300.0,
                )
                if sys_res.exit_code != 0:
                    print(f"      (Warning on git install: {sys_res.stderr[:160]})")

                pip_pkgs = "fastapi uvicorn pytest pandas numpy httpx 'mcp==1.26.0'"
                if needs_w6:
                    pip_pkgs += " 'scikit-learn==1.9.1' scipy matplotlib papermill nbformat ipykernel"
                if needs_w3:
                    pip_pkgs += " playwright"

            pip_res = await sb.exec_command(
                f"python3 -m pip install --no-cache-dir --disable-pip-version-check {pip_pkgs}",
                timeout=480.0,
            )
            if pip_res.exit_code != 0:
                raise RuntimeError(f"pip install failed: {pip_res.stderr[:300]}")

            if needs_w6:
                ks_res = await sb.exec_command(
                    "python3 -m ipykernel install --sys-prefix --name python3 --display-name 'Python 3'",
                    timeout=30.0,
                )
                if ks_res.exit_code != 0:
                    raise RuntimeError(
                        f"ipykernel install failed: {(ks_res.stderr or ks_res.stdout)[:240]}"
                    )

            if needs_w3 and not is_w6_only:
                print("[2B/4] Installing Playwright Chromium browser & system shared libraries (for W3 GUI)...")
                pw_res = await sb.exec_command(
                    "python3 -m playwright install --with-deps chromium && "
                    "(apt-get install -y -qq libatomic1 xvfb || true)",
                    timeout=600.0,
                )
                if pw_res.exit_code != 0:
                    raise RuntimeError(
                        f"playwright install chromium failed: {(pw_res.stderr or pw_res.stdout)[:300]}"
                    )

            await sb.exec_command(
                "apt-get clean >/dev/null 2>&1 || true; "
                "rm -rf /var/lib/apt/lists/* /root/.cache/pip /tmp/* /var/tmp/* || true",
                timeout=60.0,
            )

            print("[3/4] Verifying installed dependencies & rootfs disk quota (`df -h /`)...")
            rep = await inspect_sandbox_dependencies(sb, target_workloads)
            if rep.rootfs_df_summary:
                print(f"      - Rootfs usage (`df -h /`): {rep.rootfs_df_summary}")
            if rep.package_versions:
                print(f"      - Pinned package versions : {rep.package_versions}")
            if not rep.ok:
                raise RuntimeError(
                    f"Dependency verification failed after install: missing_bins={rep.missing_binaries}, "
                    f"missing_mods={rep.missing_python_modules}, kernelspec={rep.python3_kernelspec_ready}, "
                    f"pw_chromium={rep.playwright_chromium_ready}"
                )

            print(f"[4/4] Creating reusable snapshot template '{args.name}'...")
            snap_id = await sb.create_snapshot(name=args.name)
            print("\n============================================================")
            print("BAKED TEMPLATE READY!")
            print(f"  Snapshot / Template ID : {snap_id}")
            print(f"  Verified Workloads     : {[w.value for w in target_workloads]}")
            print(f"  Package Versions       : {rep.package_versions}")
            if rep.rootfs_df_summary:
                print(f"  Rootfs Usage (df -h /) : {rep.rootfs_df_summary}")
            print("  Usage: set `default_template_id: " + f'"{snap_id}"' + "` under `cubesandbox:` in your YAML,")
            print(f"         or `export CUBE_TEMPLATE_ID={snap_id}` before running `pause-bench run`.")
            print("============================================================")
            return 0
        finally:
            await sb.kill()
    finally:
        await backend.close()


async def _serve_peer_from_args(args: argparse.Namespace) -> int:
    hub = HostPeerHub(
        bind_host=args.bind_host,
        http_port=args.http_port,
        resp_port=args.resp_port,
        idle_timeout_seconds=args.idle_timeout,
    )
    await hub.start()
    print(
        f"HostPeerHub ({hub.hub_id}) listening on {args.bind_host} "
        f"[HTTP/WS/MCP-SSE :{hub.http_port}, RESP-DB :{hub.resp_port}, "
        f"idle_timeout={int(hub.idle_timeout_seconds)}s]. Press Ctrl+C to stop."
    )
    try:
        while True:
            await asyncio.sleep(3600.0)
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await hub.stop()
    return 0


async def _run_from_args(args: argparse.Namespace) -> int:
    backend, cfg, contract, workloads = _load_backend_and_specs(args)
    injector = InjectorSpec(**(cfg.get("injector") or {}))
    think_delay = (
        ThinkDelaySpec(**cfg["think_delay"])
        if "think_delay" in cfg
        else ThinkDelaySpec(
            fixed_seconds=round(contract.idle_window_t_seconds * 1.35, 2)
        )
    )
    peer_cfg = PeerHubConfig(**(cfg.get("peer_hub") or {}))
    trials = args.trials if args.trials is not None else int(cfg.get("trials", 1))
    tls_url = cfg.get("tls_check_url", "https://pypi.org/simple/")
    auto_install = bool(args.auto_install_deps or cfg.get("auto_install_deps", False))

    if getattr(args, "cohorts", None):
        raw_cohorts = [c.strip().lower() for c in args.cohorts.split(",") if c.strip()]
    else:
        raw_cohorts = cfg.get(
            "cohorts",
            [
                CohortRole.CONTROL.value,
                CohortRole.IN_THE_WILD.value,
                CohortRole.INJECTOR.value,
            ],
        )
    cohorts = [CohortRole(c) for c in raw_cohorts]

    runner = ThreeCohortRunner(
        backend=backend,
        contract=contract,
        injector_spec=injector,
        think_delay_spec=think_delay,
        cohorts=cohorts,
        tls_check_url=tls_url,
        auto_install_deps=auto_install,
        peer_hub_config=peer_cfg,
        extra_config=cfg,
    )
    try:
        summary = await runner.run_experiment(
            workloads=workloads,
            trials=trials,
            run_calibration=not args.skip_calibration,
        )
        paths = write_experiment_artifacts(summary, args.output_dir)
        print(f"Experiment {summary.experiment_id} complete.")
        print(f"Report written to: {paths['report_md']}")
        return 0
    finally:
        await backend.close()


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    if args.cmd == "check-env":
        raise SystemExit(asyncio.run(_check_env_from_args(args)))
    if args.cmd == "bake-template":
        raise SystemExit(asyncio.run(_bake_template_from_args(args)))
    if args.cmd == "serve-peer":
        raise SystemExit(asyncio.run(_serve_peer_from_args(args)))
    if args.cmd == "run":
        raise SystemExit(asyncio.run(_run_from_args(args)))


if __name__ == "__main__":
    main()
