"""Template dependency pre-flight checker & optional in-sandbox auto-installer (Phase 2)."""

from __future__ import annotations

import json
import shlex
from dataclasses import dataclass, field
from typing import Sequence

from pause_bench.backends.base import SandboxBackend, SandboxInstance
from pause_bench.models import CohortRole, ContractSpec, WorkloadId


class TemplateDependencyError(RuntimeError):
    """Raised when the target sandbox template lacks required binaries or Python packages."""


PINNED_MCP_SDK_VERSION = "1.26.0"
PINNED_SKLEARN_VERSION = "1.9.1"

WORKLOAD_REQUIRED_PY_MODULES: dict[WorkloadId, tuple[str, ...]] = {
    WorkloadId.W1_CODING_DEVSERVER: ("fastapi", "uvicorn", "pytest", "sqlite3"),
    WorkloadId.W1_ROLLBACK: ("fastapi", "uvicorn", "pytest", "sqlite3"),
    WorkloadId.W2A_IDLE_RAM_RETENTION: ("pandas", "numpy"),
    WorkloadId.W2B_SILENT_LONG_COMPUTE: ("pandas", "numpy"),
    WorkloadId.W2B_RETRY: ("pandas", "numpy"),
    WorkloadId.W3_BROWSER_GUI: ("playwright",),
    WorkloadId.W4_EXTERNAL_LONGCONN: (),
    WorkloadId.W5_UNMODIFIED_MCP_SDK: ("mcp", "httpx_sse", "sse_starlette"),
    WorkloadId.W6_PAPERMILL_SKLEARN_REPORT: (
        "sklearn",
        "numpy",
        "scipy",
        "matplotlib",
        "papermill",
        "nbformat",
        "ipykernel",
    ),
}

PINNED_PIP_INSTALL_SPECS: dict[str, str] = {
    "mcp": f"mcp=={PINNED_MCP_SDK_VERSION}",
    "httpx_sse": "httpx-sse>=0.4",
    "sse_starlette": "sse-starlette>=1.6.1",
    "sklearn": f"scikit-learn=={PINNED_SKLEARN_VERSION}",
}

WORKLOAD_REQUIRED_BINARIES: dict[WorkloadId, tuple[str, ...]] = {
    WorkloadId.W1_CODING_DEVSERVER: ("python3", "git"),
    WorkloadId.W1_ROLLBACK: ("python3", "git"),
    WorkloadId.W2A_IDLE_RAM_RETENTION: ("python3",),
    WorkloadId.W2B_SILENT_LONG_COMPUTE: ("python3",),
    WorkloadId.W2B_RETRY: ("python3",),
    WorkloadId.W3_BROWSER_GUI: ("python3",),
    WorkloadId.W4_EXTERNAL_LONGCONN: ("python3",),
    WorkloadId.W5_UNMODIFIED_MCP_SDK: ("python3",),
    WorkloadId.W6_PAPERMILL_SKLEARN_REPORT: ("python3", "papermill"),
}

OPTIONAL_INFO_MODULES: tuple[str, ...] = ("ipykernel", "httpx")


@dataclass
class TemplateEnvReport:
    python_version: str = ""
    mcp_version: str | None = None
    sklearn_version: str | None = None
    package_versions: dict[str, str] = field(default_factory=dict)
    python3_kernelspec_ready: bool | None = None
    rootfs_df_summary: str | None = None
    binaries: dict[str, bool] = field(default_factory=dict)
    python_modules: dict[str, bool] = field(default_factory=dict)
    playwright_chromium_ready: bool | None = None
    missing_binaries: list[str] = field(default_factory=list)
    missing_python_modules: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        if self.missing_binaries or self.missing_python_modules:
            return False
        if self.playwright_chromium_ready is False:
            return False
        if self.python3_kernelspec_ready is False:
            return False
        return True


async def inspect_sandbox_dependencies(
    sandbox: SandboxInstance,
    workloads: Sequence[WorkloadId],
) -> TemplateEnvReport:
    """Inspect binaries, Python modules, pinned mcp==1.26.0 / scikit-learn==1.9.1, kernelspec, and Chromium in one call."""
    req_bins: set[str] = {"python3"}
    req_mods: set[str] = set()
    needs_w3_browser = WorkloadId.W3_BROWSER_GUI in workloads
    needs_w5_mcp = WorkloadId.W5_UNMODIFIED_MCP_SDK in workloads
    needs_w6_papermill = WorkloadId.W6_PAPERMILL_SKLEARN_REPORT in workloads
    for w in workloads:
        req_bins.update(WORKLOAD_REQUIRED_BINARIES.get(w, ()))
        req_mods.update(WORKLOAD_REQUIRED_PY_MODULES.get(w, ()))

    all_mods = sorted(req_mods | set(OPTIONAL_INFO_MODULES))
    all_bins = sorted(req_bins | {"setsid", "tail"})
    version_dists = (
        "mcp",
        "scikit-learn",
        "numpy",
        "scipy",
        "matplotlib",
        "papermill",
        "nbformat",
        "ipykernel",
    )

    py_probe = (
        "import importlib.metadata, importlib.util, json, os, shutil, subprocess, sys\n"
        f"bins = {{b: (shutil.which(b) is not None) for b in {all_bins!r}}}\n"
        f"mods = {{m: (importlib.util.find_spec(m) is not None) for m in {all_mods!r}}}\n"
        "pkg_vers = {}\n"
        f"for dist_name in {version_dists!r}:\n"
        "    try:\n"
        "        pkg_vers[dist_name] = importlib.metadata.version(dist_name)\n"
        "    except Exception:\n"
        "        pass\n"
        "mcp_ver = pkg_vers.get('mcp')\n"
        "sk_ver = pkg_vers.get('scikit-learn')\n"
        "ks_ok = None\n"
        f"if {needs_w6_papermill!r}:\n"
        "    ks_ok = False\n"
        "    try:\n"
        "        from jupyter_client.kernelspec import KernelSpecManager\n"
        "        ks_ok = 'python3' in KernelSpecManager().get_all_specs()\n"
        "    except Exception:\n"
        "        ks_ok = False\n"
        "df_line = None\n"
        "try:\n"
        "    df_out = subprocess.check_output(['df', '-h', '/'], text=True, timeout=3.0).strip().splitlines()\n"
        "    df_line = df_out[-1] if df_out else None\n"
        "except Exception:\n"
        "    df_line = None\n"
        "pw_chr = None\n"
        f"if {needs_w3_browser!r}:\n"
        "    pw_chr = False\n"
        "    if mods.get('playwright'):\n"
        "        try:\n"
        "            from playwright.sync_api import sync_playwright\n"
        "            with sync_playwright() as p:\n"
        "                pw_chr = os.path.exists(p.chromium.executable_path)\n"
        "        except Exception:\n"
        "            pw_chr = False\n"
        "print(json.dumps({"
        "'py': sys.version.split()[0], "
        "'mcp_ver': mcp_ver, "
        "'sk_ver': sk_ver, "
        "'pkg_vers': pkg_vers, "
        "'ks_ok': ks_ok, "
        "'df_root': df_line, "
        "'bins': bins, "
        "'mods': mods, "
        "'pw_chr': pw_chr"
        "}))\n"
    )
    res = await sandbox.exec_command(f"python3 -c {shlex.quote(py_probe)}", timeout=30.0)
    if res.exit_code != 0 or not res.stdout.strip():
        raise TemplateDependencyError(
            "Failed to execute python3 dependency probe inside sandbox via envd (:49983). "
            f"exit_code={res.exit_code}, stderr={res.stderr.strip()[:300]}"
        )

    data = json.loads(res.stdout.strip().splitlines()[-1])
    bins_map: dict[str, bool] = {k: bool(v) for k, v in data["bins"].items()}
    mods_map: dict[str, bool] = {k: bool(v) for k, v in data["mods"].items()}
    mcp_ver: str | None = data.get("mcp_ver")
    sk_ver: str | None = data.get("sk_ver")
    pkg_vers: dict[str, str] = {
        str(k): str(v) for k, v in (data.get("pkg_vers") or {}).items()
    }
    if needs_w5_mcp and mcp_ver != PINNED_MCP_SDK_VERSION:
        # Enforce exact pinned mcp==1.26.0 (preventing accidental mcp 2.x 2026-07-28 drift)
        mods_map["mcp"] = False
    if needs_w6_papermill and sk_ver != PINNED_SKLEARN_VERSION:
        # Enforce exact pinned scikit-learn==1.9.1
        mods_map["sklearn"] = False

    pw_chr: bool | None = (
        bool(data["pw_chr"])
        if (needs_w3_browser and data.get("pw_chr") is not None)
        else (False if needs_w3_browser and not mods_map.get("playwright") else None)
    )
    ks_ok: bool | None = (
        bool(data["ks_ok"])
        if (needs_w6_papermill and data.get("ks_ok") is not None)
        else None
    )

    missing_bins = [b for b in sorted(req_bins) if not bins_map.get(b, False)]
    missing_mods = [m for m in sorted(req_mods) if not mods_map.get(m, False)]

    return TemplateEnvReport(
        python_version=str(data.get("py", "")),
        mcp_version=mcp_ver,
        sklearn_version=sk_ver,
        package_versions=pkg_vers,
        python3_kernelspec_ready=ks_ok,
        rootfs_df_summary=data.get("df_root"),
        binaries=bins_map,
        python_modules=mods_map,
        playwright_chromium_ready=pw_chr,
        missing_binaries=missing_bins,
        missing_python_modules=missing_mods,
    )


async def ensure_sandbox_dependencies(
    sandbox: SandboxInstance,
    workloads: Sequence[WorkloadId],
    *,
    auto_install: bool = False,
    template_label: str = "target template",
) -> TemplateEnvReport:
    """Verify required workload packages exist (or auto-install them when auto_install=True)."""
    report = await inspect_sandbox_dependencies(sandbox, workloads)
    if report.ok:
        return report

    needs_w3 = WorkloadId.W3_BROWSER_GUI in workloads
    needs_w6 = WorkloadId.W6_PAPERMILL_SKLEARN_REPORT in workloads
    non_pip_missing_bins = [
        b for b in report.missing_binaries if b != "papermill"
    ]
    if auto_install and not non_pip_missing_bins:
        pip_pkgs = [
            PINNED_PIP_INSTALL_SPECS.get(m, m)
            for m in report.missing_python_modules
            if m != "sqlite3"
        ]
        if pip_pkgs:
            pkg_str = " ".join(shlex.quote(p) for p in pip_pkgs)
            await sandbox.exec_command(
                f"python3 -m pip install --no-cache-dir --quiet --disable-pip-version-check {pkg_str}",
                timeout=300.0,
            )
        if needs_w6:
            await sandbox.exec_command(
                "python3 -m ipykernel install --sys-prefix --name python3 --display-name 'Python 3' "
                "|| python3 -m ipykernel install --user --name python3 --display-name 'Python 3'",
                timeout=30.0,
            )
        if needs_w3:
            await sandbox.exec_command(
                "python3 -m playwright install --with-deps chromium || python3 -m playwright install chromium",
                timeout=420.0,
            )
        report = await inspect_sandbox_dependencies(sandbox, workloads)
        if report.ok:
            return report

    wl_names = ", ".join(w.value for w in workloads)
    pip_fix = " ".join(
        PINNED_PIP_INSTALL_SPECS.get(m, m)
        for m in report.missing_python_modules
        if m != "sqlite3"
    )
    lines = [
        f"Sandbox template ({template_label}) is missing dependencies required for [{wl_names}]:"
    ]
    if report.missing_binaries:
        lines.append(f"  - Missing system binaries: {', '.join(report.missing_binaries)}")
    if report.missing_python_modules:
        lines.append(f"  - Missing Python packages: {', '.join(report.missing_python_modules)}")
    if report.python3_kernelspec_ready is False:
        lines.append(
            "  - Missing 'python3' Jupyter kernelspec (`python3 -m ipykernel install --sys-prefix --name python3`)."
        )
    if report.playwright_chromium_ready is False:
        lines.append(
            "  - Missing Playwright Chromium browser binary (`python3 -m playwright install --with-deps chromium`)."
        )
    lines.append("How to fix:")
    lines.append(
        "  1) Bake a reusable template once via `pause-bench bake-template --config <cfg> --name pause-bench-p4-w6`, OR"
    )
    if pip_fix or report.playwright_chromium_ready is False or report.python3_kernelspec_ready is False:
        lines.append(
            f"  2) Pass `--auto-install-deps` to `pause-bench run` (installs `{pip_fix or 'kernelspec/chromium'}` at Turn 0)."
        )
    raise TemplateDependencyError("\n".join(lines))


async def run_preflight_template_check(
    backend: SandboxBackend,
    contract: ContractSpec,
    workloads: Sequence[WorkloadId],
    *,
    auto_install: bool = False,
) -> TemplateEnvReport:
    """Boot a short-lived canary sandbox to verify CubeAPI + CubeProxy + envd :49983 + deps."""
    sb = await backend.create_sandbox(
        cohort=CohortRole.CONTROL,
        contract=contract,
        metadata={"pause_bench_canary": "dep_check"},
        autopause_on=False,
        never_timeout_preferred=False,
    )
    try:
        return await ensure_sandbox_dependencies(
            sb,
            workloads,
            auto_install=auto_install,
            template_label=backend.name,
        )
    finally:
        await sb.kill()
