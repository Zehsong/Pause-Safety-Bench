# `pause-safety-bench` — Contract-Gated Pause Injector & 3-Way Differential Evaluation Harness

Empirical evaluation framework for testing whether **Agent Sandbox Autopause** causes consequential, silent task-level correctness failures across stateful AI agent workflows—and which failures escape ordinary final-success checks (`exit_code == 0` / `HTTP 200`).

---

## Verified Empirical Results Included in This Repository (`results/`)

All `336` live execution traces (`111` Always-On Controls + `225` Treatment executions; `1,546` checkpoints) collected on self-hosted Frankfurt **CubeSandbox v0.8.0** (`2 vCPU / 1920 MiB RAM` Firecracker/CubeVmm microVMs) are included under [`results/`](results/):

- **Master Raw-Trace Audit (`n = 10` Stages 1–3 + Phase 3 `W5`)**: [`results/cubesandbox_n10_verified_audit.md`](results/cubesandbox_n10_verified_audit.md)
- **Weekly Progress & Architecture Report (Chinese)**: [`results/professor_weekly_progress_report_cn.md`](results/professor_weekly_progress_report_cn.md)
- **Frozen Reproducibility Manifest**: [`results/phase1_3_reproducibility_manifest.md`](results/phase1_3_reproducibility_manifest.md)

| Campaign | Workloads | Contract $(C, T)$ | Treatment Runs | Passed Ordinary Check | **Silent Correctness Failures** | Raw Artifacts |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **Stage 1 (`w2b_t30`)** | `W2B`, `W2B-Retry` | `T = 30s` | `40` | `23` | **`16`** (`10` native + `6` inj: external ledger `200` vs `100`) | [`report.md`](results/frankfurt_p2_formal_w2b_t30/report.md) · [`summary.json`](results/frankfurt_p2_formal_w2b_t30/summary.json) |
| **Stage 2 (`boundary_t65`)** | `W1`, `W2A`, `W4` (`boundary_arrival`) | `T = 65s` | `60` | `50` | **`16`** (`10` native + `6` boundary `W4`; plus `18/20` `W1`/`W2A` races) | [`report.md`](results/frankfurt_p2_formal_boundary_t65/report.md) · [`summary.json`](results/frankfurt_p2_formal_boundary_t65/summary.json) |
| **Stage 3 (`formal_t65`)** | `W1`, `W1-Rollback`, `W2A`, `W4`, `W3` | `T = 65s` | `100` | `82` | **`20`** (`10` native + `10` inj `W4`; `60/60` `W1`/`W2A`/`W3` clean; `18/18` drifted `W1-Rollback` `HTTP 500`) | [`report.md`](results/frankfurt_p2_formal_t65/report.md) · [`summary.json`](results/frankfurt_p2_formal_t65/summary.json) |
| **Phase 3 Gate 0 (`w5_always_on_smoke`)** | Stock `mcp==1.26.0` SDK (`Control ①` only) | `autopause=off` | `0` (`1` Control) | — | `0` (`6/6` notifications, `3/3` tool calls, `[1,2,3]` commits) | [`report.md`](results/frankfurt_p3_w5_always_on_smoke/report.md) · [`summary.json`](results/frankfurt_p3_w5_always_on_smoke/summary.json) |
| **Phase 3 Formal (`formal_w5_t65`)** | Stock `mcp==1.26.0` SDK | `T = 65s` | `20` (`19` init) | `19` | **`19`** (`10` native `1/60` events + `9` inj `4/54` events vs `60/60` Control) | [`report.md`](results/frankfurt_p3_formal_w5_t65/report.md) · [`summary.json`](results/frankfurt_p3_formal_w5_t65/summary.json) |
| **Phase 3 Isolated (`w5_isolated_wild`)** | Stock `mcp==1.26.0` SDK (`1` VM, `0%` IP drift) | `T = 65s` | `5` | `5` | **`5`** (`5/5` native, `0/15` Host IP drift, `0/30` events delivered) | [`report.md`](results/frankfurt_p3_w5_isolated_wild/report.md) · [`summary.json`](results/frankfurt_p3_w5_isolated_wild/summary.json) |
| **Total (`111 / 111` Clean Controls)** | `W1`–`W5` (`8` variants) | — | **`225`** | **`179`** | **`76`** (**`45` native autopause** + `31` controlled injection) | [`results/`](results/) |

---

## Core Design Guarantees

1. **Contract-Gated Pausing (`(C, T, Δt, k)`) & Zero-Probe Silence Windows**:
   - Triggers pauses in Cohort ③ (`gated_api`) **strictly after** the target platform's calibrated idle condition `C` holds continuously for window `T`, or shapes legitimate arrivals around `T ± ε` (`boundary_arrival` with zero manual `pause()` calls).
   - Enforces a hard `ZeroProbeSilenceViolationError` guard inside all `think_gap` and `Δt` windows so observer probes never reset the platform's idle timer.
2. **Barrier-Free 3-Cohort Differential Design & Two-Verdict Grading**:
   - Runs **Control ① (`autopause=off`)**, **Native Autopause ② (`in_the_wild`)**, and **Contract-Gated Injector ③ (`injector`)** independently without step barriers.
   - Records both `agent_verdict` (`success | retried_success | timeout | error`) and an out-of-band `ground_truth_verdict` (`correct | wrong | unknown`), surfacing **Silent Correctness Failures** (`agent_verdict in {success, retried_success}` and `ground_truth_verdict == "wrong"`).
   - Separates cycle-scoped failures from session-wide deliverable mismatches (`W4`, `W5`) and distinguishes 60s post-resume cooldown skips (`autopause_delayed_by_cooldown`) from real control-plane bugs.
3. **Workload Suite (`src/pause_bench/workloads/`)**:
   - **`w1` (`w1_coding_devserver`)**: Git workspace + detached FastAPI/SQLite WAL + continuous `stdout` stream + `pytest`.
   - **`w1_rollback` (`w1r`)**: Cross-pause `create_snapshot -> pause/resume -> dirty mutation -> rollback -> audit -> cleanup`.
   - **`w2a` (`w2a_idle_ram_retention`)**: Multi-turn true-idle Python/Jupyter in-memory DataFrame/matrix retention (`32 MiB`).
   - **`w2b` & `w2b_retry` (`w2br`)**: Foreground compute `> T` (`40.5s` under `T = 30s`) appending `+100` to an independent external ledger, without and with `1×` standard client timeout retry.
   - **`w3` (`w3_browser_gui`)**: 2-tab headless Playwright + Chromium (`<canvas>` RGBA, `IndexedDB`, `localStorage`, JS `setInterval`, local WebSocket).
   - **`w4` (`w4_external_longconn`)**: External HTTP/1.1 Keep-Alive, RFC-6455 WebSocket, RESP2 DB pool, and dual MCP-over-SSE streams against `HostPeerHub` (`idle_timeout = 3600s`).
   - **`w5` (`w5_unmodified_mcp_sdk`)**: Unmodified official PyPI `mcp==1.26.0` (`MCP 2025-11-25` Streamable HTTP) `ClientSession` subscribed to 6 child resource URIs over `_GET_stream` across 3 idle pause cycles.
   - **`w6` (`w6_papermill_sklearn_report`)**: Unmodified stock `papermill` running official `scikit-learn 1.9.1` `plot_select_from_model_diabetes.ipynb` with 4 strictly separated observations.

---

## Quick Start & Running Tests Locally

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/python -m ipykernel install --sys-prefix --name python3 --display-name "Python 3"

# Run unit, grader, differential oracle, and local end-to-end smoke tests
.venv/bin/pytest -v
```
