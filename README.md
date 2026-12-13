# pause-safety-bench

Cloud sandboxes for AI agents often pause idle microVMs or containers to save compute and wake them up when the next request arrives. `pause-safety-bench` tests what happens to stateful agent tasks across those pauses—specifically whether a task can finish with `HTTP 200` or exit code `0` while silently producing the wrong outcome (such as committing an external action twice or dropping server notifications).

This repository contains the full evaluation harness, workload suite, test suite, and all 336 raw execution traces collected on self-hosted **CubeSandbox v0.8.0** (`results/`).

## Key findings on CubeSandbox v0.8.0

Across 336 live runs (111 always-on controls and 225 autopause runs; 1,546 checkpoints) on `2 vCPU / 1920 MiB RAM` microVMs:

- Local state survived true-idle pauses: all 60/60 runs of local coding (`w1`), in-memory notebooks (`w2a`), and a two-tab browser (`w3`) passed with zero errors, matching the 111/111 always-on control runs.
- External state and retried long tasks broke silently: across all 225 autopause runs, 179 passed ordinary final-success checks yet **76** delivered the wrong result (including **45 of 63** failed native autopause runs). Retrying a timed-out 40.5s job caused 10/10 duplicate writes (`200` instead of `100`). An unmodified official `mcp==1.26.0` Python client completed 30/30 tool calls with zero SDK errors while receiving 1/60 expected notifications (and 0/30 in a 5-run single-VM follow-up with zero host IP changes, vs. 66/66 when always on).
- Requests arriving near the idle threshold raced with autopause: sending normal requests within ±1s of the 65s timeout (with zero manual `pause()` calls) caused failures in 18/20 `w1` and `w2a` runs, compared with 0/20 under regular native timing.

---

## How it works

Each trial runs the same deterministic workload across three separate sandboxes in parallel, without step barriers between them (so a long pause in one sandbox never alters the idle timer of another):

```text
Same workload trajectory
  ├── 1. control      (autopause off, timeout=-1)       ──> reference output
  ├── 2. in_the_wild  (platform default autopause)      ──> natural behavior
  └── 3. injector     (obeys platform idle rule C, T)   ──> gated pauses (10s/60s/180s)
                                                            or arrivals at T ± 1s
```

During every idle wait and pause window, the harness blocks all traffic into the sandbox (`ZeroProbeSilenceViolationError`) so monitoring probes cannot reset the platform's idle timer. Before a run starts, a short pre-flight check verifies whether `timeout=-1` works and whether polling `GET /sandboxes/{id}` leaves the idle timer untouched.

### Two verdicts per run

Ordinary tests stop at exit codes or `HTTP 200`. Here, every trial records two independent verdicts:

1. **Client verdict (`agent_verdict`)**: what the caller or SDK observed (`success`, `retried_success`, `timeout`, or `error`).
2. **External ground truth (`ground_truth_verdict`)**: checked outside the sandbox by host-side servers (`HostPeerHub` and `McpSdkHostServer`) or by diffing state snapshots against the always-on control (`correct` or `wrong`). These external servers never alert the sandbox or replay missing events.

A run is counted as a **silent correctness failure** only when the client reports `success` or `retried_success` while the external check shows the deliverable is wrong.

---

## Workloads

All workloads are self-contained (external servers and browser pages run locally on the host or inside the sandbox with 3,600s server idle timeouts) so public internet flakiness cannot pollute results.

| Workload | CLI alias | What runs inside the sandbox | What gets checked |
| :--- | :--- | :--- | :--- |
| `w1_coding_devserver` | `w1` | Git repo, SQLite (WAL mode), background FastAPI server, `pytest`, and a continuous `stdout` stream across 3 pauses. | Working-tree hashes, SQLite integrity and sorted-row hash, server PID/memory counter, stream continuity, clock skew, TLS. |
| `w2a_idle_ram_retention` | `w2a` | Persistent Python process holding a 32 MiB `pandas`/`numpy` DataFrame only in RAM across 3 idle pauses. | Same process PID and `/proc` start time, plus matching SHA-256 digest of the in-memory table after each turn. |
| `w3_browser_gui` | `w3` | Headless Chromium via Playwright keeping 2 tabs open against a local web/WebSocket app across 3 pauses. | Browser/renderer survival, cookies, `localStorage`, `IndexedDB`, `<canvas>` pixel hash, JS `setInterval`, in-page WebSocket. |
| `w2b_silent_long_compute` | `w2b` | A 40.5s foreground compute job under a 30s idle timeout that appends `+100` to a host ledger at the end (no retry). | Whether the call returns before deadline, and whether the host ledger recorded `0` or `1` commit. |
| `w2b_retry` | `w2br` | Same 40.5s job as `w2b`, with one standard client retry after `ReadTimeout`. | Client sees `retried_success`, while the host ledger checks for `100` (1 commit) vs. `200` (duplicate commit). |
| `w4_external_longconn` | `w4` | Persistent client holding 5 connections to `HostPeerHub` (HTTP keep-alive, WebSocket, RESP DB, and 2 SSE streams) across 3 pauses. | Transport recovery (clean `<1s` resets are excluded from bug counts) plus final reported sum (`699` ledger + `1299` events = `1998`). |
| `w5_unmodified_mcp_sdk` | `w5` | Unmodified official `mcp==1.26.0` Python SDK (`Streamable HTTP`) calling 3 tools on `POST /mcp` while subscribed to 6 notifications on `GET /mcp`. | Host commits equal `[1, 2, 3]` and all 6 ordered notification IDs arrive within `500 ms` (with a `2,000 ms` follow-up window for late arrivals). |
| `w1_rollback` | `w1r` | Snapshot/rollback test: save snapshot `S1`, pause/resume, mutate files and DB, then call `POST /rollback` to `S1`. | Rollback API success, exact state restoration to `S1`, and snapshot cleanup without leaked disk files. |
| `w6_papermill_sklearn_report` | `w6` | Unmodified `papermill` running the official `scikit-learn 1.9.1` feature-selection notebook (`plot_select_from_model_diabetes.ipynb`). *(Pilot config ready; not part of the 336-run dataset below.)* | Caller outcome, confirmed overlap with pause, output notebook completeness, and expected feature names/scores. |

---

## Results in this repository

All raw traces (`summary.json`, `checkpoints.jsonl`, `issues.jsonl`, and `report.md`) are committed under [`results/`](results/).

- Detailed trace-level audit: [`results/cubesandbox_n10_verified_audit.md`](results/cubesandbox_n10_verified_audit.md)
- Frozen archive checksums and grader line references: [`results/phase1_3_reproducibility_manifest.md`](results/phase1_3_reproducibility_manifest.md)
- Chinese summary report: [`results/professor_weekly_progress_report_cn.md`](results/professor_weekly_progress_report_cn.md)

| Campaign | Workloads | Idle window | Treatment runs | Passed ordinary check | Silent correctness failures | Raw outputs |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| Stage 1 (`w2b_t30`) | `w2b`, `w2b_retry` | `30s` | 40 | 23 | **16** (10 native + 6 injector: ledger `200` vs. `100`) | [report](results/frankfurt_p2_formal_w2b_t30/report.md) · [json](results/frankfurt_p2_formal_w2b_t30/summary.json) |
| Stage 2 (`boundary_t65`) | `w1`, `w2a`, `w4` (boundary) | `65s` | 60 | 50 | **16** (10 native + 6 boundary `w4`; plus 18/20 `w1`/`w2a` races) | [report](results/frankfurt_p2_formal_boundary_t65/report.md) · [json](results/frankfurt_p2_formal_boundary_t65/summary.json) |
| Stage 3 (`formal_t65`) | `w1`, `w1r`, `w2a`, `w4`, `w3` | `65s` | 100 | 82 | **20** (10 native + 10 injector `w4`; 60/60 `w1`/`w2a`/`w3` clean; 18/18 drifted `w1r` HTTP 500) | [report](results/frankfurt_p2_formal_t65/report.md) · [json](results/frankfurt_p2_formal_t65/summary.json) |
| Phase 3 Gate 0 (`w5_always_on_smoke`) | `w5` (control only) | off | 0 (1 control) | — | **0** (6/6 notifications, 3/3 tool calls) | [report](results/frankfurt_p3_w5_always_on_smoke/report.md) · [json](results/frankfurt_p3_w5_always_on_smoke/summary.json) |
| Phase 3 Formal (`formal_w5_t65`) | `w5` (stock `mcp==1.26.0`) | `65s` | 20 (19 init) | 19 | **19** (10 native `1/60` + 9 injector `4/54` vs. `60/60` control) | [report](results/frankfurt_p3_formal_w5_t65/report.md) · [json](results/frankfurt_p3_formal_w5_t65/summary.json) |
| Phase 3 Isolated (`w5_isolated_wild`) | `w5` (1 VM, 0% IP drift) | `65s` | 5 | 5 | **5** (5/5 native, 0/15 host IP changes, `0/30` notifications) | [report](results/frankfurt_p3_w5_isolated_wild/report.md) · [json](results/frankfurt_p3_w5_isolated_wild/summary.json) |
| **Total** (`111 / 111` clean controls) | `w1`–`w5` (8 variants) | — | **225** | **179** | **76** (45 native + 31 injector) | [`results/`](results/) |

*Note on `local_docker`*: The repository also includes a `local_docker` backend (`configs/local_docker_calibration.yaml`). It exists only to test the harness itself—confirming zero false positives under healthy `docker pause` (`cgroup_freeze`) and verifying that silent RAM/stream loss is caught under disk-only recreate (`rootfs_recreate`). No Docker runs are included in the CubeSandbox results above.

---

## Quick start

Requires Python 3.12+.

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"

# Fast unit, contract-gate, and grader tests (no Docker daemon required)
.venv/bin/pytest -v -k "not e2e and not papermill_smoke"
```

To run the full test suite including live Docker calibration (`tests/test_e2e_calibration.py`) and the local `w6` `papermill` smoke test (`tests/test_phase4_w6_papermill.py`), you also need a running Docker daemon plus `papermill`, `ipykernel`, and `scikit-learn==1.9.1`:

```bash
.venv/bin/python -m ipykernel install --sys-prefix --name python3 --display-name "Python 3"
.venv/bin/pytest -v
```

### Running the CLI

```bash
# 1. Check backend connectivity, template dependencies, and host IP echo
.venv/bin/pause-bench check-env --config configs/cubesandbox_frankfurt_formal_t65.yaml

# 2. (Optional) Bake a reusable CubeSandbox snapshot with pre-installed dependencies
.venv/bin/pause-bench bake-template --config configs/cubesandbox_frankfurt_formal_t65.yaml --name pause-bench-p2 --with-playwright

# 3. Run an experiment (use --cohorts and --workloads to run a smaller subset)
.venv/bin/pause-bench run \
  --config configs/cubesandbox_frankfurt_w5_t65.yaml \
  --workloads w5 \
  --trials 1 \
  --output-dir runs/w5_smoke
```

---

## Repository layout

```text
configs/                  YAML profiles for CubeSandbox campaigns and local Docker calibration
results/                  Raw Frankfurt CubeSandbox v0.8.0 traces (336 runs) and audit reports
scripts/                  Helper scripts (e.g., Frankfurt template builder)
src/pause_bench/
  backends/               CubeSandbox v0.8.0 adapter and local_docker calibration backend
  contract/               Idle-window tracker, silence guard, gated_api & boundary_arrival injector
  peer/                   Host-side external servers (HostPeerHub and McpSdkHostServer)
  workloads/              W1–W6 workload implementations
  oracles/                State invariants and offline differential comparator
  runner.py               3-cohort barrier-free orchestrator and report aggregation
  preflight.py            Pre-run calibration and dependency checks
  cli.py                  pause-bench CLI (check-env, bake-template, serve-peer, run)
tests/                    Unit tests, no-false-positive oracle tests, and calibration smoke tests
```
