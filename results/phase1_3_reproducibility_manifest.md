# Phase 1–3 Frozen Reproducibility Manifest (`pause-safety-bench v0.3.0`)

> [!IMPORTANT]
> **Immutable Problem-Study Bundle (`results/`)**:
> This manifest freezes the exact code snapshot, configurations, out-of-band graders, and raw Frankfurt **CubeSandbox v0.8.0** execution traces (`336` cohort executions, `1,546` checkpoints across Stages 1–3 + Phase 3 `W5`) supporting Sections 1–3 of the paper prior to Phase 4 (`W6` + Prototype 1).

---

## 1. Frozen Archive Checksums (`SHA-256`)

All unpacked raw traces are included under [`results/`](.):

| Artifact | Path | `SHA-256` | Contents |
| :--- | :--- | :--- | :--- |
| **Phase 1–3 Code Snapshot (`v0.3.0`)** | `pause-safety-bench-p3.tar.gz` | `65249bb2d576e7a9ed1275cade4a319de8593caad540bfcd2a2f46c7d4be7b45` | Full `pause-safety-bench` `v0.3.0` source (`W1`–`W5`), configs, graders, and `24` unit/smoke tests (`mcp==1.26.0` pinned) |
| **Stage 1–3 Formal `n = 10` Raw Traces** | `frankfurt_p2_stage1_3_formal10_runs.zip` (unpacked in `results/frankfurt_p2_*`) | `e235748ad59383ec80e032d26e6e6b991ba290125a7757280140fdf79408bcc6` | Raw `summary.json`, `checkpoints.jsonl`, `issues.jsonl`, `report.md` for `w2b_t30`, `boundary_t65`, and `formal_t65` (`300` cohort executions, `1,370` checkpoints) |
| **Phase 3 `W5` Stock `mcp==1.26.0` Raw Traces** | `frankfurt_p3_w5_runs.zip` (unpacked in `results/frankfurt_p3_*`) | `83d4fb715df1b143bb8fd33bba6eddf8391c034fbccf050f6d9c32e808f7e02c` | Raw `summary.json`, `checkpoints.jsonl`, `issues.jsonl`, `report.md` for `w5_always_on_smoke` (`n=1`), `formal_w5_t65` (`n=10`), and `w5_isolated_wild` (`n=5`) (`36` executions, `176` checkpoints) |

---

## 2. Exact Configurations Used on Frankfurt `CubeSandbox v0.8.0`

| Campaign | Config File (inside `pause-safety-bench-p3.tar.gz`) | Workloads | Contract $(C, T)$ | Injector & Gap Schedule | Trials & Cohorts |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Stage 1 (`w2b_t30`)** | `configs/cubesandbox_frankfurt_race_t30.yaml` | `w2b`, `w2b_retry` | `ingress_start_end_silence`, `T = 30.0s` | `gated_api`, `Δt = [10s]`, `k = 1` (`40.5s` foreground compute) | `n = 10` (`control`, `in_the_wild`, `injector`) |
| **Stage 2 (`boundary_t65`)** | `configs/cubesandbox_frankfurt_boundary_t65.yaml` | `w1`, `w2a`, `w4` | `ingress_start_end_silence`, `T = 65.0s` | `boundary_arrival`, `offsets = [-1.0, 0.0, +1.0]s`, `k = 3`, `think_delay = Uniform(78, 95)s` | `n = 10` (`control`, `in_the_wild`, `injector`) |
| **Stage 3 (`formal_t65`)** | `configs/cubesandbox_frankfurt_formal_t65.yaml` | `w1`, `w1_rollback`, `w2a`, `w4`, `w3` | `ingress_start_end_silence`, `T = 65.0s` | `gated_api`, `Δt = [10, 60, 180]s`, `k = 3`, `think_delay = Uniform(78, 95)s` | `n = 10` (`control`, `in_the_wild`, `injector`) |
| **Phase 3 (`formal_w5_t65` & `isolated_wild`)** | `configs/cubesandbox_frankfurt_w5_t65.yaml` | `w5_unmodified_mcp_sdk` | `ingress_start_end_silence`, `T = 65.0s` | `gated_api`, `Δt = [10, 60, 180]s`, `k = 3`, `think_delay = Uniform(78, 95)s`, `deadline = 500ms + 2000ms` | Gate 0 `n = 1` (`control`); Formal `n = 10` (`control`, `in_the_wild`, `injector`); Follow-up `n = 5` (`in_the_wild` isolated) |

---

## 3. Code Pointers for Out-of-Band Graders & Instrumentation

*(Line numbers refer to the frozen `pause-safety-bench-p3.tar.gz` snapshot.)*

1. **Two-Verdict Differential Comparator (`agent_verdict` vs. `ground_truth_verdict`)**:
   - `src/pause_bench/oracles/comparator.py` (`derive_two_verdicts` L55–L118; `DifferentialComparator.compare_trial` L127–L767; `_compare_deliverable` L1210–L1348).
   - Dual-denominator & session-vs-cycle aggregation: `src/pause_bench/runner.py` (`SESSION_WIDE_DELIVERABLE_ORACLES` L46–L52; `_derive_record_ip_observations` L371–L424; `compute_aggregates` L427–L593).
2. **`W2B` / `W2B-Retry` Post-Deadline Marker & External Non-Idempotent Commit Ledger**:
   - `src/pause_bench/workloads/w2_stateful_jupyter.py` (`/tmp/w2b_done.json` + `HostPeerHub` `/ledger/append` `+100` external commit audit).
   - `src/pause_bench/peer/host_peer_hub.py` (`/ledger/append` and `/ledger/summary` out-of-band truth recorder).
3. **`W4` Multi-Protocol Transport Grader & Deliverable Sum Recorder**:
   - `src/pause_bench/workloads/w4_external_longconn.py` (`read_expected_event` with `event_verified = bool(reused_ok and digest_ok)` L573–L628; `poll_available_event` separated as `unverified_idle_poll` with `event_verified = False` L522–L571).
   - `src/pause_bench/peer/host_peer_hub.py` (`expected_deliverable_sum` out-of-band SSE + RESP ledger truth).
4. **`W5` Stock `mcp==1.26.0` Out-of-Band 5-Condition Grader & `get_sends` Counter**:
   - **5-Condition Completeness Grader**: `src/pause_bench/peer/mcp_sdk_server.py` (`grade_w5_deliverable` L163–L266 — requires `missing == []`, `duplicate == []`, `unexpected == []`, `event_order_preserved == True`, and `committed_turn_ids == [1, 2, 3]` at the `500 ms` primary deadline while keeping `sdk_tool_calls_ok` independent).
   - **`get_sends` (`standalone_get_stream_deliveries`) Counter**: `src/pause_bench/peer/mcp_sdk_server.py` (`McpSdkHostServer.publish_resource_update` L440–L468 — checks `on_get = bool(tr is not None and GET_STREAM_KEY in tr._request_streams)` at publish time, recording whether the server's ASGI `_GET_stream` writer remained registered in `StreamableHTTPServerTransport._request_streams` when `send_resource_updated` was invoked).
   - **Pinned SDK Environment**: PyPI `mcp==1.26.0` (`MCP 2025-11-25` Streamable HTTP), `httpx-sse==0.4.3`, `sse-starlette==3.7.1`, `Python 3.12.12` (Frankfurt guest/host) / `3.12.16` (local verification).
