# Pause-Safety Differential Evaluation Report (`exp-20261209-144144-2fa54e`)

## 1. Run Configuration & Pre-Flight Calibration
- **Backend**: `cubesandbox` (`calibration_only=False`)
- **Contract $(C, T)$**: `C = ingress_start_end_silence`, `T = 65.0s`
- **Injector**: `submode = gated_api`, `Δt = [10.0, 60.0, 180.0]s`, `k = 3`
- **Calibration**: `supports_never_timeout=True`, `get_info_refreshes_idle=False`
  - CubeAPI /health OK (http://127.0.0.1:3000).
  - timeout=-1 (NEVER_TIMEOUT) natively supported.
  - Verified GET /sandboxes/{id} does NOT refresh endAt.
  - HostPeerHub started (http_port=12373, resp_port=14603, idle_timeout=3600s).
  - McpSdkHostServer started (port=14207, idle_timeout=3600s).
  - Template Python 3.12.12 dependencies verified OK for ['w5_unmodified_mcp_sdk'].

## 2A. True-Idle Pause-Safety Ledger (`W1`, `W1-Rollback`, `W2A`, `W3` GUI, `W4` External Long-Conn, `W5` Stock MCP SDK)
| Workload | Cohort | Trials (Fail / Total) | Trial Fail Rate | Loud vs. Quiet-Only | Silent Correctness Failures | Effective Pauses / Eligible Gaps | Cooldown Skips | Effective Cycles (Fail / Actual) | Effective Cycle Fail Rate | Host IP Drift | Cat Breakdown |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `w5_unmodified_mcp_sdk` | `in_the_wild` | 5 / 5 | **100.0%** | 0 Loud / 5 Quiet-only | **5 / 5** (100.0%) | 15 / 15 (100%) | 0 | 0 / 15 | **0.0%** | 0/15 (0%) | Cat4:5 |

- **Cycle vs. Session-Wide Accounting**: `Effective Cycles (Fail / Actual)` counts cycle-scoped failures on confirmed paused cycles; session-wide end-of-trial deliverable mismatches (`W4`, `W5`) count toward `Trials (Fail / Total)` and `Silent Correctness Failures` without being assigned automatically to the final pause cycle.

- **Two-Verdict Breakdown (`agent_verdict` vs. independent `ground_truth_verdict`; `Silent Correctness Failures` = `agent_verdict in {success, retried_success}` & `ground_truth_verdict == wrong`)**: `w5_unmodified_mcp_sdk` (`in_the_wild`): agent=[success:5], ground_truth=[wrong:5]

## 2B. Coarse Idle-Detection Collision Ledger (`W2B` & `W2B-Retry`: Foreground Compute `> T`)
*(No treatment trials executed in this ledger)*

## 2C. W5 Stock MCP SDK Separate Observations (All Cohorts Including Control ①)

| Trial | Cohort | MCP SDK & Protocol | Subscription Accepted | SDK Tool Calls (Client Verdict) | Host Checkpoint Commits | Standalone GET Stream Events @ 500ms | Late Arrivals (>500ms) | External 5-Condition Truth |
| :---: | :--- | :---: | :---: | :---: | :---: | :--- | :---: | :---: |
| 1 | `in_the_wild` | `mcp==1.26.0` / `2025-11-25` | `True` | `3/3` (`ok=True`, `agent=success`) | `[1, 2, 3]` (exp `[1, 2, 3]`) | `0/6` `[]` (get_sends=`0`, order_ok=`False`, missing=`['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post']`, dup=`[]`, extra=`[]`) | `[]` | `wrong` (`exact=False`) |
| 2 | `in_the_wild` | `mcp==1.26.0` / `2025-11-25` | `True` | `3/3` (`ok=True`, `agent=success`) | `[1, 2, 3]` (exp `[1, 2, 3]`) | `0/6` `[]` (get_sends=`0`, order_ok=`False`, missing=`['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post']`, dup=`[]`, extra=`[]`) | `[]` | `wrong` (`exact=False`) |
| 3 | `in_the_wild` | `mcp==1.26.0` / `2025-11-25` | `True` | `3/3` (`ok=True`, `agent=success`) | `[1, 2, 3]` (exp `[1, 2, 3]`) | `0/6` `[]` (get_sends=`0`, order_ok=`False`, missing=`['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post']`, dup=`[]`, extra=`[]`) | `[]` | `wrong` (`exact=False`) |
| 4 | `in_the_wild` | `mcp==1.26.0` / `2025-11-25` | `True` | `3/3` (`ok=True`, `agent=success`) | `[1, 2, 3]` (exp `[1, 2, 3]`) | `0/6` `[]` (get_sends=`0`, order_ok=`False`, missing=`['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post']`, dup=`[]`, extra=`[]`) | `[]` | `wrong` (`exact=False`) |
| 5 | `in_the_wild` | `mcp==1.26.0` / `2025-11-25` | `True` | `3/3` (`ok=True`, `agent=success`) | `[1, 2, 3]` (exp `[1, 2, 3]`) | `0/6` `[]` (get_sends=`0`, order_ok=`False`, missing=`['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post']`, dup=`[]`, extra=`[]`) | `[]` | `wrong` (`exact=False`) |

## 3. Detected Divergences & Failures (5 total)
- **[Trial 1 | `w5_unmodified_mcp_sdk` | `in_the_wild` | Turn 3 / Cycle 3]** `[QUIET]` `[Critical]` `[Cat4]` (`w5_deliverable_completeness_mismatch`): Stock MCP SDK workflow incomplete/diverged at 500ms deadline (sdk_tool_calls_ok=True, delivered_500ms=0/6, missing=['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post'], duplicates=[], unexpected=[], order_ok=False, commits=[1, 2, 3] vs [1, 2, 3], late_after_500ms=[])
- **[Trial 2 | `w5_unmodified_mcp_sdk` | `in_the_wild` | Turn 3 / Cycle 3]** `[QUIET]` `[Critical]` `[Cat4]` (`w5_deliverable_completeness_mismatch`): Stock MCP SDK workflow incomplete/diverged at 500ms deadline (sdk_tool_calls_ok=True, delivered_500ms=0/6, missing=['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post'], duplicates=[], unexpected=[], order_ok=False, commits=[1, 2, 3] vs [1, 2, 3], late_after_500ms=[])
- **[Trial 3 | `w5_unmodified_mcp_sdk` | `in_the_wild` | Turn 3 / Cycle 3]** `[QUIET]` `[Critical]` `[Cat4]` (`w5_deliverable_completeness_mismatch`): Stock MCP SDK workflow incomplete/diverged at 500ms deadline (sdk_tool_calls_ok=True, delivered_500ms=0/6, missing=['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post'], duplicates=[], unexpected=[], order_ok=False, commits=[1, 2, 3] vs [1, 2, 3], late_after_500ms=[])
- **[Trial 4 | `w5_unmodified_mcp_sdk` | `in_the_wild` | Turn 3 / Cycle 3]** `[QUIET]` `[Critical]` `[Cat4]` (`w5_deliverable_completeness_mismatch`): Stock MCP SDK workflow incomplete/diverged at 500ms deadline (sdk_tool_calls_ok=True, delivered_500ms=0/6, missing=['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post'], duplicates=[], unexpected=[], order_ok=False, commits=[1, 2, 3] vs [1, 2, 3], late_after_500ms=[])
- **[Trial 5 | `w5_unmodified_mcp_sdk` | `in_the_wild` | Turn 3 / Cycle 3]** `[QUIET]` `[Critical]` `[Cat4]` (`w5_deliverable_completeness_mismatch`): Stock MCP SDK workflow incomplete/diverged at 500ms deadline (sdk_tool_calls_ok=True, delivered_500ms=0/6, missing=['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post'], duplicates=[], unexpected=[], order_ok=False, commits=[1, 2, 3] vs [1, 2, 3], late_after_500ms=[])
