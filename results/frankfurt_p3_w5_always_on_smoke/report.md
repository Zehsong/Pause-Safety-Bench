# Pause-Safety Differential Evaluation Report (`exp-20261209-130539-770480`)

## 1. Run Configuration & Pre-Flight Calibration
- **Backend**: `cubesandbox` (`calibration_only=False`)
- **Contract $(C, T)$**: `C = ingress_start_end_silence`, `T = 65.0s`
- **Injector**: `submode = gated_api`, `Δt = [10.0, 60.0, 180.0]s`, `k = 3`
- **Calibration**: `supports_never_timeout=True`, `get_info_refreshes_idle=False`
  - CubeAPI /health OK (http://127.0.0.1:3000).
  - timeout=-1 (NEVER_TIMEOUT) natively supported.
  - Verified GET /sandboxes/{id} does NOT refresh endAt.
  - HostPeerHub started (http_port=11571, resp_port=13245, idle_timeout=3600s).
  - McpSdkHostServer started (port=13999, idle_timeout=3600s).
  - Template Python 3.12.12 dependencies verified OK for ['w5_unmodified_mcp_sdk'].

## 2A. True-Idle Pause-Safety Ledger (`W1`, `W1-Rollback`, `W2A`, `W3` GUI, `W4` External Long-Conn, `W5` Stock MCP SDK)
*(No treatment trials executed in this ledger)*

## 2B. Coarse Idle-Detection Collision Ledger (`W2B` & `W2B-Retry`: Foreground Compute `> T`)
*(No treatment trials executed in this ledger)*

## 2C. W5 Stock MCP SDK Separate Observations (All Cohorts Including Control ①)

| Trial | Cohort | MCP SDK & Protocol | Subscription Accepted | SDK Tool Calls (Client Verdict) | Host Checkpoint Commits | Standalone GET Stream Events @ 500ms | Late Arrivals (>500ms) | External 5-Condition Truth |
| :---: | :--- | :---: | :---: | :---: | :---: | :--- | :---: | :---: |
| 1 | `control` | `mcp==1.26.0` / `2025-11-25` | `True` | `3/3` (`ok=True`, `agent=success`) | `[1, 2, 3]` (exp `[1, 2, 3]`) | `6/6` `['ev-c1-during', 'ev-c1-post', 'ev-c2-during', 'ev-c2-post', 'ev-c3-during', 'ev-c3-post']` (get_sends=`6`, order_ok=`True`, missing=`[]`, dup=`[]`, extra=`[]`) | `[]` | `correct` (`exact=True`) |

## 3. Detected Divergences & Failures (0 total)
No loud or quiet divergences detected against Always-On Control ①.
