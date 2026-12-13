# CubeSandbox v0.8.0 Formal `n = 10` Raw-Trace-Verified Master Audit (Stages 1–3 + Phase 3 `W5`)

> [!IMPORTANT]
> **Frozen Phase 1–3 Reproducibility Bundle (`runs.zip` + `frankfurt_p3_w5_runs.zip` — `1,546` Checkpoints, `336` Execution Traces)**:
> Every number in this report has been recomputed directly from raw `checkpoints.jsonl`, `issues.jsonl`, and `summary.json` across all four Frankfurt **CubeSandbox v0.8.0** formal `n = 10` 3-cohort campaigns (`frankfurt_p2_formal_w2b_t30`, `frankfurt_p2_formal_boundary_t65`, `frankfurt_p2_formal_t65`, and `frankfurt_p3_formal_w5_t65`: `330` cohort executions, `1,516` checkpoints) plus the Phase 3 `W5` Gate-0 Always-On smoke (`1` execution, `5` checkpoints) and separated 5-trial isolated single-sandbox follow-up (`frankfurt_p3_w5_isolated_wild`: `5` executions, `25` checkpoints). Exact archive SHA-256 digests, configs, and grader pointers (`get_sends` at `mcp_sdk_server.py#L440-L468`) are frozen in [phase1_3_reproducibility_manifest.md](phase1_3_reproducibility_manifest.md).

---

## 1. Methodological Hygiene & Non-Circular Verification

1. **Always-On Control ① (`110 / 110` Formal Trials + `1 / 1` Gate-0 Smoke = `111 / 111` Clean, `505 / 505` Checkpoints)**:
   - **`0` errors, `0` timeouts, `0` deliverable mismatches**, **`60 / 60` `seamless_alive` `W4` SSE turns** (`78.8s–180.8s` continuous per-turn socket silence), and **`11 / 11` `W5` stock `mcp==1.26.0` controls delivering `60 / 60` ordered notifications across `10 / 10` Formal trials (plus `6 / 6` in Gate 0), `33 / 33` SDK tool calls, and `33 / 33` ordered checkpoint commits** across single idle gaps of **`84.0s–245.7s`**.
   - `T = 65s` (`think_gap = 78–95s`) yielded **`0` post-resume cooldown skips** across `formal_t65`, `formal_w5_t65`, `isolated_wild`, and `in_the_wild` `boundary_t65`, plus **`0` `suspected_mid_turn_autopause`** spikes across all campaigns.
2. **100% Lifecycle-Independent Pause Confirmation (Zero IP-Drift Circularity)**:
   - Audited directly in `checkpoints.jsonl`: **`240 / 240` pause cycles** in `formal_t65` (`W1`, `W2A`, `W3`, `W4`), **`20 / 20`** in `W1-Rollback`, **`57 / 57`** in `formal_w5_t65`, and **`15 / 15`** in `w5_isolated_wild` were confirmed via control-plane `observed_state_before_wake == "paused"`.
   - All **`33 / 33`** `confirmed_mid_turn_autopause` cycles in `boundary_t65` (`25` `W1` + `8` `W2A`) carried control-plane `startedAt_shifted_mid_turn` transitions. **Zero cycles across the entire dataset relied on `host_ip_shifted` to enter the pause denominator.**
3. **Observed Host Routing-IP Drift Rate**:
   - Across **`497` observed resume cycles** in the four 3-cohort `n = 10` campaigns (`511` lifecycle-confirmed pause cycles total), Guest internal IP (`169.254.68.6`) changed **`0%` (`0 / 497`)**, whereas Host CNI routing IP (`192.168.0.x`) changed on **`329 / 497` (`66.2%`)** of resumes (`185 / 260 = 71.2%` in `formal_t65`; `29 / 36 = 80.6%` in `w2b_t30`; `77 / 144 = 53.5%` in `boundary_t65`; `38 / 57 = 66.7%` in `formal_w5_t65`).
   - In the separated follow-up **`w5_isolated_wild` (`n = 5`)** check (`1` sandbox alive at a time, zero sibling cohorts competing for the CNI pool), Host CNI routing IP changed on **`0 / 15` (`0.0%`)** of resumes (`192.168.0.2 -> 192.168.0.2` on every cycle).

---

## 2. Master Table: Ordinary Final-Success Check vs. Two-Verdict Pause Injector (`n = 10` per Cohort + Separated `n = 5` Follow-Up)

| Campaign & Workload | Cohort | Scheduled Trials | Lifecycle-Confirmed Pause Cycles | Host IP Drift Cycles | **Ordinary Final-Success Check** *(Sees Loud `error`/`timeout` Only)* | **Two-Verdict Injector** *(Total Workload Failed Trials)* | **Silent Correctness Failures** *(`agent ∈ {success, retried_success} ∧ gt=wrong`)* |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **`formal_t65` (`W1` Coding+FastAPI)** | `in_the_wild` | `10` | `30 / 30` | `16 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | **`0 / 10` (`0%`)** |
| **`formal_t65` (`W1` Coding+FastAPI)** | `injector` | `10` | `30 / 30` | `18 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | **`0 / 10` (`0%`)** |
| **`formal_t65` (`W2A` Idle Jupyter RAM)** | `in_the_wild` | `10` | `30 / 30` | `15 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | **`0 / 10` (`0%`)** |
| **`formal_t65` (`W2A` Idle Jupyter RAM)** | `injector` | `10` | `30 / 30` | `30 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | **`0 / 10` (`0%`)** |
| **`formal_t65` (`W3` 2-Tab Chromium GUI)** | `in_the_wild` | `10` | `30 / 30` | `16 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | **`0 / 10` (`0%`)** |
| **`formal_t65` (`W3` 2-Tab Chromium GUI)** | `injector` | `10` | `30 / 30` | `30 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | **`0 / 10` (`0%`)** |
| **`formal_t65` (`W1-Rollback`)** | `in_the_wild` | `10` | `10 / 10` | `8 / 10` | **`8 / 10` (`80%`)** | **`8 / 10` (`80%`)** | `0 / 10` *(8 Loud `HTTP 500`)* |
| **`formal_t65` (`W1-Rollback`)** | `injector` | `10` | `10 / 10` | `10 / 10` | **`10 / 10` (`100%`)** | **`10 / 10` (`100%`)** | `0 / 10` *(10 Loud `500` + `409` Zombie)* |
| **`formal_t65` (`W4` External Long-Conn)** | `in_the_wild` | `10` | `30 / 30` | `16 / 30` | **`0 / 10` (`0%`)** | **`10 / 10` (`100%`)** | **`10 / 10` (`100%`)** |
| **`formal_t65` (`W4` External Long-Conn)** | `injector` | `10` | `30 / 30` | `26 / 30` | **`0 / 10` (`0%`)** | **`10 / 10` (`100%`)** | **`10 / 10` (`100%`)** |
| **`formal_w5_t65` (`W5` Stock `mcp==1.26.0`)** | `in_the_wild` | `10` | `30 / 30` | `15 / 30` | **`0 / 10` (`0%`)** | **`10 / 10` (`100%`)** | **`10 / 10` (`100%`)** *(`1/60` events)* |
| **`formal_w5_t65` (`W5` Stock `mcp==1.26.0`)** | `injector` | `10` (`9` init)* | `27 / 27` | `23 / 27` | **`1 / 10` (`10%`)*** | **`10 / 10` (`100%`)** | **`9 / 10` (`9/9` init)** *(`4/54` events)* |
| **`w2b_t30` (`W2B` Silent 40.5s Compute)** | `in_the_wild` | `10` | `10 / 10` | `6 / 6` | **`10 / 10` (`100%`)** | **`10 / 10` (`100%`)** | `0 / 10` *(10 Loud `ReadTimeout`)* |
| **`w2b_t30` (`W2B` Silent 40.5s Compute)** | `injector` | `10` | `10 / 10` | `7 / 10` | **`7 / 10` (`70%`)** | **`7 / 10` (`70%`)** | `0 / 10` *(7 Loud `ReadTimeout`)* |
| **`w2b_t30` (`W2B-Retry` 1× Retry)** | `in_the_wild` | `10` | `10 / 10` | `10 / 10` | **`0 / 10` (`0%`)** | **`10 / 10` (`100%`)** | **`10 / 10` (`100%`)** |
| **`w2b_t30` (`W2B-Retry` 1× Retry)** | `injector` | `10` | `10 / 10` | `6 / 10` | **`0 / 10` (`0%`)** | **`6 / 10` (`60%`)** | **`6 / 10` (`60%`)** |
| **`boundary_t65` (`W1` @ `T ± 1s`)** | `in_the_wild` | `10` | `30 / 30` | `22 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | `0 / 10` |
| **`boundary_t65` (`W1` @ `T ± 1s`)** | `injector` (`boundary`) | `10` | `28 / 28` | `14 / 27` | **`1 / 10` (`10%`)** | **`10 / 10` (`100%`)** | `0 / 10` *(1 Loud `503` + 9 mid-turn races)* |
| **`boundary_t65` (`W2A` @ `T ± 1s`)** | `in_the_wild` | `10` | `30 / 30` | `14 / 30` | `0 / 10` (`0%`) | `0 / 10` (`0%`) | `0 / 10` |
| **`boundary_t65` (`W2A` @ `T ± 1s`)** | `injector` (`boundary`) | `10` | `19 / 21` | `12 / 14` | **`5 / 10` (`50%`)** | **`8 / 10` (`80%`)** | `0 / 10` *(5 Loud `503`/Timeout + 3 races)* |
| **`boundary_t65` (`W4` @ `T ± 1s`)** | `in_the_wild` | `10` | `30 / 30` | `11 / 30` | **`0 / 10` (`0%`)** | **`10 / 10` (`100%`)** | **`10 / 10` (`100%`)** |
| **`boundary_t65` (`W4` @ `T ± 1s`)** | `injector` (`boundary`) | `10` | `17 / 20` | `4 / 13` | **`4 / 10` (`40%`)** | **`10 / 10` (`100%`)** | **`6 / 10` (`60%`)** *(+4 Loud `503`)* |
| **TOTAL (`220` Formal Treatment Trials)** | `in_the_wild` + `injector` | **`220`** | **`511`** | **`329 / 497`** | **`46 / 220` (`20.9%`)** | **`129 / 220` (`58.6%`)** | **`71 / 220` (`32.3%`: `40` native + `31` inj)** |

#### Separated Follow-Up Diagnostic Run (`1` Sandbox at a Time, Zero Sibling Cohorts)

| Follow-Up Run | Cohort | Scheduled Trials | Lifecycle-Confirmed Pause Cycles | Host IP Drift Cycles | **Ordinary Final-Success Check** | **Two-Verdict Injector** | **Silent Correctness Failures** |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **`w5_isolated_wild` (`W5` Stock `mcp==1.26.0`)** | `in_the_wild` (isolated) | `5` | `15 / 15` | **`0 / 15` (`0%`)** | **`0 / 5` (`0%`)** | **`5 / 5` (`100%`)** | **`5 / 5` (`100%`)** *(`0/30` events)* |

*\*Notes on `formal_w5_t65` `injector` accounting (`19 / 20` scheduled silent failures = `10 / 10` `in_the_wild` + `9 / 9` initialized `injector`)*:
1. **Pre-pause Turn-0 startup abort (`T04 injector`)**: `Trial 4 injector` aborted at Turn 0 prior to any pause (`duration_seconds = 4.212s`, `0` pauses) with an immediate `< 1s` `HTTP 500` from `handle_init()` (`urllib.error.HTTPError` -> `rc = 1`; tagged `agent_verdict = "timeout"` only because stdlib `urllib/request.py:215` contains `opener.open(url, data, timeout)` in the truncated `stderr[:280]` traceback).
2. **`Cat2:18` excluded from `W5` workload failure counts**: In `_run_gated_api`, `pre_pause_metadata` snapshotted all `pre_info.metadata` keys before each `pause()`, capturing CubeSandbox's system key `cube.master.pause.snapshot.id` inserted on Pause #1 and rotated on Pauses #2 & #3 (`True` on `9 / 9` Turn 1, `False` on `9 / 9` Turns 2 & 3 = `18` Low-risk `control_plane_metadata` warnings; `0 / 27` cycle-scoped `W5` failures).

---

## 3. Five Key Forensic Findings Verified From Raw Traces & Pinned Source

1. **Self-Contained True-Idle State Is `100%` Lossless (`0 / 60` Trials, `0 / 180` Pause Cycles)**:
   - `W1` (Git + SQLite WAL + FastAPI RAM), `W2A` (`32 MiB` live Jupyter DataFrame/NumPy RAM), and `W3` (2-tab Playwright/Chromium GUI with `<canvas>` RGBA, `IndexedDB`, JS `setInterval`, and local WebSocket) all passed **`60 / 60` trials (`180 / 180` confirmed pauses)** with **`0%` failure** despite `125 / 180 (69.4%)` Host routing-IP drift.
2. **`W2B` & `W2B-Retry` (`T = 30s` Active Compute) — `10 / 10` Native Silent Duplicate Side-Effects**:
   - In `W2B-Retry` `in_the_wild`, **`10 / 10` trials** paused mid-computation, hit client `92.1s ReadTimeout`, auto-retried once, woke the VM, allowed **both** Attempt 1's remaining compute (`+100`) and Attempt 2 (`+100`) to commit, and returned **`agent_verdict = "retried_success"`** with **`external_ledger_total = 200` vs. `100`**.
   - Across all `20` `injector` trials (`W2B` + `W2B-Retry`), **`13 / 13` drifted-IP trials** broke the in-flight stream vs. **`7 / 7` unchanged-IP trials** succeeding in `~50.8s` with `ledger = 100` (**Fisher exact $p = 1.29 \times 10^{-5}$**).
3. **`W4` External Long-Lived Streams — Complete `117`-Turn Transition Matrix (Observed IP Drift Is *Not* Required for Wrong Deliverable)**:
   - **Always-On Control ①**: **`60 / 60` turns (`20 / 20` trials across Stage 2 + Stage 3)** stayed `seamless_alive` (cross-turn `cur.pre_conn_id == prev.post_conn_id`, `0` durations `>= 145 ms`, and `20 / 20` trials matching exact `1,998` deliverable sum) on the **exact same Turn-0 SSE `conn_id`** across continuous per-turn socket idle intervals of **`78.8s–180.8s`**.
   - **Client-Write Request/Response Channels (`http_keepalive_pool`, `websocket_persistent`, `db_resp_pool`)**: Hit `< 1.0s` `Errno 104` `fast_reset_boundary` on **`100%` of paused turns** and reconnected cleanly (excluded from bug counts).
   - **Passive Server-Push SSE Streams (`117` usable treatment turns; across `207` `seamless_alive` SSE rows in Control + Treatment, `207 / 207` preserved cross-turn `cur.pre_conn_id == prev.post_conn_id` with `< 145 ms` reuse latency and `199 / 207` in `56 / 56` completed trials matched the exact algebraic `agent_events_sum`, with `8` rows in `4` Turn-3 `HTTP 503` trials lacking `/finalize`)**:
     - **`45 / 45` drifted-IP turns** without a preceding same-IP paused `seamless_alive` read timed out at `6.2s` without `RST`/`EOF` (`4B`).
     - **`23 / 23` turns** immediately following a same-IP paused `seamless_alive` read (`11` unchanged IP—including `3` with `paused=False` in `0.03–0.16 ms`—and `12` changed IP; `0 / 54` after any other predecessor) observed `Errno 104` on Turn `k+1`'s `readline()` after `HostPeerHub` had written `seq = k+1` (`4A`), proving observed Host IP drift is unnecessary for `W4`'s wrong-deliverable outcome (`1,565` vs. `1,998` on stable-IP Stage 2 `in_the_wild` `T02, T06, T08`) while leaving the host-networking cause of the reset open.
4. **Phase 3 `W5` Stock Official PyPI `mcp==1.26.0` SDK Validation (`19 / 20` Scheduled Formal Trials = `19 / 19` Initialized + `5 / 5` Separated Isolated Follow-Up)**:
   - **Precise Finding**: **A benchmark workflow using the unmodified official `mcp==1.26.0` SDK completed all tool calls and host commits successfully while its required notification history was incomplete** (`MCP 2025-11-25` Streamable HTTP makes stream replay optional):
     - **Always-On Control ① (`10 / 10` Formal + `1 / 1` Gate-0)**: Succeeded on **`30 / 30` Formal `call_tool` calls** (`+ 3 / 3` Gate-0), recorded **`30 / 30` exact host commits `[1, 2, 3]`** (`+ 3 / 3` Gate-0), and delivered **`60 / 60` ordered `notifications/resources/updated` events** (`+ 6 / 6` Gate-0) over `_GET_stream` across single idle gaps of **`84.0s–245.7s`**. **Longer successful controls (`84.0–245.7s` idle gaps, `60 / 60` delivered) weaken a simple idle-duration explanation.**
     - **Formal Treatment (`10 / 10` `in_the_wild` + `9 / 9` initialized `injector`, `19 / 20` scheduled)**: All `19` initialized trials completed **`3 / 3` stock `call_tool` calls** (`sdk_tool_calls_ok = True`, `agent_verdict = "success"`) and **`3 / 3` ordered host commits `[1, 2, 3]`**, while receiving only **`1 / 60` (`1.7%`)** notifications in `in_the_wild` and **`4 / 54` (`7.4%`)** in `injector` (`0` late arrivals during the `+2,000 ms` follow-up window; `observed_sdk_stream_exceptions == []` across all `19 / 19`).
     - **Separated Isolated Follow-Up (`5 / 5` `in_the_wild`, `0 / 15` Host IP Drift)**: All `5 / 5` single-sandbox runs completed **`3 / 3` stock `call_tool` calls** and **`[1, 2, 3]` commits** while delivering **`0 / 30` (`0.0%`)** notifications (`0` late arrivals), showing that incomplete notification delivery occurs even without sibling-cohort IP reuse or Host IP drift.
   - **Bounded Mechanism Analysis (What Pinned `mcp==1.26.0` Source Allows)**:
     - Without packet capture, we do **not** assign individual trials to a specific TCP disconnect sub-path (`HTTP 409` vs. `300s` read wait vs. missed `FIN`/`RST` while frozen). What pinned `mcp==1.26.0` source directly establishes is why stock `ClientSession` completes `call_tool` cleanly without surfacing notification loss:
       1. `POST /mcp` tool requests (`_handle_post_request`) use `httpx.AsyncClient` independently of the standalone `GET /mcp` SSE task (`handle_get_stream`).
       2. `handle_get_stream` (`mcp/client/streamable_http.py` L247–L300) logs transport exceptions only at `DEBUG` without sending them to `ClientSession`, retries at most `MAX_RECONNECTION_ATTEMPTS = 2` (`1,000 ms` delay), and exits permanently on exhaustion.
       3. `create_mcp_http_client()` configures `MCP_DEFAULT_SSE_READ_TIMEOUT = 300.0s` on SSE reads, `_handle_get_request` (`mcp/server/streamable_http.py` L698–L704) returns `HTTP 409 Conflict` if a prior `"_GET_stream"` entry is still registered in `_request_streams` (tracked at publish time by `get_sends` in `mcp_sdk_server.py` L440–L468), and MCP makes stream replay optional (`event_store=None` by default, so missed notifications are not buffered or replayed).
5. **`W1-Rollback` Cross-Pause Rollback Crash (`18 / 18` Drifted Trials `HTTP 500`, `p = 0.00526`) + `+3.1 GiB` Storage Leak**:
   - **`18 / 18` drifted-IP trials** crashed on `POST /rollback` with `HTTP 500 (CubeMaster 130400: tap name mismatch -> OpenTap EBUSY)` (+`10/10` `injector` `HTTP 409` zombie leak and `+3.1 GiB` `/data/cubelet` XFS snapshot leak) vs. **`2 / 2` unchanged-IP trials** succeeding cleanly.
