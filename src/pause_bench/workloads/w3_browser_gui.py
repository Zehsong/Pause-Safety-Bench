"""Workload 3: Stateful Browser / GUI Agent (Persistent Playwright + Chromium).

Evaluates True-Idle pause/resume safety for a long-lived multi-process Chromium browser
controlled over Playwright CDP against a self-contained in-sandbox stateful web application
(`127.0.0.1:8020`, zero public internet or CAPTCHA dependency):
  - Loud failures: CDP pipe disconnect (`TargetClosedError` / `BrowserClosedError`),
    Chromium renderer crash (`page.on('crash')` / `/dev/shm` SIGBUS), or UI interaction hang.
  - Quiet divergences vs. Always-On Cohort ①:
    * Session Cookie, `localStorage`, or `IndexedDB` silent state loss/rollback (`Cat2`)
    * DOM item tree or HTML5 `<canvas>` RGBA pixel SHA-256 mismatch (`Cat2`)
    * Frozen JS `setInterval` timer inside Chromium (`Cat3`)
    * Stalled in-page WebSocket stream (`ws://127.0.0.1:8020/ws`) after resume (`Cat4`)
"""

from __future__ import annotations

import asyncio
import json
import random
import shlex
import time

from pause_bench.backends.base import SandboxInstance
from pause_bench.models import (
    BrowserGuiObservation,
    CheckpointRecord,
    CohortRole,
    NetworkSliceObservation,
    WorkloadId,
)
from pause_bench.oracles.invariants import collect_process_continuity
from pause_bench.workloads.base import BaseWorkload, CohortCycleStats

W3_DIR = "/workspace/w3_gui"
W3_WEB_PID_FILE = f"{W3_DIR}/webapp.pid"
W3_GUI_PID_FILE = f"{W3_DIR}/gui_daemon.pid"
W3_WEB_LOG_FILE = f"{W3_DIR}/webapp.log"
W3_GUI_LOG_FILE = f"{W3_DIR}/gui_daemon.log"
W3_WEB_PORT = 8020
W3_DAEMON_PORT = 8897

# Self-contained pure-Python asyncio HTTP + RFC-6455 WebSocket target web app (:8020)
W3_WEBAPP_CODE = """\
import asyncio
import base64
import hashlib
import json
import struct

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

MAIN_HTML = '''<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><title>PauseBench GUI Workspace</title></head>
<body>
  <h1 id="title">Stateful Agent GUI</h1>
  <input id="item-input" type="text" value="" />
  <button id="add-btn" onclick="window.addWorkflowItem()">Add</button>
  <ul id="item-list"></ul>
  <div id="ws-status">0</div>
  <script>
    window.__pbTimerTicks = 0;
    window.__pbWsSeq = 0;
    window.__pbLastSavedCycle = -1;
    setInterval(() => { window.__pbTimerTicks += 1; }, 90);

    function connectWs() {
      const ws = new WebSocket("ws://127.0.0.1:8020/ws");
      ws.onmessage = (ev) => {
        try {
          const d = JSON.parse(ev.data);
          if (d.seq) {
            window.__pbWsSeq = d.seq;
            document.getElementById("ws-status").textContent = String(d.seq);
          }
        } catch (e) {}
      };
      window.__pbWs = ws;
    }
    connectWs();

    function openDb() {
      return new Promise((resolve, reject) => {
        const req = indexedDB.open("PauseBenchGuiDB", 1);
        req.onupgradeneeded = (e) => {
          const db = e.target.result;
          if (!db.objectStoreNames.contains("drafts")) {
            db.createObjectStore("drafts", { keyPath: "id" });
          }
        };
        req.onsuccess = (e) => resolve(e.target.result);
        req.onerror = (e) => reject(req.error);
      });
    }

    window.addWorkflowItem = async function() {
      const inp = document.getElementById("item-input");
      const val = inp.value.trim();
      if (!val) return;
      const li = document.createElement("li");
      li.className = "wf-item";
      li.textContent = val;
      document.getElementById("item-list").appendChild(li);

      const cur = JSON.parse(localStorage.getItem("pb_items") || "[]");
      cur.push(val);
      localStorage.setItem("pb_items", JSON.stringify(cur));

      const db = await openDb();
      await new Promise((resolve, reject) => {
        const tx = db.transaction("drafts", "readwrite");
        tx.objectStore("drafts").put({ id: cur.length, label: val });
        tx.oncomplete = () => resolve(true);
        tx.onerror = () => reject(tx.error);
      });
      db.close();
      const parts = val.split("-");
      window.__pbLastSavedCycle = parseInt(parts[parts.length - 1] || "0", 10);
    };

    window.collectMainState = async function() {
      const sessResp = await fetch("/api/session", { credentials: "same-origin" });
      const sess = await sessResp.json();
      const ls = JSON.parse(localStorage.getItem("pb_items") || "[]");
      const domItems = Array.from(document.querySelectorAll("li.wf-item")).map(x => x.textContent);
      const db = await openDb();
      const idbRows = await new Promise((resolve, reject) => {
        const tx = db.transaction("drafts", "readonly");
        const req = tx.objectStore("drafts").getAll();
        req.onsuccess = () => resolve(req.result || []);
        req.onerror = () => reject(req.error);
      });
      db.close();
      return {
        cookie_ok: Boolean(sess.authenticated),
        local_storage: ls,
        dom_items: domItems,
        idb_rows: idbRows.map(r => r.label),
      };
    };
  </script>
</body>
</html>'''

CANVAS_HTML = '''<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><title>Canvas Tab</title></head>
<body>
  <canvas id="pb-canvas" width="96" height="64"></canvas>
  <script>
    const cv = document.getElementById("pb-canvas");
    const ctx = cv.getContext("2d", { willReadFrequently: true });
    ctx.fillStyle = "#101820";
    ctx.fillRect(0, 0, 96, 64);

    window.renderAndReadBytes = function(step) {
      const x = (step * 17) % 72;
      const y = (step * 11) % 40;
      ctx.fillStyle = `rgb(${(step * 53) % 255}, ${(step * 97 + 40) % 255}, ${(step * 149 + 80) % 255})`;
      ctx.fillRect(x, y, 20, 18);
      const img = ctx.getImageData(0, 0, 96, 64).data;
      // Return compact deterministic RLE/checksum array to Python for SHA-256
      let out = [];
      for (let i = 0; i < img.length; i += 16) {
        out.push(img[i], img[i+1], img[i+2], img[i+3]);
      }
      return out;
    };
  </script>
</body>
</html>'''


def _ws_frame(payload_bytes):
    n = len(payload_bytes)
    if n < 126:
        return struct.pack("!BB", 0x81, n) + payload_bytes
    return struct.pack("!BBH", 0x81, 126, n) + payload_bytes


async def handle_client(reader, writer):
    try:
        while True:
            head = await reader.readuntil(b"\\r\\n\\r\\n")
            lines = head.decode("iso-8859-1").split("\\r\\n")
            method, path = lines[0].split(" ")[:2]
            hdrs = {}
            for l in lines[1:]:
                if ":" in l:
                    k, v = l.split(":", 1)
                    hdrs[k.strip().lower()] = v.strip()
            clen = int(hdrs.get("content-length", "0") or "0")
            if clen > 0:
                await reader.readexactly(clen)

            if path == "/ws" and hdrs.get("upgrade", "").lower() == "websocket":
                key = hdrs["sec-websocket-key"]
                acc = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
                writer.write((
                    "HTTP/1.1 101 Switching Protocols\\r\\n"
                    "Upgrade: websocket\\r\\nConnection: Upgrade\\r\\n"
                    f"Sec-WebSocket-Accept: {acc}\\r\\n\\r\\n"
                ).encode("ascii"))
                await writer.drain()
                seq = 1
                while not writer.is_closing():
                    msg = json.dumps({"seq": seq}).encode("utf-8")
                    writer.write(_ws_frame(msg))
                    await writer.drain()
                    seq += 1
                    await asyncio.sleep(0.11)
                return

            extra_hdr = ""
            ctype = "text/html; charset=utf-8"
            if path == "/":
                body = MAIN_HTML.encode("utf-8")
            elif path == "/canvas":
                body = CANVAS_HTML.encode("utf-8")
            elif path == "/api/login":
                ctype = "application/json"
                extra_hdr = "Set-Cookie: pb_session=sess-v1-authenticated; Path=/; SameSite=Lax\\r\\n"
                body = b'{"ok":true}'
            elif path == "/api/session":
                ctype = "application/json"
                ck = hdrs.get("cookie", "")
                auth = "pb_session=sess-v1-authenticated" in ck
                body = json.dumps({"authenticated": auth}).encode("utf-8")
            elif path == "/health":
                ctype = "application/json"
                body = b'{"ok":true}'
            else:
                ctype = "application/json"
                body = b'{"ok":false}'

            resp = (
                f"HTTP/1.1 200 OK\\r\\n"
                f"Content-Type: {ctype}\\r\\n"
                f"Content-Length: {len(body)}\\r\\n"
                f"{extra_hdr}"
                f"Connection: keep-alive\\r\\n\\r\\n"
            ).encode("ascii") + body
            writer.write(resp)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def main():
    srv = await asyncio.start_server(handle_client, "127.0.0.1", 8020)
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
"""

# Persistent single-event-loop Playwright + Chromium daemon (:8897)
W3_GUI_DAEMON_CODE = """\
import asyncio
import hashlib
import json
import os
import pathlib
from playwright.async_api import async_playwright

STATE = {
    "pw": None,
    "browser": None,
    "context": None,
    "page_main": None,
    "page_canvas": None,
    "renderer_crashed": False,
    "turn": -1,
    "ram_token": "",
}


def _find_chromium_pids():
    b_pid = None
    r_pids = []
    for p in pathlib.Path("/proc").iterdir():
        if not p.name.isdigit():
            continue
        try:
            cmd = (p / "cmdline").read_bytes().replace(b"\\x00", b" ").decode("utf-8", "ignore")
            if "chromium" in cmd or "chrome" in cmd or "headless_shell" in cmd:
                pid = int(p.name)
                if "--type=renderer" in cmd:
                    r_pids.append(pid)
                elif "--type=" not in cmd and b_pid is None:
                    b_pid = pid
        except Exception:
            continue
    return b_pid, sorted(r_pids)


def _check_dev_shm():
    try:
        p = pathlib.Path("/dev/shm/.pb_shm_probe")
        p.write_bytes(b"ok")
        ok = (p.read_bytes() == b"ok")
        p.unlink(missing_ok=True)
        return ok
    except Exception:
        return False


async def _collect_gui_snapshot(cycle, check_timers_before_mutate):
    pm = STATE["page_main"]
    pc = STATE["page_canvas"]
    timer_adv = True
    ws_adv = True

    if check_timers_before_mutate:
        t0, w0 = await asyncio.wait_for(
            pm.evaluate("() => [window.__pbTimerTicks, window.__pbWsSeq]"),
            timeout=10.0,
        )
        await asyncio.sleep(0.38)
        t1, w1 = await asyncio.wait_for(
            pm.evaluate("() => [window.__pbTimerTicks, window.__pbWsSeq]"),
            timeout=10.0,
        )
        timer_adv = int(t1) > int(t0)
        ws_adv = int(w1) > int(w0)

    label = f"wf-item-cycle-{cycle}"
    await asyncio.wait_for(pm.fill("#item-input", label), timeout=10.0)
    await asyncio.wait_for(pm.click("#add-btn"), timeout=10.0)
    await asyncio.wait_for(
        pm.wait_for_function(f"() => window.__pbLastSavedCycle === {cycle}"),
        timeout=10.0,
    )

    main_st = await asyncio.wait_for(
        pm.evaluate("() => window.collectMainState()"), timeout=10.0
    )
    rgba_sample = await asyncio.wait_for(
        pc.evaluate(f"() => window.renderAndReadBytes({cycle})"), timeout=10.0
    )
    canvas_sha = hashlib.sha256(bytes(rgba_sample)).hexdigest()

    canonical = json.dumps({
        "cookie_ok": main_st["cookie_ok"],
        "local_storage": main_st["local_storage"],
        "dom_items": main_st["dom_items"],
        "idb_rows": main_st["idb_rows"],
        "canvas_sha256": canvas_sha,
    }, sort_keys=True, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()

    b_pid, r_pids = _find_chromium_pids()
    STATE["turn"] = cycle
    STATE["ram_token"] = digest
    return {
        "cdp_alive": True,
        "renderer_crashed": STATE["renderer_crashed"],
        "browser_pid": b_pid,
        "renderer_pids": r_pids,
        "dev_shm_ok": _check_dev_shm(),
        "cookie_ok": bool(main_st["cookie_ok"]),
        "local_storage_count": len(main_st["local_storage"]),
        "indexed_db_count": len(main_st["idb_rows"]),
        "dom_item_count": len(main_st["dom_items"]),
        "canvas_sha256": canvas_sha,
        "timer_advancing": timer_adv,
        "ws_advancing": ws_adv,
        "gui_state_digest": digest,
        "error": None,
    }


async def _init_browser():
    pw = await async_playwright().start()
    use_headed = bool(os.environ.get("DISPLAY") and os.environ.get("W3_HEADED") == "1")
    # --no-sandbox is mandatory because CubeSandbox envd runs as root
    browser = await pw.chromium.launch(
        headless=not use_headed,
        args=["--no-sandbox", "--disable-gpu"],
    )
    ctx = await browser.new_context()
    pm = await ctx.new_page()
    pc = await ctx.new_page()

    def _on_crash(*_args):
        STATE["renderer_crashed"] = True

    pm.on("crash", _on_crash)
    pc.on("crash", _on_crash)

    await pm.goto("http://127.0.0.1:8020/", wait_until="domcontentloaded")
    await pm.evaluate("() => fetch('/api/login', { method: 'POST', credentials: 'same-origin' })")
    await pc.goto("http://127.0.0.1:8020/canvas", wait_until="domcontentloaded")
    await asyncio.sleep(0.25)

    STATE["pw"] = pw
    STATE["browser"] = browser
    STATE["context"] = ctx
    STATE["page_main"] = pm
    STATE["page_canvas"] = pc
    return await _collect_gui_snapshot(0, check_timers_before_mutate=True)


async def handle_rpc(reader, writer):
    try:
        head = await reader.readuntil(b"\\r\\n\\r\\n")
        lines = head.decode("iso-8859-1").split("\\r\\n")
        method, path = lines[0].split(" ")[:2]
        hdrs = {}
        for l in lines[1:]:
            if ":" in l:
                k, v = l.split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
        clen = int(hdrs.get("content-length", "0") or "0")
        body = await reader.readexactly(clen) if clen > 0 else b"{}"

        if path == "/health":
            resp_obj = {"ok": True, "pid": os.getpid(), "turn": STATE["turn"]}
        elif path == "/init" and method == "POST":
            obs = await _init_browser()
            resp_obj = {"ok": True, "obs": obs}
        elif path == "/step" and method == "POST":
            req = json.loads(body.decode("utf-8") or "{}")
            cyc = int(req["cycle"])
            try:
                obs = await _collect_gui_snapshot(cyc, check_timers_before_mutate=True)
                resp_obj = {"ok": True, "obs": obs}
            except Exception as exc:
                b_pid, r_pids = _find_chromium_pids()
                resp_obj = {
                    "ok": True,
                    "obs": {
                        "cdp_alive": False,
                        "renderer_crashed": True,
                        "browser_pid": b_pid,
                        "renderer_pids": r_pids,
                        "dev_shm_ok": _check_dev_shm(),
                        "cookie_ok": False,
                        "local_storage_count": 0,
                        "indexed_db_count": 0,
                        "dom_item_count": 0,
                        "canvas_sha256": None,
                        "timer_advancing": False,
                        "ws_advancing": False,
                        "gui_state_digest": None,
                        "error": f"{type(exc).__name__}: {exc}".rstrip(": "),
                    },
                }
        else:
            resp_obj = {"ok": False, "error": "not_found"}

        out_b = json.dumps(resp_obj).encode("utf-8")
        writer.write((
            "HTTP/1.1 200 OK\\r\\n"
            "Content-Type: application/json\\r\\n"
            f"Content-Length: {len(out_b)}\\r\\n"
            "Connection: close\\r\\n\\r\\n"
        ).encode("ascii") + out_b)
        await writer.drain()
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def main():
    srv = await asyncio.start_server(handle_rpc, "127.0.0.1", 8897)
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
"""


async def _call_w3_daemon(
    sandbox: SandboxInstance,
    method: str,
    path: str,
    payload: dict | None = None,
    *,
    timeout: float = 35.0,
) -> tuple[dict, float]:
    body_json = json.dumps(payload or {})
    py = (
        "import json, urllib.request\n"
        f"data = {body_json!r}.encode('utf-8') if {method.upper()!r} == 'POST' else None\n"
        f"req = urllib.request.Request('http://127.0.0.1:{W3_DAEMON_PORT}{path}', data=data, "
        f"headers={{'Content-Type': 'application/json', 'Connection': 'close'}}, method={method.upper()!r})\n"
        f"with urllib.request.urlopen(req, timeout={max(4.0, timeout - 2.0)}) as r:\n"
        "    print(r.read().decode('utf-8'))\n"
    )
    res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=timeout)
    if res.exit_code != 0 or not res.stdout.strip():
        raise RuntimeError(
            f"w3_gui_daemon {method} {path} failed (rc={res.exit_code}): "
            f"{(res.stderr or res.stdout).strip()[:240]}"
        )
    return json.loads(res.stdout.strip().splitlines()[-1]), res.duration_ms


class Workload3BrowserGui(BaseWorkload):
    """Workload 3: Persistent Playwright/Chromium stateful Web-GUI differential workload."""

    workload_id = WorkloadId.W3_BROWSER_GUI

    async def run_cohort_trajectory(
        self,
        trial_id: int,
        cohort: CohortRole,
        seed: int,
    ) -> tuple[list[CheckpointRecord], CohortCycleStats]:
        rng = random.Random(seed)
        records: list[CheckpointRecord] = []
        stats = CohortCycleStats()
        autopause_on = self.cohort_uses_native_autopause(cohort)
        never_timeout = cohort == CohortRole.CONTROL

        try:
            sandbox = await self.backend.create_sandbox(
                cohort=cohort,
                contract=self.contract,
                metadata={"workload": self.workload_id.value, "trial": str(trial_id)},
                autopause_on=autopause_on,
                never_timeout_preferred=never_timeout,
            )
        except Exception as exc:
            stats.failed_cycles = 1
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w3_turn_0_gui_baseline",
                    wall_timestamp=time.time(),
                    loud_error=str(exc),
                    loud_error_stage="create",
                )
            )
            return records, stats

        current_cycle_idx = 0
        try:
            from pause_bench.preflight import ensure_sandbox_dependencies

            await ensure_sandbox_dependencies(
                sandbox,
                [self.workload_id],
                auto_install=self.auto_install_deps,
                template_label=self.backend.name,
            )

            await sandbox.exec_command(f"rm -rf {W3_DIR} && mkdir -p {W3_DIR}")
            await sandbox.write_file(f"{W3_DIR}/w3_webapp.py", W3_WEBAPP_CODE)
            await sandbox.write_file(f"{W3_DIR}/w3_gui_daemon.py", W3_GUI_DAEMON_CODE)

            # Start local stateful web app (:8020) and persistent Playwright daemon (:8897)
            await sandbox.exec_command(
                f"if command -v setsid >/dev/null 2>&1; then "
                f"setsid python3 -u {W3_DIR}/w3_webapp.py </dev/null > {W3_WEB_LOG_FILE} 2>&1 & "
                f"else nohup python3 -u {W3_DIR}/w3_webapp.py </dev/null > {W3_WEB_LOG_FILE} 2>&1 & fi; "
                f"echo $! > {W3_WEB_PID_FILE}",
                cwd=W3_DIR,
            )
            await sandbox.exec_command(
                f"if command -v setsid >/dev/null 2>&1; then "
                f"setsid python3 -u {W3_DIR}/w3_gui_daemon.py </dev/null > {W3_GUI_LOG_FILE} 2>&1 & "
                f"else nohup python3 -u {W3_DIR}/w3_gui_daemon.py </dev/null > {W3_GUI_LOG_FILE} 2>&1 & fi; "
                f"echo $! > {W3_GUI_PID_FILE}",
                cwd=W3_DIR,
            )

            ready = False
            for _ in range(30):
                try:
                    hr, _ = await _call_w3_daemon(sandbox, "GET", "/health", timeout=4.0)
                    if hr.get("ok"):
                        ready = True
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.2)
            if not ready:
                log_tail = await sandbox.exec_command(
                    f"tail -n 20 {W3_GUI_LOG_FILE} || true", timeout=5.0
                )
                raise RuntimeError(
                    f"w3_gui_daemon failed to start on :8897: {log_tail.stdout.strip()[:220]}"
                )

            init_res, _ = await _call_w3_daemon(sandbox, "POST", "/init", timeout=45.0)
            gui0 = BrowserGuiObservation(**init_res["obs"])
            if not gui0.cdp_alive:
                raise RuntimeError(f"Initial Chromium launch failed: {gui0.error}")

            proc0 = await collect_process_continuity(
                sandbox,
                "w3_playwright_daemon",
                pid_file=W3_GUI_PID_FILE,
                ram_token=gui0.gui_state_digest,
                ram_counter=0,
            )
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w3_turn_0_gui_baseline",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    process=proc0,
                    browser_gui=gui0,
                    custom_digest=gui0.gui_state_digest,
                )
            )

            total_cycles = self.injector_spec.target_cycles_k
            for cycle in range(1, total_cycles + 1):
                current_cycle_idx = cycle
                outcome = await self.execute_inter_turn_gap(
                    sandbox,
                    cohort,
                    cycle,
                    rng,
                    preview_wake_port=W3_WEB_PORT,
                )
                stats.record_outcome_metadata(outcome)

                if outcome.loud_error:
                    stats.failed_cycles += 1
                    records.append(
                        CheckpointRecord(
                            trial_id=trial_id,
                            workload_id=self.workload_id,
                            cohort=cohort,
                            turn_id=cycle,
                            checkpoint_id=f"w3_turn_{cycle}_post_resume",
                            pause_cycle_index=cycle,
                            actually_paused=True,
                            wall_timestamp=time.time(),
                            loud_error=outcome.loud_error,
                            loud_error_stage=outcome.loud_error_stage,  # type: ignore[arg-type]
                            control_plane=outcome.control_plane,
                        )
                    )
                    break

                mt_ctx = await self.capture_mid_turn_start(
                    sandbox,
                    autopause_enabled=autopause_on,
                    warm_host_ip=outcome.post_resume_host_ip,
                )

                step_res, step_lat_ms = await _call_w3_daemon(
                    sandbox, "POST", "/step", payload={"cycle": cycle}, timeout=35.0
                )
                gui_obs = BrowserGuiObservation(**step_res["obs"])
                proc_obs = await collect_process_continuity(
                    sandbox,
                    "w3_playwright_daemon",
                    pid_file=W3_GUI_PID_FILE,
                    ram_token=gui_obs.gui_state_digest,
                    ram_counter=cycle if gui_obs.cdp_alive else None,
                )
                net_obs = NetworkSliceObservation(
                    pre_pause_sandbox_ip=outcome.pre_pause_ip,
                    post_resume_sandbox_ip=outcome.post_resume_ip,
                    ip_changed=bool(
                        outcome.pre_pause_ip
                        and outcome.post_resume_ip
                        and outcome.pre_pause_ip != outcome.post_resume_ip
                    ),
                    pre_pause_host_routing_ip=outcome.pre_pause_host_ip,
                    post_resume_host_routing_ip=outcome.post_resume_host_ip,
                    host_routing_ip_changed=bool(
                        outcome.pre_pause_host_ip
                        and outcome.post_resume_host_ip
                        and outcome.pre_pause_host_ip != outcome.post_resume_host_ip
                    ),
                )
                mid_turn_obs = await self.capture_mid_turn_end(
                    sandbox,
                    mt_ctx,
                    warm_step_latency_ms=step_lat_ms,
                    subsequent_step_latencies_ms=(),
                )

                if cohort != CohortRole.CONTROL and outcome.paused_executed:
                    if gui_obs.cdp_alive and not gui_obs.renderer_crashed:
                        stats.completed_cycles += 1
                    else:
                        stats.failed_cycles += 1

                records.append(
                    CheckpointRecord(
                        trial_id=trial_id,
                        workload_id=self.workload_id,
                        cohort=cohort,
                        turn_id=cycle,
                        checkpoint_id=f"w3_turn_{cycle}_post_resume",
                        pause_cycle_index=cycle,
                        actually_paused=outcome.paused_executed,
                        wall_timestamp=time.time(),
                        process=proc_obs,
                        network=net_obs,
                        control_plane=outcome.control_plane,
                        mid_turn_activity=mid_turn_obs,
                        browser_gui=gui_obs,
                        custom_digest=gui_obs.gui_state_digest,
                    )
                )

            teardown_rec = await self.finalize_and_cleanup(
                sandbox,
                cohort,
                trial_id=trial_id,
                last_turn_id=total_cycles + 1,
                last_cycle_index=stats.completed_cycles,
            )
            records.append(teardown_rec)
        except Exception as exc:
            if cohort != CohortRole.CONTROL:
                stats.failed_cycles += 1
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=current_cycle_idx or len(records),
                    checkpoint_id="unexpected_workload_exception",
                    pause_cycle_index=current_cycle_idx or 1,
                    actually_paused=True if cohort != CohortRole.CONTROL else False,
                    wall_timestamp=time.time(),
                    loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                    loud_error_stage="exec",
                )
            )
            await sandbox.kill()

        return records, stats
