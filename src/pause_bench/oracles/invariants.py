"""False-positive-proof state invariant probes executed inside and outside sandboxes."""

from __future__ import annotations

import asyncio
import json
import re
import shlex
import time
from typing import Sequence

from pause_bench.backends.base import SandboxInstance
from pause_bench.contract.tracker import (
    compute_post_resume_probe_offsets,
    compute_settled_clock_offset,
)
from pause_bench.models import (
    ClockTlsObservation,
    ContractSpec,
    GitWorkspaceObservation,
    NetworkProbePoint,
    NetworkSliceObservation,
    ProcessContinuityObservation,
    SQLiteObservation,
    StreamObservation,
)

_SEQ_RE = re.compile(r"\bSEQ=(\d+)\b")


async def collect_sqlite_observation(
    sandbox: SandboxInstance, db_path: str
) -> SQLiteObservation:
    """Inspect SQLite via PRAGMA integrity_check + canonical logical JSON hash (never raw .db bytes)."""
    qdb = repr(db_path)
    py = (
        "import hashlib, json, sqlite3, sys\n"
        f"conn = sqlite3.connect({qdb})\n"
        "cur = conn.cursor()\n"
        "ic_rows = [r[0] for r in cur.execute('PRAGMA integrity_check').fetchall()]\n"
        "ic_ok = (ic_rows == ['ok'])\n"
        "tables = [r[0] for r in cur.execute("
        "\"SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name\""
        ").fetchall()]\n"
        "logical = {}\n"
        "counts = {}\n"
        "for t in tables:\n"
        "    cols = [c[1] for c in cur.execute(f'PRAGMA table_info(\"{t}\")').fetchall()]\n"
        "    rows = cur.execute(f'SELECT * FROM \"{t}\"').fetchall()\n"
        "    norm_rows = sorted([json.dumps(list(r), sort_keys=True, ensure_ascii=False) for r in rows])\n"
        "    logical[t] = {'columns': cols, 'rows': norm_rows}\n"
        "    counts[t] = len(norm_rows)\n"
        "conn.close()\n"
        "canonical = json.dumps(logical, sort_keys=True, separators=(',', ':')).encode('utf-8')\n"
        "print(json.dumps({"
        "'integrity_ok': ic_ok, "
        "'integrity_raw': ';'.join(ic_rows), "
        "'logical_sha256': hashlib.sha256(canonical).hexdigest(), "
        "'table_row_counts': counts"
        "}))\n"
    )
    res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=20.0)
    if res.exit_code != 0:
        return SQLiteObservation(
            db_path=db_path,
            integrity_ok=False,
            integrity_raw=f"exec_error:{res.stderr.strip()[:160]}",
            logical_sha256="ERROR",
        )
    data = json.loads(res.stdout.strip().splitlines()[-1])
    return SQLiteObservation(
        db_path=db_path,
        integrity_ok=bool(data["integrity_ok"]),
        integrity_raw=str(data["integrity_raw"]),
        logical_sha256=str(data["logical_sha256"]),
        table_row_counts=dict(data.get("table_row_counts") or {}),
    )


async def collect_git_workspace_observation(
    sandbox: SandboxInstance,
    repo_path: str,
    *,
    run_pytest: bool = True,
) -> GitWorkspaceObservation:
    """Collect timestamp-free workspace file manifest, git status/fsck, and pytest counts."""
    qrepo = repr(repo_path)
    py = (
        "import hashlib, json, os, pathlib, re, subprocess\n"
        f"root = pathlib.Path({qrepo})\n"
        "skip_dirs = {'.git', '__pycache__', '.pytest_cache', '.venv'}\n"
        "skip_suffixes = ('.db', '.db-wal', '.db-shm', '.sqlite', '.sqlite-wal', '.sqlite-shm', '.log', '.pid')\n"
        "file_hashes = {}\n"
        "for dirpath, dirnames, filenames in os.walk(root):\n"
        "    dirnames[:] = sorted([d for d in dirnames if d not in skip_dirs])\n"
        "    for fn in sorted(filenames):\n"
        "        if fn.endswith(skip_suffixes):\n"
        "            continue\n"
        "        p = pathlib.Path(dirpath) / fn\n"
        "        rel = p.relative_to(root).as_posix()\n"
        "        file_hashes[rel] = hashlib.sha256(p.read_bytes()).hexdigest()\n"
        "manifest = json.dumps(file_hashes, sort_keys=True, separators=(',', ':')).encode('utf-8')\n"
        "tree_sha = hashlib.sha256(manifest).hexdigest()\n"
        "st = subprocess.run(['git', 'status', '--porcelain'], cwd=root, capture_output=True, text=True)\n"
        "fsck = subprocess.run(['git', 'fsck', '--no-dangling'], cwd=root, capture_output=True, text=True)\n"
        "passed = failed = errors = 0\n"
        f"if {bool(run_pytest)!r}:\n"
        "    pt = subprocess.run(['python3', '-m', 'pytest', '-q', '--tb=no'], cwd=root, capture_output=True, text=True)\n"
        "    txt = pt.stdout + '\\n' + pt.stderr\n"
        "    m_p = re.search(r'(\\d+)\\s+passed', txt)\n"
        "    m_f = re.search(r'(\\d+)\\s+failed', txt)\n"
        "    m_e = re.search(r'(\\d+)\\s+error', txt)\n"
        "    passed = int(m_p.group(1)) if m_p else 0\n"
        "    failed = int(m_f.group(1)) if m_f else (1 if pt.returncode not in (0, 5) and not m_p else 0)\n"
        "    errors = int(m_e.group(1)) if m_e else 0\n"
        "porcelain = st.stdout.strip()\n"
        "print(json.dumps({"
        "'file_tree_sha256': tree_sha, "
        "'file_hashes': file_hashes, "
        "'git_status_clean': (porcelain == ''), "
        "'git_status_porcelain': porcelain, "
        "'git_fsck_ok': (fsck.returncode == 0), "
        "'pytest_passed': passed, "
        "'pytest_failed': failed, "
        "'pytest_errors': errors"
        "}))\n"
    )
    res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=45.0)
    if res.exit_code != 0:
        return GitWorkspaceObservation(
            repo_path=repo_path,
            file_tree_sha256="ERROR",
            git_status_clean=False,
            git_status_porcelain=f"exec_error:{res.stderr.strip()[:160]}",
            git_fsck_ok=False,
        )
    data = json.loads(res.stdout.strip().splitlines()[-1])
    return GitWorkspaceObservation(
        repo_path=repo_path,
        file_tree_sha256=data["file_tree_sha256"],
        file_hashes=data.get("file_hashes") or {},
        git_status_clean=bool(data["git_status_clean"]),
        git_status_porcelain=str(data["git_status_porcelain"]),
        git_fsck_ok=bool(data["git_fsck_ok"]),
        pytest_passed=int(data["pytest_passed"]),
        pytest_failed=int(data["pytest_failed"]),
        pytest_errors=int(data["pytest_errors"]),
    )


def evaluate_stream_lines(
    stream_name: str,
    lines: Sequence[str],
    *,
    expect_advancing_after_resume: bool = False,
    is_reconnected_subscriber: bool = False,
    stream_error: str | None = None,
) -> StreamObservation:
    """Evaluate structural stdout invariants without comparing absolute SEQ values across cohorts."""
    seqs: list[int] = []
    garbled = 0
    for line in lines:
        s = line.strip()
        if not s:
            continue
        if "SEQ=" in s:
            m = _SEQ_RE.search(s)
            if m:
                seqs.append(int(m.group(1)))
            else:
                garbled += 1

    contiguous = True
    for i in range(1, len(seqs)):
        if seqs[i] != seqs[i - 1] + 1:
            contiguous = False
            break

    advancing = True
    if expect_advancing_after_resume:
        advancing = len(seqs) >= 2 and seqs[-1] > seqs[0]

    reconnect_ok = True
    if is_reconnected_subscriber:
        reconnect_ok = len(seqs) >= 2 and seqs[-1] > seqs[0] and stream_error is None

    return StreamObservation(
        stream_name=stream_name,
        observed_seqs=seqs,
        garbled_lines=garbled,
        contiguous_monotonic=contiguous and garbled == 0,
        advancing_after_resume=advancing,
        reconnect_readable=reconnect_ok,
        error=stream_error,
    )


async def collect_process_continuity(
    sandbox: SandboxInstance,
    daemon_name: str,
    *,
    pid_file: str,
    ram_token: str | None = None,
    ram_counter: int | None = None,
) -> ProcessContinuityObservation:
    """Read PID, /proc/<pid>/stat starttime ticks, and brief CPU % inside the guest."""
    qpid = repr(pid_file)
    py = (
        "import json, os, pathlib, time\n"
        f"pf = pathlib.Path({qpid})\n"
        "if not pf.exists():\n"
        "    print(json.dumps({'alive': False})); raise SystemExit(0)\n"
        "pid = int(pf.read_text().strip())\n"
        "stat_p = pathlib.Path(f'/proc/{pid}/stat')\n"
        "if not stat_p.exists():\n"
        "    print(json.dumps({'alive': False, 'pid': pid})); raise SystemExit(0)\n"
        "def read_proc(p):\n"
        "    txt = p.read_text()\n"
        "    rparen = txt.rfind(')')\n"
        "    fields = txt[rparen+2:].split()\n"
        "    utime = int(fields[11]); stime = int(fields[12]); start = int(fields[19])\n"
        "    return utime + stime, start\n"
        "hz = os.sysconf(os.sysconf_names['SC_CLK_TCK'])\n"
        "c0, start_ticks = read_proc(stat_p)\n"
        "t0 = time.monotonic()\n"
        "time.sleep(0.25)\n"
        "c1, _ = read_proc(stat_p)\n"
        "dt = max(0.05, time.monotonic() - t0)\n"
        "cpu_pct = ((c1 - c0) / float(hz)) / dt * 100.0\n"
        "print(json.dumps({'alive': True, 'pid': pid, 'starttime': start_ticks, 'cpu_pct': round(cpu_pct, 2)}))\n"
    )
    res = await sandbox.exec_command(f"python3 -c {shlex.quote(py)}", timeout=15.0)
    if res.exit_code != 0 or not res.stdout.strip():
        return ProcessContinuityObservation(daemon_name=daemon_name, alive=False)
    data = json.loads(res.stdout.strip().splitlines()[-1])
    return ProcessContinuityObservation(
        daemon_name=daemon_name,
        alive=bool(data.get("alive", False)),
        pid=data.get("pid"),
        proc_starttime_ticks=data.get("starttime"),
        ram_state_token=ram_token,
        ram_counter=ram_counter,
        cpu_busy_pct_idle=data.get("cpu_pct"),
    )


async def collect_clock_and_tls_observation(
    sandbox: SandboxInstance,
    contract: ContractSpec,
    *,
    autopause_active: bool,
    measure_settled: bool = True,
    tls_check_url: str | None = "https://pypi.org/simple/",
) -> ClockTlsObservation:
    """Measure +0s clock skew, timer sleep fidelity, real HTTPS/TLS handshake, and settled skew."""
    sleep_target = min(1.0, max(0.25, round(contract.idle_window_t_seconds * 0.25, 2)))
    py0 = (
        "import json, time\n"
        "g_now = time.time()\n"
        "m0 = time.monotonic()\n"
        f"time.sleep({sleep_target})\n"
        "sleep_actual = time.monotonic() - m0\n"
        "print(json.dumps({'guest_now': g_now, 'sleep_actual': round(sleep_actual, 4)}))\n"
    )
    h_send = time.time()
    try:
        res0 = await sandbox.exec_command(f"python3 -c {shlex.quote(py0)}", timeout=15.0)
    except asyncio.TimeoutError:
        return ClockTlsObservation(
            skew_at_0s_seconds=None,
            timer_sleep_target_seconds=sleep_target,
            timer_sleep_actual_seconds=999.0,  # Timer hung (e.g., Firecracker #4099)
        )

    if res0.exit_code != 0 or not res0.stdout.strip():
        return ClockTlsObservation(timer_sleep_target_seconds=sleep_target)

    data0 = json.loads(res0.stdout.strip().splitlines()[-1])
    rtt_half = max(0.0, (res0.duration_ms / 1000.0 - float(data0["sleep_actual"])) / 2.0)
    host_ref0 = h_send + min(2.0, rtt_half)
    skew0 = abs(float(data0["guest_now"]) - host_ref0)

    tls_attempted = bool(tls_check_url)
    tls_ok: bool | None = None
    tls_err: str | None = None
    if tls_check_url:
        py_tls = (
            "import json, ssl, urllib.request\n"
            "try:\n"
            "    ctx = ssl.create_default_context()\n"
            f"    req = urllib.request.Request({tls_check_url!r}, method='HEAD')\n"
            "    with urllib.request.urlopen(req, timeout=6.0, context=ctx) as r:\n"
            "        print(json.dumps({'ok': (r.status < 500), 'err': None}))\n"
            "except Exception as e:\n"
            "    print(json.dumps({'ok': False, 'err': str(e)[:180]}))\n"
        )
        res_tls = await sandbox.exec_command(
            f"python3 -c {shlex.quote(py_tls)}", timeout=12.0
        )
        if res_tls.exit_code == 0 and res_tls.stdout.strip():
            dtls = json.loads(res_tls.stdout.strip().splitlines()[-1])
            tls_ok = bool(dtls.get("ok"))
            tls_err = dtls.get("err")

    skew_settled: float | None = None
    settled_off: float | None = None
    if measure_settled:
        settled_off = compute_settled_clock_offset(contract, autopause_active)
        await asyncio.sleep(settled_off)
        hs1 = time.time()
        res1 = await sandbox.exec_command(
            "python3 -c 'import time; print(time.time())'", timeout=10.0
        )
        hr1 = time.time()
        if res1.exit_code == 0 and res1.stdout.strip():
            g1 = float(res1.stdout.strip().splitlines()[-1])
            skew_settled = abs(g1 - ((hs1 + hr1) / 2.0))

    return ClockTlsObservation(
        skew_at_0s_seconds=round(skew0, 4),
        skew_settled_seconds=round(skew_settled, 4) if skew_settled is not None else None,
        settled_offset_seconds=settled_off,
        timer_sleep_target_seconds=sleep_target,
        timer_sleep_actual_seconds=float(data0["sleep_actual"]),
        tls_check_attempted=tls_attempted,
        tls_check_ok=tls_ok,
        tls_error=tls_err,
    )


async def collect_time_sliced_network_observation(
    sandbox: SandboxInstance,
    contract: ContractSpec,
    *,
    autopause_active: bool,
    pre_pause_ip: str | None,
    post_resume_ip: str | None,
    pre_pause_host_ip: str | None = None,
    post_resume_host_ip: str | None = None,
    inbound_port: int | None = None,
    inbound_path: str = "/health",
    check_outbound_url: str | None = None,
) -> NetworkSliceObservation:
    """Run post-resume reachability probes at T-clamped offsets (+0s..+70s capped <= ratio*T)."""
    offsets = compute_post_resume_probe_offsets(contract, autopause_active)
    start_m = time.monotonic()
    probes: list[NetworkProbePoint] = []

    for off in offsets:
        elapsed = time.monotonic() - start_m
        if off > elapsed:
            await asyncio.sleep(off - elapsed)

        in_ok: bool | None = None
        in_status: int | None = None
        in_lat: float | None = None
        if inbound_port is not None:
            try:
                resp = await sandbox.http_request(
                    "GET", inbound_port, inbound_path, timeout=5.0
                )
                in_status = resp.status_code
                in_ok = 200 <= resp.status_code < 300
                in_lat = round(resp.latency_ms, 2)
            except Exception:
                in_ok = False
                in_status = 0

        out_ok: bool | None = None
        out_err: str | None = None
        if check_outbound_url:
            py_out = (
                "import urllib.request; "
                f"r = urllib.request.urlopen({check_outbound_url!r}, timeout=5); "
                "print(r.status)"
            )
            r_out = await sandbox.exec_command(
                f"python3 -c {shlex.quote(py_out)}",
                timeout=8.0,
            )
            out_ok = r_out.exit_code == 0
            if not out_ok:
                out_err = (r_out.stderr or r_out.stdout).strip()[:150]

        probes.append(
            NetworkProbePoint(
                offset_seconds=off,
                inbound_ok=in_ok,
                inbound_status=in_status,
                inbound_latency_ms=in_lat,
                outbound_ok=out_ok,
                outbound_error=out_err,
            )
        )

    ip_changed = bool(
        pre_pause_ip and post_resume_ip and pre_pause_ip != post_resume_ip
    )
    host_ip_changed = bool(
        pre_pause_host_ip
        and post_resume_host_ip
        and pre_pause_host_ip != post_resume_host_ip
    )
    return NetworkSliceObservation(
        pre_pause_sandbox_ip=pre_pause_ip,
        post_resume_sandbox_ip=post_resume_ip,
        ip_changed=ip_changed,
        pre_pause_host_routing_ip=pre_pause_host_ip,
        post_resume_host_routing_ip=post_resume_host_ip,
        host_routing_ip_changed=host_ip_changed,
        probes=probes,
    )
