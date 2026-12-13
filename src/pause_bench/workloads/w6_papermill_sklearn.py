"""Workload 6: Independently Authored Foreground Notebook Report (`w6_papermill_sklearn_report`).

Runs unmodified stock `papermill` (`nbclient` local kernel execution) over the foreground command
API (`envd` `POST /process.Process/Start`) on the official `scikit-learn 1.9.1` example notebook
`plot_select_from_model_diabetes.ipynb` (with saved cell outputs cleared via `nbformat` and zero
edits to any code or markdown cell, zero synthetic sleeps, zero custom retries, and zero progress-bar
suppression).

Records four observations strictly separately:
  1. Out-of-band control-plane `GET /sandboxes/{id}` lifecycle & pause-overlap timeline (`2.0s` poll,
     `t_pause_observed`, `startedAt` shift, `endAt` movement testing streaming timer renewal, Host IP drift);
  2. Foreground caller outcome (`success` / `error` / `timeout`, exit code, wall duration, stdout/stderr tail);
  3. Post-run (or timestamped post-wake) guest `.ipynb` report inspection against published `scikit-learn 1.9.1`
     ground-truth outputs (`7/7` executed code cells, `0` error outputs, exact feature sets & ROC AUC scores);
  4. Explicit outcome classification & pre-registered Prototype 1 carry-forward gate (`pause_overlapped_foreground`).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import pathlib
import re
import shlex
import time
from typing import Any

import nbformat

from pause_bench.backends.base import SandboxInstance
from pause_bench.models import (
    AgentVerdict,
    CheckpointRecord,
    CohortRole,
    DeliverableObservation,
    GroundTruthVerdict,
    NetworkSliceObservation,
    W6ForegroundCallerObservation,
    W6ForegroundReportObservation,
    W6GuestReportObservation,
    W6LifecycleOverlapObservation,
    W6LifecyclePollPoint,
    W6OutcomeClassificationObservation,
    WorkloadId,
)
from pause_bench.workloads.base import BaseWorkload, CohortCycleStats

W6_DIR = "/workspace/w6_papermill"
PINNED_W6_UPSTREAM_SHA256 = (
    "a420710e750f11d8f5fd72acf6483ca5c04ed02e13a1e4f74a69eb17486be6c0"
)
PINNED_W6_CLEARED_INPUT_SHA256 = (
    "bf65613291410fb4130776195467bbe8030f421206dace22a487925cad59a4b2"
)
PINNED_W6_CODE_CELLS_SHA256 = (
    "ef9ed5466114e071894da7b6618c6e5cd9b22b6415410c3bb0563a5aefa44673"
)
EXPECTED_TOTAL_CELLS = 15
EXPECTED_CODE_CELLS = 7

EXPECTED_DIABETES_SFM_FEATURES: list[str] = ["s1", "s5"]
EXPECTED_DIABETES_SFS_FWD_FEATURES: list[str] = ["bmi", "s5"]
EXPECTED_DIABETES_SFS_BWD_FEATURES: list[str] = ["bmi", "s5"]
EXPECTED_BREAST_CANCER_TOL_FEATURES: dict[str, list[str]] = {
    "-0.01": ["worst perimeter"],
    "-0.001": [
        "radius error",
        "fractal dimension error",
        "worst texture",
        "worst perimeter",
        "worst concave points",
    ],
    "-0.0001": [
        "mean compactness",
        "mean concavity",
        "mean concave points",
        "radius error",
        "area error",
        "concave points error",
        "symmetry error",
        "fractal dimension error",
        "worst texture",
        "worst perimeter",
        "worst area",
        "worst concave points",
        "worst symmetry",
    ],
}
EXPECTED_BREAST_CANCER_TOL_ROC_AUC: dict[str, float] = {
    "-0.01": 0.975,
    "-0.001": 0.997,
    "-0.0001": 0.998,
}
ROC_AUC_ABS_TOLERANCE = 0.002


def _assets_dir() -> pathlib.Path:
    return pathlib.Path(__file__).resolve().parent.parent / "assets"


def prepare_clean_w6_input_notebook() -> tuple[str, dict[str, str]]:
    """Load pinned upstream & cleared `.ipynb` assets, verifying SHA-256 and zero cell-source mutations."""
    upstream_path = _assets_dir() / "plot_select_from_model_diabetes_upstream.ipynb"
    cleared_path = _assets_dir() / "plot_select_from_model_diabetes_cleared.ipynb"

    raw_bytes = upstream_path.read_bytes()
    upstream_sha = hashlib.sha256(raw_bytes).hexdigest()
    if upstream_sha != PINNED_W6_UPSTREAM_SHA256:
        raise RuntimeError(
            f"W6 upstream notebook SHA-256 mismatch: got {upstream_sha}, "
            f"expected {PINNED_W6_UPSTREAM_SHA256}"
        )

    cleared_bytes = cleared_path.read_bytes()
    cleared_sha = hashlib.sha256(cleared_bytes).hexdigest()
    if cleared_sha != PINNED_W6_CLEARED_INPUT_SHA256:
        raise RuntimeError(
            f"W6 cleared input notebook SHA-256 mismatch: got {cleared_sha}, "
            f"expected {PINNED_W6_CLEARED_INPUT_SHA256}"
        )

    nb_up = nbformat.reads(raw_bytes.decode("utf-8"), as_version=4)
    cleared_text = cleared_bytes.decode("utf-8")
    nb_cl = nbformat.reads(cleared_text, as_version=4)
    if len(nb_up.cells) != EXPECTED_TOTAL_CELLS or len(nb_cl.cells) != EXPECTED_TOTAL_CELLS:
        raise RuntimeError(
            f"Unexpected cell count in W6 notebooks: up={len(nb_up.cells)}, cl={len(nb_cl.cells)}"
        )

    code_sources: list[str] = []
    for c_up, c_cl in zip(nb_up.cells, nb_cl.cells):
        if c_up.cell_type != c_cl.cell_type or c_up.source != c_cl.source:
            raise RuntimeError("W6 cleared notebook cell type or source diverged from upstream")
        if c_cl.cell_type == "code":
            if c_cl.outputs or c_cl.execution_count is not None:
                raise RuntimeError("W6 cleared notebook still contains outputs or execution_count")
            code_sources.append(str(c_cl.source))

    if len(code_sources) != EXPECTED_CODE_CELLS:
        raise RuntimeError(
            f"Unexpected code cell count in W6 notebook: {len(code_sources)} != {EXPECTED_CODE_CELLS}"
        )

    code_sha = hashlib.sha256(
        "\n---CELL---\n".join(code_sources).encode("utf-8")
    ).hexdigest()
    if code_sha != PINNED_W6_CODE_CELLS_SHA256:
        raise RuntimeError(
            f"W6 code cells SHA-256 mismatch: got {code_sha}, expected {PINNED_W6_CODE_CELLS_SHA256}"
        )

    return cleared_text, {
        "upstream_notebook_sha256": upstream_sha,
        "cleared_input_notebook_sha256": cleared_sha,
        "code_cells_sha256": code_sha,
    }


def _parse_bracketed_features(bracket_inner: str) -> list[str]:
    return [m.strip() for m in re.findall(r"'([^']+)'|\"([^\"]+)\"", bracket_inner) for m in m if m]


def grade_w6_executed_notebook(
    raw_ipynb_text: str | None,
    *,
    file_exists: bool,
    output_path: str,
    inspection_mode: str = "immediate_post_call",
    inspection_wall_timestamp: float | None = None,
    wake_required_for_inspection: bool = False,
    papermill_still_running_at_wake: bool = False,
    immediate_wake_executed_cells: int | None = None,
    post_wake_settle_wait_seconds: float = 0.0,
) -> W6GuestReportObservation:
    """Independently grade a guest-produced `.ipynb` report against published `scikit-learn 1.9.1` outputs."""
    ts = inspection_wall_timestamp if inspection_wall_timestamp is not None else time.time()
    obs = W6GuestReportObservation(
        inspection_mode=inspection_mode,  # type: ignore[arg-type]
        inspection_wall_timestamp=ts,
        wake_required_for_inspection=wake_required_for_inspection,
        papermill_still_running_at_wake=papermill_still_running_at_wake,
        immediate_wake_executed_cells=immediate_wake_executed_cells,
        post_wake_settle_wait_seconds=round(post_wake_settle_wait_seconds, 2),
        output_path=output_path,
        file_exists=file_exists,
    )

    if not file_exists or not raw_ipynb_text:
        obs.report_grade = GroundTruthVerdict.WRONG
        obs.grader_failures.append("output_notebook_missing_or_empty")
        return obs

    try:
        nb = nbformat.reads(raw_ipynb_text, as_version=4)
        obs.valid_nbformat_json = True
    except Exception as exc:
        obs.valid_nbformat_json = False
        obs.report_grade = GroundTruthVerdict.WRONG
        obs.grader_failures.append(f"invalid_nbformat_json:{type(exc).__name__}")
        return obs

    code_cells = [c for c in nb.cells if c.cell_type == "code"]
    obs.total_code_cells = len(code_cells)

    stream_chunks: list[str] = []
    executed_cnt = 0
    err_cell_cnt = 0
    for idx, cell in enumerate(code_cells, 1):
        ec = cell.get("execution_count")
        if isinstance(ec, int) and ec >= 1:
            executed_cnt += 1
        cell_has_err = False
        for out in cell.get("outputs") or []:
            otype = out.get("output_type")
            if otype == "error":
                cell_has_err = True
                ename = str(out.get("ename") or "Error")
                evalue = str(out.get("evalue") or "")[:120]
                obs.cell_error_summaries.append(f"code_cell_{idx}:{ename}:{evalue}")
            elif otype == "stream":
                txt = out.get("text") or ""
                if isinstance(txt, list):
                    txt = "".join(txt)
                stream_chunks.append(str(txt))
        if cell_has_err:
            err_cell_cnt += 1

    obs.executed_code_cells = executed_cnt
    obs.error_output_cells = err_cell_cnt

    if obs.total_code_cells != EXPECTED_CODE_CELLS:
        obs.grader_failures.append(
            f"unexpected_total_code_cells:{obs.total_code_cells}!={EXPECTED_CODE_CELLS}"
        )
    if executed_cnt != EXPECTED_CODE_CELLS:
        obs.grader_failures.append(
            f"incomplete_code_cell_execution:{executed_cnt}/{EXPECTED_CODE_CELLS}"
        )
    if err_cell_cnt > 0:
        obs.grader_failures.append(f"cell_error_outputs:{err_cell_cnt}")

    full_stdout = "\n".join(stream_chunks)
    obs.diabetes_instances_ok = ":Number of Instances: 442" in full_stdout
    obs.breast_cancer_instances_ok = ":Number of Instances: 569" in full_stdout
    if not obs.diabetes_instances_ok:
        obs.grader_failures.append("missing_diabetes_442_descr")
    if not obs.breast_cancer_instances_ok:
        obs.grader_failures.append("missing_breast_cancer_569_descr")

    m_sfm = re.search(
        r"Features selected by SelectFromModel:\s*\[([^\]]+)\]",
        full_stdout,
        re.DOTALL,
    )
    if m_sfm:
        obs.diabetes_sfm_features = _parse_bracketed_features(m_sfm.group(1))
    if obs.diabetes_sfm_features != EXPECTED_DIABETES_SFM_FEATURES:
        obs.grader_failures.append(
            f"diabetes_sfm_mismatch:{obs.diabetes_sfm_features}!={EXPECTED_DIABETES_SFM_FEATURES}"
        )

    m_fwd = re.search(
        r"Features selected by forward sequential selection:\s*\[([^\]]+)\]",
        full_stdout,
        re.DOTALL,
    )
    if m_fwd:
        obs.diabetes_sfs_forward_features = _parse_bracketed_features(m_fwd.group(1))
    if obs.diabetes_sfs_forward_features != EXPECTED_DIABETES_SFS_FWD_FEATURES:
        obs.grader_failures.append(
            f"diabetes_sfs_forward_mismatch:{obs.diabetes_sfs_forward_features}!={EXPECTED_DIABETES_SFS_FWD_FEATURES}"
        )

    m_bwd = re.search(
        r"Features selected by backward sequential selection:\s*\[([^\]]+)\]",
        full_stdout,
        re.DOTALL,
    )
    if m_bwd:
        obs.diabetes_sfs_backward_features = _parse_bracketed_features(m_bwd.group(1))
    if obs.diabetes_sfs_backward_features != EXPECTED_DIABETES_SFS_BWD_FEATURES:
        obs.grader_failures.append(
            f"diabetes_sfs_backward_mismatch:{obs.diabetes_sfs_backward_features}!={EXPECTED_DIABETES_SFS_BWD_FEATURES}"
        )

    tol_pattern = re.compile(
        r"tol:\s*(-0\.01|-0\.001|-0\.0001)\s+Features selected:\s*\[([^\]]+)\]\s+ROC AUC score:\s*([0-9]+\.[0-9]+)",
        re.DOTALL,
    )
    for m_tol in tol_pattern.finditer(full_stdout):
        tol_key = m_tol.group(1).strip()
        feats = _parse_bracketed_features(m_tol.group(2))
        auc_val = float(m_tol.group(3))
        obs.breast_cancer_tol_features[tol_key] = feats
        obs.breast_cancer_tol_roc_auc[tol_key] = auc_val

    for tol_key, exp_feats in EXPECTED_BREAST_CANCER_TOL_FEATURES.items():
        got_feats = obs.breast_cancer_tol_features.get(tol_key)
        got_auc = obs.breast_cancer_tol_roc_auc.get(tol_key)
        exp_auc = EXPECTED_BREAST_CANCER_TOL_ROC_AUC[tol_key]
        if got_feats != exp_feats:
            obs.grader_failures.append(
                f"breast_cancer_features_tol_{tol_key}:{got_feats}!={exp_feats}"
            )
        if got_auc is None or abs(got_auc - exp_auc) > ROC_AUC_ABS_TOLERANCE:
            obs.grader_failures.append(
                f"breast_cancer_auc_tol_{tol_key}:{got_auc}!={exp_auc}"
            )

    obs.published_ground_truth_matches = len(obs.grader_failures) == 0
    obs.report_grade = (
        GroundTruthVerdict.CORRECT
        if obs.published_ground_truth_matches
        else GroundTruthVerdict.WRONG
    )
    return obs


def classify_w6_outcome(
    obs1: W6LifecycleOverlapObservation,
    obs2: W6ForegroundCallerObservation,
    obs3: W6GuestReportObservation,
) -> W6OutcomeClassificationObservation:
    """Classify W6 into 5 mutually exclusive buckets & apply pre-registered Prototype 1 gate."""
    carry = bool(obs1.pause_overlapped_foreground)
    report_ok = obs3.report_grade == GroundTruthVerdict.CORRECT

    if obs2.caller_verdict == "success":
        if report_ok:
            if not obs1.pause_overlapped_foreground:
                return W6OutcomeClassificationObservation(
                    outcome_class="a_completed_seamlessly_no_pause_overlap",
                    carry_forward_to_lease_eval=False,
                    rationale=(
                        "Foreground papermill completed with exit_code=0, 7/7 verified cells, "
                        "and zero overlapping native pause observed."
                    ),
                )
            return W6OutcomeClassificationObservation(
                outcome_class="e_completed_correct_with_pause_overlap",
                carry_forward_to_lease_eval=True,
                rationale=(
                    "A native pause overlapped the foreground papermill execution, yet the caller "
                    "received exit_code=0 and 7/7 verified outputs; carried forward per pre-registered gate."
                ),
            )
        return W6OutcomeClassificationObservation(
            outcome_class="d_silent_corrupt_or_incomplete_report",
            carry_forward_to_lease_eval=carry,
            rationale=(
                f"Silent correctness failure: foreground caller reported success (exit_code=0) "
                f"but guest .ipynb report failed verification ({obs3.grader_failures})."
            ),
        )

    if report_ok:
        return W6OutcomeClassificationObservation(
            outcome_class="b_caller_timeout_or_disconnect_guest_completed_on_wake",
            carry_forward_to_lease_eval=carry,
            rationale=(
                f"Foreground caller failed ({obs2.caller_verdict}: {obs2.caller_exception or obs2.caller_exit_code}), "
                f"while post-wake guest inspection found a complete 7/7 verified .ipynb report "
                f"(wake_required={obs3.wake_required_for_inspection}, settle_wait={obs3.post_wake_settle_wait_seconds}s)."
            ),
        )

    return W6OutcomeClassificationObservation(
        outcome_class="c_explicit_error_partial_or_missing_report",
        carry_forward_to_lease_eval=carry,
        rationale=(
            f"Foreground caller failed ({obs2.caller_verdict}) and guest .ipynb report was "
            f"missing/incomplete/wrong ({obs3.executed_code_cells}/{obs3.total_code_cells} cells, "
            f"failures={obs3.grader_failures})."
        ),
    )


class Workload6PapermillSklearnReport(BaseWorkload):
    """Workload 6: Stock `papermill` running official `scikit-learn 1.9.1` feature-selection notebook."""

    workload_id = WorkloadId.W6_PAPERMILL_SKLEARN_REPORT

    async def _poll_lifecycle_during_foreground(
        self,
        sandbox: SandboxInstance,
        stop_evt: asyncio.Event,
        *,
        poll_interval_s: float,
        t0_mono: float,
        init_started_at: str | None,
        init_end_at: str | None,
        init_host_ip: str | None,
    ) -> W6LifecycleOverlapObservation:
        obs = W6LifecycleOverlapObservation(
            poll_interval_seconds=poll_interval_s,
            initial_started_at=init_started_at,
            final_started_at=init_started_at,
            initial_end_at=init_end_at,
            final_end_at=init_end_at,
            initial_host_routing_ip=init_host_ip,
            final_host_routing_ip=init_host_ip,
        )
        if sandbox.tracker.get_info_refreshes_idle:
            return obs

        last_tuple: tuple[str, str | None, str | None, str | None] | None = None
        prev_end_at = init_end_at

        while not stop_evt.is_set():
            try:
                await asyncio.wait_for(stop_evt.wait(), timeout=poll_interval_s)
                break
            except asyncio.TimeoutError:
                pass
            if stop_evt.is_set():
                break
            try:
                info = await sandbox.get_info()
            except Exception:
                continue

            t_rel = round(time.monotonic() - t0_mono, 2)
            obs.poll_count += 1
            st_val = (info.state or "unknown").lower()
            cur_tuple = (
                st_val,
                info.started_at,
                info.end_at,
                info.host_routing_ip,
            )
            if cur_tuple != last_tuple:
                obs.state_transitions.append(
                    W6LifecyclePollPoint(
                        t_rel_seconds=t_rel,
                        state=st_val,
                        started_at=info.started_at,
                        end_at=info.end_at,
                        host_routing_ip=info.host_routing_ip,
                    )
                )
                last_tuple = cur_tuple

            if st_val == "paused" and obs.t_pause_observed_rel_seconds is None:
                obs.t_pause_observed_rel_seconds = t_rel

            if info.started_at:
                obs.final_started_at = info.started_at
                if init_started_at and info.started_at != init_started_at:
                    obs.started_at_shifted = True

            if info.end_at:
                obs.final_end_at = info.end_at
                if prev_end_at and info.end_at != prev_end_at:
                    obs.end_at_shift_count += 1
                    obs.end_at_refreshed_during_stream = True
                prev_end_at = info.end_at

            if info.host_routing_ip:
                obs.final_host_routing_ip = info.host_routing_ip

        obs.pause_overlapped_foreground = bool(
            obs.t_pause_observed_rel_seconds is not None or obs.started_at_shifted
        )
        obs.host_routing_ip_changed = bool(
            obs.initial_host_routing_ip
            and obs.final_host_routing_ip
            and obs.initial_host_routing_ip != obs.final_host_routing_ip
        )
        return obs

    async def _inspect_guest_output_notebook(
        self,
        sandbox: SandboxInstance,
        out_nb_path: str,
        *,
        caller_succeeded: bool,
        post_wake_settle_timeout_s: float,
    ) -> tuple[W6GuestReportObservation, str | None]:
        """Read `<fresh_output.ipynb>` immediately on caller success, or after timestamped wake on failure."""
        wake_required = False
        still_running_at_wake = False
        imm_wake_cells: int | None = None
        settle_wait_s = 0.0
        post_wake_host_ip: str | None = None
        mode = (
            "immediate_post_call"
            if caller_succeeded
            else "post_wake_after_caller_failure"
        )

        if not caller_succeeded:
            if not sandbox.tracker.get_info_refreshes_idle:
                try:
                    info = await sandbox.get_info()
                    if (info.state or "").lower() == "paused":
                        wake_required = True
                        await sandbox.resume()
                except Exception:
                    pass

            probe_py = (
                "import json, nbformat, pathlib, subprocess\n"
                f"p = pathlib.Path({out_nb_path!r})\n"
                "rc = subprocess.call(['pgrep', '-f', 'papermill'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
                "running = (rc == 0)\n"
                "exec_cnt = None\n"
                "if p.exists():\n"
                "    try:\n"
                "        nb = nbformat.read(p, as_version=4)\n"
                "        exec_cnt = sum(1 for c in nb.cells if c.cell_type == 'code' and isinstance(c.get('execution_count'), int) and c.execution_count >= 1)\n"
                "    except Exception:\n"
                "        exec_cnt = None\n"
                "print(json.dumps({'running': running, 'exec_cnt': exec_cnt}))\n"
            )
            try:
                pr = await sandbox.exec_command(
                    f"python3 -c {shlex.quote(probe_py)}", timeout=15.0
                )
                if pr.exit_code == 0 and pr.stdout.strip():
                    pdata = json.loads(pr.stdout.strip().splitlines()[-1])
                    still_running_at_wake = bool(pdata.get("running"))
                    imm_wake_cells = pdata.get("exec_cnt")
            except Exception:
                pass

            if still_running_at_wake and post_wake_settle_timeout_s > 0:
                t_w0 = time.monotonic()
                deadline = t_w0 + post_wake_settle_timeout_s
                while time.monotonic() < deadline:
                    await asyncio.sleep(2.0)
                    chk = await sandbox.exec_command(
                        "pgrep -f papermill >/dev/null 2>&1 && echo RUNNING || echo DONE",
                        timeout=10.0,
                    )
                    if "DONE" in chk.stdout:
                        break
                settle_wait_s = time.monotonic() - t_w0

            try:
                net = await sandbox.get_network_identity()
                post_wake_host_ip = net.host_routing_ip
            except Exception:
                pass

        ts_inspect = time.time()
        exists_res = await sandbox.exec_command(
            f"test -s {shlex.quote(out_nb_path)} && echo EXISTS || echo MISSING",
            timeout=10.0,
        )
        file_exists = "EXISTS" in exists_res.stdout
        raw_nb_txt: str | None = None
        if file_exists:
            try:
                raw_nb_txt = await sandbox.read_file(out_nb_path)
            except Exception:
                raw_nb_txt = None

        obs3 = grade_w6_executed_notebook(
            raw_nb_txt,
            file_exists=file_exists,
            output_path=out_nb_path,
            inspection_mode=mode,
            inspection_wall_timestamp=ts_inspect,
            wake_required_for_inspection=wake_required,
            papermill_still_running_at_wake=still_running_at_wake,
            immediate_wake_executed_cells=imm_wake_cells,
            post_wake_settle_wait_seconds=settle_wait_s,
        )
        return obs3, post_wake_host_ip

    async def run_cohort_trajectory(
        self,
        trial_id: int,
        cohort: CohortRole,
        seed: int,
    ) -> tuple[list[CheckpointRecord], CohortCycleStats]:
        del seed
        records: list[CheckpointRecord] = []
        stats = CohortCycleStats()
        autopause_on = cohort == CohortRole.IN_THE_WILD
        never_timeout = cohort == CohortRole.CONTROL

        w6_cfg: dict[str, Any] = dict(self.extra_config.get("w6") or {})
        caller_timeout_s = float(w6_cfg.get("caller_timeout_seconds", 180.0))
        poll_interval_s = float(w6_cfg.get("poll_interval_seconds", 2.0))
        post_wake_settle_s = float(w6_cfg.get("post_wake_settle_timeout_seconds", 90.0))

        cleared_nb_txt, nb_digests = prepare_clean_w6_input_notebook()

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
            stats.agent_verdict = AgentVerdict.ERROR
            stats.ground_truth_verdict_hint = GroundTruthVerdict.WRONG
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w6_turn_0_initialized",
                    wall_timestamp=time.time(),
                    loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                    loud_error_stage="create",
                )
            )
            return records, stats

        in_nb_path = f"{W6_DIR}/plot_select_from_model_diabetes_input.ipynb"
        out_nb_path = f"{W6_DIR}/plot_select_from_model_diabetes_out_t{trial_id}_{cohort.value}.ipynb"

        try:
            from pause_bench.preflight import ensure_sandbox_dependencies

            env_rep = await ensure_sandbox_dependencies(
                sandbox,
                [self.workload_id],
                auto_install=self.auto_install_deps,
                template_label=self.backend.name,
            )

            await sandbox.exec_command(f"rm -rf {W6_DIR} && mkdir -p {W6_DIR}", timeout=15.0)
            await sandbox.write_file(in_nb_path, cleared_nb_txt)

            pre_net = await sandbox.get_network_identity()
            init_started_at: str | None = None
            init_end_at: str | None = None
            if not sandbox.tracker.get_info_refreshes_idle:
                try:
                    info0 = await sandbox.get_info()
                    init_started_at = info0.started_at
                    init_end_at = info0.end_at
                except Exception:
                    pass

            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=0,
                    checkpoint_id="w6_turn_0_initialized",
                    pause_cycle_index=0,
                    wall_timestamp=time.time(),
                    custom_digest=nb_digests["cleared_input_notebook_sha256"],
                    custom_metrics={
                        **nb_digests,
                        "python_version": env_rep.python_version,
                        "package_versions": env_rep.package_versions,
                        "rootfs_df_summary": env_rep.rootfs_df_summary,
                        "initial_host_routing_ip": pre_net.host_routing_ip,
                        "initial_started_at": init_started_at,
                        "initial_end_at": init_end_at,
                    },
                )
            )

            # Single foreground execution via envd Process/Start — zero sleeps, zero retries,
            # zero artificial stdout suppression!
            stop_poll = asyncio.Event()
            t0_mono = time.monotonic()
            poll_task = asyncio.create_task(
                self._poll_lifecycle_during_foreground(
                    sandbox,
                    stop_poll,
                    poll_interval_s=poll_interval_s,
                    t0_mono=t0_mono,
                    init_started_at=init_started_at,
                    init_end_at=init_end_at,
                    init_host_ip=pre_net.host_routing_ip,
                )
            )

            inj_task: asyncio.Task[bool] | None = None
            if cohort == CohortRole.INJECTOR:
                async def _gated_mid_foreground_pause() -> bool:
                    await asyncio.sleep(0.2)
                    if not sandbox.tracker.condition_c_satisfied_now():
                        return False
                    rem = max(0.0, sandbox.tracker.remaining_until_t())
                    await asyncio.sleep(rem + 0.05)
                    if sandbox.tracker.is_pause_contract_met() and not stop_poll.is_set():
                        dt = float(
                            (self.injector_spec.sleep_durations_dt_seconds or [10.0])[0]
                        )
                        await sandbox.pause()
                        await asyncio.sleep(dt)
                        await sandbox.resume()
                        return True
                    return False

                inj_task = asyncio.create_task(_gated_mid_foreground_pause())

            caller_verdict: str = "success"
            caller_exit_code: int | None = None
            caller_exc_str: str | None = None
            stdout_tail = ""
            stderr_tail = ""
            try:
                cmd_res = await sandbox.exec_command(
                    f"papermill {shlex.quote(in_nb_path)} {shlex.quote(out_nb_path)}",
                    cwd=W6_DIR,
                    timeout=caller_timeout_s,
                    env={"MPLBACKEND": "Agg"},
                )
                caller_dur_s = round(time.monotonic() - t0_mono, 3)
                caller_exit_code = cmd_res.exit_code
                stdout_tail = cmd_res.stdout[-500:]
                stderr_tail = cmd_res.stderr[-600:]
                if cmd_res.exit_code != 0:
                    caller_verdict = "error"
                    caller_exc_str = f"papermill exited with rc={cmd_res.exit_code}"
            except Exception as exc:
                caller_dur_s = round(time.monotonic() - t0_mono, 3)
                caller_exc_str = f"{type(exc).__name__}: {exc}".rstrip(": ")
                low = caller_exc_str.lower()
                caller_verdict = (
                    "timeout"
                    if any(k in low for k in ("timeout", "timed out", "deadline"))
                    else "error"
                )
            finally:
                stop_poll.set()

            obs1 = await poll_task
            inj_paused = False
            if inj_task is not None:
                try:
                    inj_paused = await inj_task
                except Exception:
                    inj_paused = False
                if inj_paused:
                    obs1.pause_overlapped_foreground = True

            obs2 = W6ForegroundCallerObservation(
                caller_verdict=caller_verdict,  # type: ignore[arg-type]
                caller_exit_code=caller_exit_code,
                caller_wall_duration_seconds=caller_dur_s,
                caller_timeout_budget_seconds=caller_timeout_s,
                caller_exception=caller_exc_str,
                stdout_tail=stdout_tail,
                stderr_tail=stderr_tail,
            )

            obs3, post_wake_ip = await self._inspect_guest_output_notebook(
                sandbox,
                out_nb_path,
                caller_succeeded=(caller_verdict == "success"),
                post_wake_settle_timeout_s=post_wake_settle_s,
            )

            try:
                post_net = await sandbox.get_network_identity()
                final_host_ip = post_net.host_routing_ip or post_wake_ip or obs1.final_host_routing_ip
                final_guest_ip = post_net.guest_internal_ip
            except Exception:
                final_host_ip = post_wake_ip or obs1.final_host_routing_ip
                final_guest_ip = pre_net.guest_internal_ip

            if final_host_ip:
                obs1.final_host_routing_ip = final_host_ip
                obs1.host_routing_ip_changed = bool(
                    obs1.initial_host_routing_ip
                    and final_host_ip != obs1.initial_host_routing_ip
                )
            if obs3.wake_required_for_inspection and not obs1.pause_overlapped_foreground:
                obs1.pause_overlapped_foreground = True

            obs4 = classify_w6_outcome(obs1, obs2, obs3)

            w6_full = W6ForegroundReportObservation(
                upstream_notebook_sha256=nb_digests["upstream_notebook_sha256"],
                cleared_input_notebook_sha256=nb_digests["cleared_input_notebook_sha256"],
                code_cells_sha256=nb_digests["code_cells_sha256"],
                package_versions=env_rep.package_versions,
                observation_1_lifecycle_and_overlap=obs1,
                observation_2_foreground_caller=obs2,
                observation_3_guest_ipynb_report=obs3,
                observation_4_outcome_classification=obs4,
            )

            actually_paused = bool(
                cohort != CohortRole.CONTROL and obs1.pause_overlapped_foreground
            )
            if cohort != CohortRole.CONTROL:
                stats.eligible_idle_gaps = 1
                if actually_paused:
                    if caller_verdict == "success" and obs3.report_grade == GroundTruthVerdict.CORRECT:
                        stats.completed_cycles = 1
                    else:
                        stats.failed_cycles = 1
                    if obs1.initial_host_routing_ip and obs1.final_host_routing_ip:
                        stats.host_ip_observed_cycles = 1
                        if obs1.host_routing_ip_changed:
                            stats.host_ip_drift_cycles = 1

            stats.agent_verdict = {
                "success": AgentVerdict.SUCCESS,
                "timeout": AgentVerdict.TIMEOUT,
                "error": AgentVerdict.ERROR,
            }[caller_verdict]
            stats.ground_truth_verdict_hint = obs3.report_grade

            loud_err: str | None = None
            if caller_verdict != "success":
                loud_err = (
                    f"Foreground papermill caller {caller_verdict} after {caller_dur_s:.2f}s: "
                    f"{caller_exc_str or stderr_tail[-180:]}"
                )

            deliv_obs = DeliverableObservation(
                deliverable_name="w6_papermill_sklearn_ipynb_report",
                agent_reported_sum=obs3.executed_code_cells,
                expected_deliverable_sum=EXPECTED_CODE_CELLS,
                deliverable_matches=(obs3.report_grade == GroundTruthVerdict.CORRECT),
                post_deadline_internal_completed=(
                    (obs3.report_grade == GroundTruthVerdict.CORRECT)
                    if caller_verdict != "success"
                    else None
                ),
                notes=(
                    f"outcome_class={obs4.outcome_class}, "
                    f"pause_overlap={obs1.pause_overlapped_foreground} "
                    f"(t_pause={obs1.t_pause_observed_rel_seconds}s, endAt_shifts={obs1.end_at_shift_count}), "
                    f"caller={obs2.caller_verdict}({obs2.caller_wall_duration_seconds}s), "
                    f"cells={obs3.executed_code_cells}/{obs3.total_code_cells}, "
                    f"grade={obs3.report_grade.value}"
                ),
            )

            net_obs = NetworkSliceObservation(
                pre_pause_sandbox_ip=pre_net.guest_internal_ip,
                post_resume_sandbox_ip=final_guest_ip,
                ip_changed=bool(
                    pre_net.guest_internal_ip
                    and final_guest_ip
                    and pre_net.guest_internal_ip != final_guest_ip
                ),
                pre_pause_host_routing_ip=obs1.initial_host_routing_ip,
                post_resume_host_routing_ip=obs1.final_host_routing_ip,
                host_routing_ip_changed=obs1.host_routing_ip_changed,
            )

            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=1,
                    checkpoint_id="w6_turn_1_papermill_report",
                    pause_cycle_index=1 if actually_paused else 0,
                    actually_paused=actually_paused,
                    wall_timestamp=time.time(),
                    loud_error=loud_err,
                    loud_error_stage="exec" if loud_err else None,
                    network=net_obs,
                    deliverable=deliv_obs,
                    w6_report=w6_full,
                )
            )

            teardown_rec = await self.finalize_and_cleanup(
                sandbox,
                cohort,
                trial_id=trial_id,
                last_turn_id=2,
                last_cycle_index=1 if actually_paused else 0,
            )
            records.append(teardown_rec)
        except Exception as exc:
            stats.agent_verdict = (
                AgentVerdict.TIMEOUT
                if "timeout" in str(exc).lower()
                else AgentVerdict.ERROR
            )
            stats.ground_truth_verdict_hint = GroundTruthVerdict.WRONG
            records.append(
                CheckpointRecord(
                    trial_id=trial_id,
                    workload_id=self.workload_id,
                    cohort=cohort,
                    turn_id=len(records),
                    checkpoint_id="unexpected_workload_exception",
                    wall_timestamp=time.time(),
                    loud_error=f"{type(exc).__name__}: {exc}".rstrip(": "),
                    loud_error_stage="exec",
                )
            )
            await sandbox.kill()

        return records, stats
