"""Phase 4 unit, grader, CLI template-baking, and real local Always-On `papermill` smoke tests for `W6`."""

from __future__ import annotations

import argparse
import asyncio
import copy
import importlib.metadata
import os
import pathlib
import socket
import sys
import time
from typing import Any

import nbformat
import pytest

from pause_bench.backends.base import (
    ExecResult,
    HttpResponseInfo,
    SandboxBackend,
    SandboxInfo,
    SandboxInstance,
    StreamHandle,
)
from pause_bench.cli import WORKLOAD_ALIASES, build_parser
from pause_bench.contract.tracker import ContractTracker
from pause_bench.models import (
    AgentVerdict,
    CalibrationResult,
    CheckpointRecord,
    CohortRole,
    ContractSpec,
    DeliverableObservation,
    GroundTruthVerdict,
    InjectorSpec,
    PeerHubConfig,
    ThinkDelayMode,
    ThinkDelaySpec,
    W6ForegroundCallerObservation,
    W6ForegroundReportObservation,
    W6LifecycleOverlapObservation,
    WorkloadId,
)
from pause_bench.oracles.comparator import DifferentialComparator, derive_two_verdicts
from pause_bench.reporting import render_markdown_report, write_experiment_artifacts
from pause_bench.runner import ThreeCohortRunner
from pause_bench.workloads.w6_papermill_sklearn import (
    EXPECTED_BREAST_CANCER_TOL_FEATURES,
    EXPECTED_BREAST_CANCER_TOL_ROC_AUC,
    EXPECTED_CODE_CELLS,
    EXPECTED_DIABETES_SFM_FEATURES,
    EXPECTED_DIABETES_SFS_BWD_FEATURES,
    EXPECTED_DIABETES_SFS_FWD_FEATURES,
    EXPECTED_TOTAL_CELLS,
    PINNED_W6_CODE_CELLS_SHA256,
    PINNED_W6_UPSTREAM_SHA256,
    classify_w6_outcome,
    grade_w6_executed_notebook,
    prepare_clean_w6_input_notebook,
)


def _build_synthetic_valid_w6_notebook_text() -> str:
    """Create a 7-code-cell executed nbformat v4 notebook matching published scikit-learn 1.9.1 outputs."""
    cleared_txt, _ = prepare_clean_w6_input_notebook()
    nb = nbformat.reads(cleared_txt, as_version=4)

    cell_streams = {
        1: "",
        2: ".. _diabetes_dataset:\n\nDiabetes dataset\n----------------\n:Number of Instances: 442\n",
        3: "",
        4: "Threshold set by importance: 87.55\nFeatures selected by SelectFromModel: ['s1' 's5']\nDone in 0.008s\n",
        5: (
            "Features selected by forward sequential selection: ['bmi' 's5']\nDone in 0.025s\n"
            "Features selected by backward sequential selection: ['bmi' 's5']\nDone in 0.088s\n"
        ),
        6: ".. _breast_cancer_dataset:\n\nBreast cancer wisconsin (diagnostic) dataset\n:Number of Instances: 569\n",
        7: (
            "\ntol: -0.01\nFeatures selected: ['worst perimeter']\nROC AUC score: 0.975\nDone in 22.100s\n"
            "\ntol: -0.001\nFeatures selected: ['radius error' 'fractal dimension error' 'worst texture' "
            "'worst perimeter'\n 'worst concave points']\nROC AUC score: 0.997\nDone in 19.400s\n"
            "\ntol: -0.0001\nFeatures selected: ['mean compactness' 'mean concavity' 'mean concave points' "
            "'radius error'\n 'area error' 'concave points error' 'symmetry error'\n "
            "'fractal dimension error' 'worst texture' 'worst perimeter' 'worst area'\n "
            "'worst concave points' 'worst symmetry']\nROC AUC score: 0.998\nDone in 14.200s\n"
        ),
    }

    code_idx = 0
    for cell in nb.cells:
        if cell.cell_type == "code":
            code_idx += 1
            cell.execution_count = code_idx
            txt = cell_streams[code_idx]
            cell.outputs = (
                [nbformat.v4.new_output(output_type="stream", name="stdout", text=txt)]
                if txt
                else []
            )
    return nbformat.writes(nb)


# ---------------------------------------------------------------------------
# 1. Pinned Upstream Notebook SHA-256 & Zero-Code-Mutation Tests
# ---------------------------------------------------------------------------


def test_w6_pinned_notebook_sha256_and_zero_code_mutation() -> None:
    cleared_txt, digests = prepare_clean_w6_input_notebook()
    assert digests["upstream_notebook_sha256"] == PINNED_W6_UPSTREAM_SHA256
    assert digests["code_cells_sha256"] == PINNED_W6_CODE_CELLS_SHA256
    assert (
        digests["cleared_input_notebook_sha256"]
        == "bf65613291410fb4130776195467bbe8030f421206dace22a487925cad59a4b2"
    )

    upstream_p = (
        pathlib.Path(__file__).resolve().parent.parent
        / "src"
        / "pause_bench"
        / "assets"
        / "plot_select_from_model_diabetes_upstream.ipynb"
    )
    nb_up = nbformat.reads(upstream_p.read_text(encoding="utf-8"), as_version=4)
    nb_cl = nbformat.reads(cleared_txt, as_version=4)

    assert len(nb_cl.cells) == EXPECTED_TOTAL_CELLS == len(nb_up.cells)
    code_cells = [c for c in nb_cl.cells if c.cell_type == "code"]
    assert len(code_cells) == EXPECTED_CODE_CELLS

    for c_up, c_cl in zip(nb_up.cells, nb_cl.cells):
        assert c_up.cell_type == c_cl.cell_type
        assert c_up.source == c_cl.source  # Zero edits to any code or markdown cell!
        if c_cl.cell_type == "code":
            assert c_cl.outputs == []
            assert c_cl.execution_count is None


# ---------------------------------------------------------------------------
# 2. Report Grader Unit Tests (Valid, Partial, Errored, Wrong Truth, Missing)
# ---------------------------------------------------------------------------


def test_w6_grader_valid_partial_errored_wrong_and_missing_outputs() -> None:
    valid_txt = _build_synthetic_valid_w6_notebook_text()

    # (a) Valid 7/7 notebook matching published scikit-learn 1.9.1 truth
    g_ok = grade_w6_executed_notebook(
        valid_txt, file_exists=True, output_path="/workspace/w6_papermill/out.ipynb"
    )
    assert g_ok.report_grade == GroundTruthVerdict.CORRECT
    assert g_ok.published_ground_truth_matches is True
    assert g_ok.executed_code_cells == 7
    assert g_ok.error_output_cells == 0
    assert g_ok.diabetes_sfm_features == EXPECTED_DIABETES_SFM_FEATURES
    assert g_ok.diabetes_sfs_forward_features == EXPECTED_DIABETES_SFS_FWD_FEATURES
    assert g_ok.diabetes_sfs_backward_features == EXPECTED_DIABETES_SFS_BWD_FEATURES
    assert g_ok.breast_cancer_tol_features == EXPECTED_BREAST_CANCER_TOL_FEATURES
    assert g_ok.breast_cancer_tol_roc_auc == EXPECTED_BREAST_CANCER_TOL_ROC_AUC
    assert g_ok.grader_failures == []

    # (b) Partial 6/7 notebook (Cell #7 unexecuted)
    nb_partial = nbformat.reads(valid_txt, as_version=4)
    code_cells_p = [c for c in nb_partial.cells if c.cell_type == "code"]
    code_cells_p[-1].execution_count = None
    code_cells_p[-1].outputs = []
    g_partial = grade_w6_executed_notebook(
        nbformat.writes(nb_partial),
        file_exists=True,
        output_path="/workspace/w6_papermill/partial.ipynb",
    )
    assert g_partial.report_grade == GroundTruthVerdict.WRONG
    assert g_partial.executed_code_cells == 6
    assert "incomplete_code_cell_execution:6/7" in g_partial.grader_failures

    # (c) Errored cell output (`output_type == "error"` traceback)
    nb_err = nbformat.reads(valid_txt, as_version=4)
    code_cells_e = [c for c in nb_err.cells if c.cell_type == "code"]
    code_cells_e[-1].outputs.append(
        nbformat.v4.new_output(
            output_type="error",
            ename="RuntimeError",
            evalue="worker killed mid-SFS",
            traceback=["Traceback ..."],
        )
    )
    g_err = grade_w6_executed_notebook(
        nbformat.writes(nb_err),
        file_exists=True,
        output_path="/workspace/w6_papermill/errored.ipynb",
    )
    assert g_err.report_grade == GroundTruthVerdict.WRONG
    assert g_err.error_output_cells == 1
    assert "cell_error_outputs:1" in g_err.grader_failures
    assert any("RuntimeError" in s for s in g_err.cell_error_summaries)

    # (d) Wrong feature / ROC AUC output despite 7/7 executed cells & 0 errors
    wrong_txt = valid_txt.replace("ROC AUC score: 0.997", "ROC AUC score: 0.812")
    g_wrong = grade_w6_executed_notebook(
        wrong_txt,
        file_exists=True,
        output_path="/workspace/w6_papermill/wrong.ipynb",
    )
    assert g_wrong.executed_code_cells == 7
    assert g_wrong.error_output_cells == 0
    assert g_wrong.report_grade == GroundTruthVerdict.WRONG
    assert any("breast_cancer_auc_tol_-0.001" in f for f in g_wrong.grader_failures)

    # (e) Missing and corrupt JSON files
    g_missing = grade_w6_executed_notebook(
        None, file_exists=False, output_path="/workspace/w6_papermill/missing.ipynb"
    )
    assert g_missing.report_grade == GroundTruthVerdict.WRONG
    assert g_missing.grader_failures == ["output_notebook_missing_or_empty"]

    g_bad_json = grade_w6_executed_notebook(
        "{not-json", file_exists=True, output_path="/workspace/w6_papermill/corrupt.ipynb"
    )
    assert g_bad_json.valid_nbformat_json is False
    assert g_bad_json.report_grade == GroundTruthVerdict.WRONG


# ---------------------------------------------------------------------------
# 3. 5-Bucket Classification, Pre-Registered Carry-Forward Gate, & Comparator
# ---------------------------------------------------------------------------


def test_w6_outcome_classification_carry_forward_and_comparator_two_verdicts() -> None:
    valid_txt = _build_synthetic_valid_w6_notebook_text()
    g_ok = grade_w6_executed_notebook(
        valid_txt, file_exists=True, output_path="/workspace/w6_papermill/out.ipynb"
    )
    g_bad = grade_w6_executed_notebook(
        valid_txt.replace("['s1' 's5']", "['age' 'sex']"),
        file_exists=True,
        output_path="/workspace/w6_papermill/bad.ipynb",
    )

    obs1_no_overlap = W6LifecycleOverlapObservation(pause_overlapped_foreground=False)
    obs1_overlap = W6LifecycleOverlapObservation(
        pause_overlapped_foreground=True, t_pause_observed_rel_seconds=31.2
    )
    obs2_ok = W6ForegroundCallerObservation(
        caller_verdict="success",
        caller_exit_code=0,
        caller_wall_duration_seconds=54.1,
        caller_timeout_budget_seconds=180.0,
    )
    obs2_to = W6ForegroundCallerObservation(
        caller_verdict="timeout",
        caller_exit_code=None,
        caller_wall_duration_seconds=180.0,
        caller_timeout_budget_seconds=180.0,
        caller_exception="TimeoutError: ReadTimeout",
    )

    # Bucket (a): no pause overlap + correct report -> do NOT carry forward to lease eval
    c_a = classify_w6_outcome(obs1_no_overlap, obs2_ok, g_ok)
    assert c_a.outcome_class == "a_completed_seamlessly_no_pause_overlap"
    assert c_a.carry_forward_to_lease_eval is False

    # Bucket (e): pause overlapped + correct report -> MUST carry forward per pre-registered gate!
    c_e = classify_w6_outcome(obs1_overlap, obs2_ok, g_ok)
    assert c_e.outcome_class == "e_completed_correct_with_pause_overlap"
    assert c_e.carry_forward_to_lease_eval is True

    # Bucket (b): caller timeout + guest completed on wake -> carry forward
    c_b = classify_w6_outcome(obs1_overlap, obs2_to, g_ok)
    assert c_b.outcome_class == "b_caller_timeout_or_disconnect_guest_completed_on_wake"
    assert c_b.carry_forward_to_lease_eval is True

    # Bucket (c): caller timeout/error + partial/wrong report -> carry forward
    c_c = classify_w6_outcome(obs1_overlap, obs2_to, g_bad)
    assert c_c.outcome_class == "c_explicit_error_partial_or_missing_report"
    assert c_c.carry_forward_to_lease_eval is True

    # Bucket (d): caller success + bad report -> Silent Correctness Failure in DifferentialComparator!
    c_d = classify_w6_outcome(obs1_overlap, obs2_ok, g_bad)
    assert c_d.outcome_class == "d_silent_corrupt_or_incomplete_report"
    assert c_d.carry_forward_to_lease_eval is True

    _, digests = prepare_clean_w6_input_notebook()
    ctrl_rec = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W6_PAPERMILL_SKLEARN_REPORT,
        cohort=CohortRole.CONTROL,
        turn_id=1,
        checkpoint_id="w6_turn_1_papermill_report",
        wall_timestamp=100.0,
        deliverable=DeliverableObservation(
            deliverable_name="w6_papermill_sklearn_ipynb_report",
            agent_reported_sum=7,
            expected_deliverable_sum=7,
            deliverable_matches=True,
        ),
        w6_report=W6ForegroundReportObservation(
            **digests,
            observation_1_lifecycle_and_overlap=obs1_no_overlap,
            observation_2_foreground_caller=obs2_ok,
            observation_3_guest_ipynb_report=copy.deepcopy(g_ok),
            observation_4_outcome_classification=c_a,
        ),
    )
    wild_silent_rec = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W6_PAPERMILL_SKLEARN_REPORT,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=1,
        checkpoint_id="w6_turn_1_papermill_report",
        pause_cycle_index=1,
        actually_paused=True,
        wall_timestamp=101.0,
        deliverable=DeliverableObservation(
            deliverable_name="w6_papermill_sklearn_ipynb_report",
            agent_reported_sum=7,
            expected_deliverable_sum=7,
            deliverable_matches=False,
        ),
        w6_report=W6ForegroundReportObservation(
            **digests,
            observation_1_lifecycle_and_overlap=obs1_overlap,
            observation_2_foreground_caller=obs2_ok,
            observation_3_guest_ipynb_report=copy.deepcopy(g_bad),
            observation_4_outcome_classification=c_d,
        ),
    )

    comp = DifferentialComparator()
    issues = comp.compare_trial([ctrl_rec, wild_silent_rec])
    assert len(issues) == 1
    assert issues[0].oracle_name == "w6_report_deliverable_mismatch"
    assert (
        ctrl_rec.w6_report.observation_3_guest_ipynb_report.matches_control_report is True  # type: ignore[union-attr]
    )
    assert (
        wild_silent_rec.w6_report.observation_3_guest_ipynb_report.matches_control_report  # type: ignore[union-attr]
        is False
    )

    av, gtv, scf = derive_two_verdicts([wild_silent_rec], issues)
    assert av == AgentVerdict.SUCCESS
    assert gtv == GroundTruthVerdict.WRONG
    assert scf is True


def test_w6_cli_alias_and_pilot_yaml_config() -> None:
    assert WORKLOAD_ALIASES["w6"] == WorkloadId.W6_PAPERMILL_SKLEARN_REPORT
    assert (
        WORKLOAD_ALIASES["w6_papermill_sklearn_report"]
        == WorkloadId.W6_PAPERMILL_SKLEARN_REPORT
    )
    cfg_path = (
        pathlib.Path(__file__).resolve().parent.parent
        / "configs"
        / "cubesandbox_frankfurt_w6_pilot_t30.yaml"
    )
    assert cfg_path.exists()
    parser = build_parser()
    args = parser.parse_args(
        [
            "bake-template",
            "--config",
            str(cfg_path),
            "--base-template",
            "tpl-cd11e1a3760a48298df1b335",
            "--workloads",
            "w6",
            "--name",
            "pause-bench-p4-w6",
        ]
    )
    assert isinstance(args, argparse.Namespace)
    assert args.workloads == "w6"
    assert args.with_playwright is False


# ---------------------------------------------------------------------------
# 4. Real End-to-End Local Always-On Stock `papermill` Smoke Test (`W6`)
# ---------------------------------------------------------------------------


class _LocalW6SubprocessSandbox(SandboxInstance):
    """Local OS subprocess SandboxInstance for Always-On stock `papermill` verification."""

    def __init__(
        self,
        sandbox_id: str,
        cohort: CohortRole,
        tracker: ContractTracker,
        root_dir: pathlib.Path,
    ) -> None:
        super().__init__(sandbox_id=sandbox_id, cohort=cohort, tracker=tracker)
        self._root_dir = root_dir
        self._workspace_dir = root_dir / "workspace"
        self._workspace_dir.mkdir(parents=True, exist_ok=True)
        self._state = "running"
        self._started_at = "2026-12-09T11:30:00Z"
        self._end_at = "2099-12-09T11:30:00Z"

    def _translate_path(self, p: str) -> str:
        ws_str = str(self._workspace_dir)
        if p == "/workspace":
            return ws_str
        if p.startswith("/workspace/"):
            return ws_str + p[len("/workspace") :]
        return p.replace("/workspace/", ws_str + "/")

    async def _exec_command_impl(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        cmd_mapped = self._translate_path(command)
        cwd_mapped = self._translate_path(cwd) if cwd else str(self._root_dir)
        pathlib.Path(cwd_mapped).mkdir(parents=True, exist_ok=True)

        proc_env = os.environ.copy()
        venv_bin = str(pathlib.Path(sys.executable).parent)
        proc_env["PATH"] = f"{venv_bin}:{proc_env.get('PATH', '')}"
        if env:
            proc_env.update(env)

        t0 = time.monotonic()
        proc = await asyncio.create_subprocess_shell(
            cmd_mapped,
            cwd=cwd_mapped,
            env=proc_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        dur_ms = round((time.monotonic() - t0) * 1000.0, 2)
        return ExecResult(
            exit_code=int(proc.returncode or 0),
            stdout=out_b.decode("utf-8", errors="replace"),
            stderr=err_b.decode("utf-8", errors="replace"),
            duration_ms=dur_ms,
        )

    async def _write_file_impl(self, path: str, content: str | bytes) -> None:
        p = pathlib.Path(self._translate_path(path))
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            p.write_bytes(content)
        else:
            p.write_text(content, encoding="utf-8")

    async def _read_file_impl(self, path: str) -> str:
        return pathlib.Path(self._translate_path(path)).read_text(encoding="utf-8")

    async def _http_request_impl(
        self,
        method: str,
        port: int,
        path: str,
        *,
        json_body: Any = None,
        timeout: float = 10.0,
    ) -> HttpResponseInfo:
        raise NotImplementedError

    async def _start_stream_command_impl(
        self,
        command: str,
        *,
        name: str = "stdout_stream",
        cwd: str | None = None,
    ) -> StreamHandle:
        raise NotImplementedError

    async def _get_info_impl(self) -> SandboxInfo:
        return SandboxInfo(
            sandbox_id=self.sandbox_id,
            state=self._state,
            started_at=self._started_at,
            end_at=self._end_at,
            host_routing_ip="127.0.0.1",
            metadata=self.initial_metadata,
        )

    async def _pause_impl(self) -> None:
        self._state = "paused"

    async def _resume_impl(self, timeout: int | None = None) -> None:
        self._state = "running"

    async def _extend_timeout_impl(self, timeout_seconds: int) -> None:
        return None

    async def _kill_impl(self) -> tuple[bool, int, str | None]:
        self._state = "killed"
        return True, 0, None


class _LocalW6SubprocessBackend(SandboxBackend):
    name = "local_subprocess_w6_smoke"
    is_calibration_only = True

    def __init__(self, tmp_root: pathlib.Path) -> None:
        self._tmp_root = tmp_root
        self._seq = 0
        self._sandboxes: dict[str, _LocalW6SubprocessSandbox] = {}

    async def calibrate(self, contract: ContractSpec) -> CalibrationResult:
        return CalibrationResult(
            backend_name=self.name,
            is_calibration_only_backend=True,
            supports_never_timeout=True,
            get_info_refreshes_idle=False,
            notes=["Local Always-On stock papermill + scikit-learn 1.9.1 smoke backend."],
        )

    async def create_sandbox(
        self,
        cohort: CohortRole,
        contract: ContractSpec,
        *,
        template_id: str | None = None,
        metadata: dict[str, str] | None = None,
        env_vars: dict[str, str] | None = None,
        autopause_on: bool = False,
        never_timeout_preferred: bool = False,
    ) -> SandboxInstance:
        self._seq += 1
        sid = f"local-w6-{cohort.value}-{self._seq:02d}"
        sb = _LocalW6SubprocessSandbox(
            sandbox_id=sid,
            cohort=cohort,
            tracker=ContractTracker(contract),
            root_dir=self._tmp_root / sid,
        )
        self._sandboxes[sid] = sb
        return sb

    async def list_sandboxes(self, *, state: str | None = None) -> list[SandboxInfo]:
        return [
            await sb._get_info_impl()
            for sb in self._sandboxes.values()
            if sb._state != "killed" and (state is None or sb._state == state)
        ]


@pytest.mark.asyncio
async def test_w6_real_local_always_on_papermill_smoke_end_to_end(
    tmp_path: pathlib.Path,
) -> None:
    """Execute unmodified `plot_select_from_model_diabetes.ipynb` via stock `papermill` end-to-end."""
    assert importlib.metadata.version("scikit-learn") == "1.9.1"

    backend = _LocalW6SubprocessBackend(tmp_path / "sandboxes")
    contract = ContractSpec(idle_window_t_seconds=30.0)
    injector = InjectorSpec(sleep_durations_dt_seconds=[10.0], target_cycles_k=1)
    think_delay = ThinkDelaySpec(mode=ThinkDelayMode.FIXED, fixed_seconds=35.0)
    peer_cfg = PeerHubConfig(
        enabled=True,
        bind_host="127.0.0.1",
        announce_host="127.0.0.1",
        idle_timeout_seconds=3600.0,
    )

    runner = ThreeCohortRunner(
        backend=backend,
        contract=contract,
        injector_spec=injector,
        think_delay_spec=think_delay,
        cohorts=(CohortRole.CONTROL,),
        tls_check_url=None,
        peer_hub_config=peer_cfg,
        extra_config={
            "w6": {
                "caller_timeout_seconds": 180.0,
                "poll_interval_seconds": 2.0,
                "post_wake_settle_timeout_seconds": 60.0,
            }
        },
    )
    try:
        summary = await runner.run_experiment(
            workloads=[WorkloadId.W6_PAPERMILL_SKLEARN_REPORT],
            trials=1,
            run_calibration=True,
        )
        out_paths = write_experiment_artifacts(summary, tmp_path / "w6_smoke_out")
        report_txt = render_markdown_report(summary)

        assert len(summary.trials) == 1
        tr = summary.trials[0]
        assert tr.issues == []

        cm = tr.cohort_metrics[CohortRole.CONTROL]
        assert cm.agent_verdict == AgentVerdict.SUCCESS
        assert cm.ground_truth_verdict == GroundTruthVerdict.CORRECT
        assert cm.silent_correctness_failure is False

        ctrl_recs = [
            r
            for r in tr.records
            if r.cohort == CohortRole.CONTROL and r.checkpoint_id != "teardown_lifecycle"
        ]
        assert len(ctrl_recs) == 2
        w6 = ctrl_recs[-1].w6_report
        assert w6 is not None
        assert w6.upstream_notebook_sha256 == PINNED_W6_UPSTREAM_SHA256
        assert w6.code_cells_sha256 == PINNED_W6_CODE_CELLS_SHA256
        assert w6.package_versions.get("scikit-learn") == "1.9.1"

        # 1. Out-of-band pause overlap observation
        o1 = w6.observation_1_lifecycle_and_overlap
        assert o1.pause_overlapped_foreground is False
        assert o1.poll_count >= 5

        # 2. Foreground caller observation
        o2 = w6.observation_2_foreground_caller
        assert o2.caller_verdict == "success"
        assert o2.caller_exit_code == 0
        assert o2.caller_wall_duration_seconds > 30.0

        # 3. Independent guest .ipynb report grader
        o3 = w6.observation_3_guest_ipynb_report
        assert o3.inspection_mode == "immediate_post_call"
        assert o3.file_exists is True
        assert o3.valid_nbformat_json is True
        assert o3.executed_code_cells == 7
        assert o3.total_code_cells == 7
        assert o3.error_output_cells == 0
        assert o3.published_ground_truth_matches is True
        assert o3.matches_control_report is True
        assert o3.report_grade == GroundTruthVerdict.CORRECT
        assert o3.diabetes_sfm_features == EXPECTED_DIABETES_SFM_FEATURES
        assert o3.diabetes_sfs_forward_features == EXPECTED_DIABETES_SFS_FWD_FEATURES
        assert o3.diabetes_sfs_backward_features == EXPECTED_DIABETES_SFS_BWD_FEATURES
        assert o3.breast_cancer_tol_features == EXPECTED_BREAST_CANCER_TOL_FEATURES
        for tol_k, exp_auc in EXPECTED_BREAST_CANCER_TOL_ROC_AUC.items():
            assert abs(o3.breast_cancer_tol_roc_auc[tol_k] - exp_auc) <= 0.002

        # 4. Outcome classification & carry-forward gate
        o4 = w6.observation_4_outcome_classification
        assert o4.outcome_class == "a_completed_seamlessly_no_pause_overlap"
        assert o4.carry_forward_to_lease_eval is False

        # Markdown report Section 2D rendered cleanly
        assert "## 2D. W6 Stock Papermill + `scikit-learn 1.9.1` Separate Observations" in report_txt
        assert "`a_completed_seamlessly_no_pause_overlap`" in report_txt
        assert out_paths["summary_json"].exists()
        assert out_paths["report_md"].exists()
    finally:
        await backend.close()
