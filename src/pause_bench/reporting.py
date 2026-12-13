"""JSONL telemetry writer and Dual-Denominator Markdown report generator (Phase 3)."""

from __future__ import annotations

import pathlib

from pause_bench.models import (
    CohortRole,
    ExperimentSummary,
    WorkloadCohortAggregate,
    WorkloadId,
    is_coarse_compute_ledger_workload,
)


def write_experiment_artifacts(
    summary: ExperimentSummary, output_dir: str | pathlib.Path
) -> dict[str, pathlib.Path]:
    out = pathlib.Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    summary_path = out / "summary.json"
    checkpoints_path = out / "checkpoints.jsonl"
    issues_path = out / "issues.jsonl"
    report_md_path = out / "report.md"

    summary_path.write_text(summary.model_dump_json(indent=2), encoding="utf-8")

    with checkpoints_path.open("w", encoding="utf-8") as f_cp, issues_path.open(
        "w", encoding="utf-8"
    ) as f_iss:
        for tr in summary.trials:
            for rec in tr.records:
                f_cp.write(rec.model_dump_json() + "\n")
            for iss in tr.issues:
                f_iss.write(iss.model_dump_json() + "\n")

    report_md_path.write_text(render_markdown_report(summary), encoding="utf-8")
    return {
        "summary_json": summary_path,
        "checkpoints_jsonl": checkpoints_path,
        "issues_jsonl": issues_path,
        "report_md": report_md_path,
    }


def _render_aggregate_table(rows: list[WorkloadCohortAggregate]) -> list[str]:
    if not rows:
        return ["*(No treatment trials executed in this ledger)*", ""]
    lines = [
        "| Workload | Cohort | Trials (Fail / Total) | Trial Fail Rate | Loud vs. Quiet-Only | Silent Correctness Failures | Effective Pauses / Eligible Gaps | Cooldown Skips | Effective Cycles (Fail / Actual) | Effective Cycle Fail Rate | Host IP Drift | Cat Breakdown |",
        "| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |",
    ]
    fast_reset_notes: list[str] = []
    suspected_spike_notes: list[str] = []
    verdict_notes: list[str] = []
    for r in rows:
        cat_str = (
            ", ".join(f"{k}:{v}" for k, v in sorted(r.issues_by_category.items()))
            or "—"
        )
        eff_trig_str = (
            f"{r.total_pause_cycles} / {r.eligible_idle_gaps} ({r.effective_pause_trigger_rate * 100:.0f}%)"
            if r.eligible_idle_gaps > 0
            else f"{r.total_pause_cycles} / 0"
        )
        ip_drift_str = (
            f"{r.host_ip_drift_cycles}/{r.host_ip_observed_cycles} "
            f"({(r.host_ip_drift_cycles / r.host_ip_observed_cycles) * 100:.0f}%)"
            if r.host_ip_observed_cycles > 0
            else "—"
        )
        scf_str = (
            f"**{r.silent_correctness_failed_trials} / {r.total_trials}** ({r.silent_correctness_failure_rate * 100:.1f}%)"
            if r.silent_correctness_failed_trials > 0
            else f"{r.silent_correctness_failed_trials} / {r.total_trials} (0.0%)"
        )
        lines.append(
            f"| `{r.workload_id.value}` | `{r.cohort.value}` | "
            f"{r.failed_trials} / {r.total_trials} | **{r.trial_failure_rate * 100:.1f}%** | "
            f"{r.loud_failed_trials} Loud / {r.quiet_only_failed_trials} Quiet-only | "
            f"{scf_str} | "
            f"{eff_trig_str} | {r.autopause_delayed_by_cooldown_count} | "
            f"{r.failed_pause_cycles} / {r.total_pause_cycles} | **{r.cycle_failure_rate * 100:.1f}%** | "
            f"{ip_drift_str} | {cat_str} |"
        )
        if r.agent_verdict_counts or r.ground_truth_verdict_counts:
            av_s = ", ".join(
                f"{k}:{v}" for k, v in sorted(r.agent_verdict_counts.items())
            )
            gt_s = ", ".join(
                f"{k}:{v}" for k, v in sorted(r.ground_truth_verdict_counts.items())
            )
            verdict_notes.append(
                f"`{r.workload_id.value}` (`{r.cohort.value}`): agent=[{av_s}], ground_truth=[{gt_s}]"
            )
        if r.boundary_fast_reset_count > 0:
            fast_reset_notes.append(
                f"`{r.workload_id.value}` (`{r.cohort.value}`): {r.boundary_fast_reset_count} `<1.0s` "
                "clean RST/EOF socket resets (`fast_reset_boundary`, excluded from bug counts)."
            )
        sus_cnt = max(
            r.suspected_mid_turn_autopause_count,
            r.suspected_mid_turn_spike_count,
        )
        if sus_cnt > 0:
            suspected_spike_notes.append(
                f"`{r.workload_id.value}` (`{r.cohort.value}`): {sus_cnt} "
                "`suspected_mid_turn_autopause` (`>100ms` & `>10x` latency-only spikes without IP/control-plane delta, "
                "excluded from Actual Pauses denominator)."
            )
    lines.append("")
    lines.append(
        "- **Cycle vs. Session-Wide Accounting**: `Effective Cycles (Fail / Actual)` counts cycle-scoped "
        "failures on confirmed paused cycles; session-wide end-of-trial deliverable mismatches (`W4`, `W5`) "
        "count toward `Trials (Fail / Total)` and `Silent Correctness Failures` without being assigned "
        "automatically to the final pause cycle."
    )
    lines.append("")
    if verdict_notes:
        lines.append(
            "- **Two-Verdict Breakdown (`agent_verdict` vs. independent `ground_truth_verdict`; "
            "`Silent Correctness Failures` = `agent_verdict in {success, retried_success}` & `ground_truth_verdict == wrong`)**: "
            + "; ".join(verdict_notes)
        )
        lines.append("")
    if fast_reset_notes:
        lines.append(
            "- **Documented `<1.0s` Fast-Reset Boundary Count (not counted as bugs)**: "
            + "; ".join(fast_reset_notes)
        )
        lines.append("")
    if suspected_spike_notes:
        lines.append(
            "- **Suspected Mid-Turn Autopauses (`suspected_mid_turn_autopause`, excluded from Actual Pauses denominator)**: "
            + "; ".join(suspected_spike_notes)
        )
        lines.append("")
    return lines


def _render_w5_separate_observations(summary: ExperimentSummary) -> list[str]:
    w5_trials = [
        tr
        for tr in summary.trials
        if tr.workload_id == WorkloadId.W5_UNMODIFIED_MCP_SDK
    ]
    if not w5_trials:
        return []

    lines: list[str] = [
        "## 2C. W5 Stock MCP SDK Separate Observations (All Cohorts Including Control ①)",
        "",
        "| Trial | Cohort | MCP SDK & Protocol | Subscription Accepted | SDK Tool Calls (Client Verdict) | Host Checkpoint Commits | Standalone GET Stream Events @ 500ms | Late Arrivals (>500ms) | External 5-Condition Truth |",
        "| :---: | :--- | :---: | :---: | :---: | :---: | :--- | :---: | :---: |",
    ]
    cohort_order = (
        CohortRole.CONTROL,
        CohortRole.IN_THE_WILD,
        CohortRole.INJECTOR,
    )
    for tr in w5_trials:
        for cohort in cohort_order:
            cm = tr.cohort_metrics.get(cohort)
            c_recs = [
                r
                for r in tr.records
                if r.cohort == cohort and r.checkpoint_id != "teardown_lifecycle"
            ]
            if cm is None and not c_recs:
                continue
            dl = next(
                (r.deliverable for r in reversed(c_recs) if r.deliverable is not None),
                None,
            )
            init_m = c_recs[0].custom_metrics if c_recs else {}
            av_val = cm.agent_verdict.value if cm is not None else "unknown"
            gt_val = cm.ground_truth_verdict.value if cm is not None else "unknown"
            if dl is not None:
                sdk_proto = (
                    f"`mcp=={dl.mcp_sdk_version}` / `{dl.negotiated_protocol_version}`"
                )
                sub_str = f"`{dl.subscription_accepted}`"
                calls_str = (
                    f"`{dl.sdk_tool_calls_succeeded}/{dl.expected_tool_calls}` "
                    f"(`ok={dl.sdk_tool_calls_ok}`, `agent={av_val}`)"
                )
                commits_str = f"`{dl.committed_turn_ids}` (exp `{dl.expected_turn_ids}`)"
                ev_str = (
                    f"`{len(dl.delivered_at_500ms_event_ids)}/{len(dl.published_event_ids)}` "
                    f"`{dl.delivered_at_500ms_event_ids}` "
                    f"(get_sends=`{dl.standalone_get_stream_deliveries}`, "
                    f"order_ok=`{dl.event_order_preserved_at_500ms}`, "
                    f"missing=`{dl.missing_at_500ms_event_ids}`, "
                    f"dup=`{dl.duplicate_at_500ms_event_ids}`, "
                    f"extra=`{dl.unexpected_at_500ms_event_ids}`)"
                )
                late_str = f"`{dl.late_arrived_after_500ms_event_ids}`"
                truth_str = f"`{gt_val}` (`exact={dl.deliverable_matches}`)"
            else:
                loud_rec = next((r for r in reversed(c_recs) if r.loud_error), None)
                sdk_v = init_m.get("mcp_sdk_version") or "—"
                proto_v = init_m.get("negotiated_protocol_version") or "—"
                sdk_proto = f"`mcp=={sdk_v}` / `{proto_v}`"
                sub_str = f"`{init_m.get('subscription_accepted')}`"
                calls_str = (
                    f"`agent={av_val}` "
                    f"({(loud_rec.loud_error or '')[:80] if loud_rec else 'aborted'})"
                )
                commits_str = "—"
                ev_str = "*(aborted before /finalize)*"
                late_str = "—"
                truth_str = f"`{gt_val}`"
            lines.append(
                f"| {tr.trial_id} | `{cohort.value}` | {sdk_proto} | {sub_str} | "
                f"{calls_str} | {commits_str} | {ev_str} | {late_str} | {truth_str} |"
            )
    lines.append("")
    return lines


def _render_w6_separate_observations(summary: ExperimentSummary) -> list[str]:
    w6_trials = [
        tr
        for tr in summary.trials
        if tr.workload_id == WorkloadId.W6_PAPERMILL_SKLEARN_REPORT
    ]
    if not w6_trials:
        return []

    lines: list[str] = [
        "## 2D. W6 Stock Papermill + `scikit-learn 1.9.1` Separate Observations (All Cohorts Including Control ①)",
        "",
        "| Trial | Cohort | 1. Out-of-Band Pause Overlap & `endAt` Timeline | 2. Foreground Caller Outcome | 3. Guest `.ipynb` Report Grader (`7/7` Cells & Published Truth) | 4. Outcome Class & Lease Carry-Forward Gate |",
        "| :---: | :--- | :--- | :--- | :--- | :--- |",
    ]
    cohort_order = (
        CohortRole.CONTROL,
        CohortRole.IN_THE_WILD,
        CohortRole.INJECTOR,
    )
    for tr in w6_trials:
        for cohort in cohort_order:
            cm = tr.cohort_metrics.get(cohort)
            c_recs = [
                r
                for r in tr.records
                if r.cohort == cohort and r.checkpoint_id != "teardown_lifecycle"
            ]
            if cm is None and not c_recs:
                continue
            w6 = next(
                (r.w6_report for r in reversed(c_recs) if r.w6_report is not None),
                None,
            )
            if w6 is not None:
                o1 = w6.observation_1_lifecycle_and_overlap
                o2 = w6.observation_2_foreground_caller
                o3 = w6.observation_3_guest_ipynb_report
                o4 = w6.observation_4_outcome_classification

                obs1_str = (
                    f"`overlap={o1.pause_overlapped_foreground}`, "
                    f"`t_pause={o1.t_pause_observed_rel_seconds}s`, "
                    f"`startedAt_shift={o1.started_at_shifted}`, "
                    f"`endAt_shifts={o1.end_at_shift_count}` (`refreshed={o1.end_at_refreshed_during_stream}`), "
                    f"`host_ip={o1.initial_host_routing_ip}->{o1.final_host_routing_ip}` (`drift={o1.host_routing_ip_changed}`)"
                )
                obs2_str = (
                    f"`verdict={o2.caller_verdict}`, `rc={o2.caller_exit_code}`, "
                    f"`wall={o2.caller_wall_duration_seconds}s` (budget `{o2.caller_timeout_budget_seconds}s`)"
                )
                if o2.caller_exception:
                    obs2_str += f", `exc={o2.caller_exception[:90]}`"

                obs3_str = (
                    f"`grade={o3.report_grade.value}`, `mode={o3.inspection_mode}`, "
                    f"`cells={o3.executed_code_cells}/{o3.total_code_cells}` (`err_cells={o3.error_output_cells}`), "
                    f"`truth_ok={o3.published_ground_truth_matches}`, "
                    f"`vs_ctrl={o3.matches_control_report}`, "
                    f"`sfm={o3.diabetes_sfm_features}`, `sfs={o3.diabetes_sfs_forward_features}`, "
                    f"`auc={o3.breast_cancer_tol_roc_auc}`"
                )
                if o3.wake_required_for_inspection or o3.post_wake_settle_wait_seconds > 0:
                    obs3_str += (
                        f" (`wake_req={o3.wake_required_for_inspection}`, "
                        f"`imm_cells={o3.immediate_wake_executed_cells}`, "
                        f"`settle={o3.post_wake_settle_wait_seconds}s`)"
                    )
                if o3.grader_failures:
                    obs3_str += f", `failures={o3.grader_failures}`"

                obs4_str = (
                    f"`{o4.outcome_class}` "
                    f"(`carry_to_lease_eval={o4.carry_forward_to_lease_eval}`)"
                )
            else:
                loud_rec = next((r for r in reversed(c_recs) if r.loud_error), None)
                obs1_str = "—"
                obs2_str = (
                    f"`{(loud_rec.loud_error or '')[:100]}`"
                    if loud_rec
                    else "*(aborted before execution)*"
                )
                obs3_str = "—"
                obs4_str = "—"
            lines.append(
                f"| {tr.trial_id} | `{cohort.value}` | {obs1_str} | {obs2_str} | {obs3_str} | {obs4_str} |"
            )
    lines.append("")
    return lines


def render_markdown_report(summary: ExperimentSummary) -> str:
    lines: list[str] = [
        f"# Pause-Safety Differential Evaluation Report (`{summary.experiment_id}`)",
        "",
    ]
    if summary.is_calibration_only:
        lines.extend(
            [
                "> **CALIBRATION-ONLY RUN (`local_docker`)**: This run calibrates differential oracles and harness mechanics locally. Do NOT count these numbers as cloud microVM empirical bug rates.",
                "",
            ]
        )

    lines.extend(
        [
            "## 1. Run Configuration & Pre-Flight Calibration",
            f"- **Backend**: `{summary.backend_name}` (`calibration_only={summary.is_calibration_only}`)",
            f"- **Contract $(C, T)$**: `C = {summary.contract.condition.value}`, `T = {summary.contract.idle_window_t_seconds}s`",
            f"- **Injector**: `submode = {summary.injector.submode.value}`, `Δt = {summary.injector.sleep_durations_dt_seconds}s`, `k = {summary.injector.target_cycles_k}`",
        ]
    )
    if summary.calibration:
        lines.append(
            f"- **Calibration**: `supports_never_timeout={summary.calibration.supports_never_timeout}`, "
            f"`get_info_refreshes_idle={summary.calibration.get_info_refreshes_idle}`"
        )
        for note in summary.calibration.notes:
            lines.append(f"  - {note}")
    lines.append("")

    true_idle_rows = [
        a
        for a in summary.aggregates
        if not is_coarse_compute_ledger_workload(a.workload_id)
    ]
    w2b_rows = [
        a
        for a in summary.aggregates
        if is_coarse_compute_ledger_workload(a.workload_id)
    ]

    lines.append(
        "## 2A. True-Idle Pause-Safety Ledger (`W1`, `W1-Rollback`, `W2A`, `W3` GUI, `W4` External Long-Conn, `W5` Stock MCP SDK)"
    )
    lines.extend(_render_aggregate_table(true_idle_rows))

    lines.append(
        "## 2B. Coarse Idle-Detection Collision Ledger (`W2B`, `W2B-Retry`, & `W6` Stock Papermill: Foreground Compute `> T`)"
    )
    lines.extend(_render_aggregate_table(w2b_rows))

    lines.extend(_render_w5_separate_observations(summary))
    lines.extend(_render_w6_separate_observations(summary))

    all_issues = [iss for tr in summary.trials for iss in tr.issues]
    lines.append(f"## 3. Detected Divergences & Failures ({len(all_issues)} total)")
    if not all_issues:
        lines.append("No loud or quiet divergences detected against Always-On Control ①.")
    else:
        for iss in all_issues:
            lines.append(
                f"- **[Trial {iss.trial_id} | `{iss.workload_id.value}` | `{iss.cohort.value}` | "
                f"Turn {iss.turn_id} / Cycle {iss.pause_cycle_index}]** "
                f"`[{iss.visibility.value.upper()}]` `[{iss.severity.value}]` `[{iss.category.value}]` "
                f"(`{iss.oracle_name}`): {iss.summary}"
            )
    lines.append("")
    return "\n".join(lines)
