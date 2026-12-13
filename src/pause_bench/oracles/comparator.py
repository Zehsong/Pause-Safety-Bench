"""Barrier-free differential comparator aligning cohorts by (turn_id, checkpoint_id)."""

from __future__ import annotations

from typing import Sequence

from pause_bench.models import (
    AgentVerdict,
    BugCategory,
    CheckpointRecord,
    CohortRole,
    DetectedIssue,
    GroundTruthVerdict,
    IssueVisibility,
    SeverityLevel,
    SocketPostResumeVerdict,
    WorkloadId,
    is_coarse_compute_ledger_workload,
)

# Oracles proving that final deliverable, state, or external side-effects diverged from ground truth
CORRECTNESS_FAILURE_ORACLES: frozenset[str] = frozenset(
    {
        "sqlite_integrity_corruption",
        "sqlite_logical_divergence",
        "git_file_tree_divergence",
        "git_repo_integrity",
        "test_suite_divergence",
        "daemon_died_quietly",
        "stealth_sandbox_reboot",
        "in_memory_state_diff",
        "custom_digest_divergence",
        "stream_garbled_frames",
        "stream_seq_discontinuity",
        "w4_longconn_payload_corrupt",
        "w4_deliverable_sum_mismatch",
        "w5_deliverable_completeness_mismatch",
        "w6_report_deliverable_mismatch",
        "w2b_silent_duplicate_side_effect",
        "deliverable_ground_truth_mismatch",
        "w3_browser_storage_loss",
        "w3_gui_dom_or_canvas_divergence",
    }
)

AGENT_LOUD_ERROR_ORACLES: frozenset[str] = frozenset(
    {
        "loud_lifecycle",
        "w4_post_resume_new_conn_broken",
        "w4_inbound_proxy_stale_route",
        "w3_chromium_or_cdp_crash",
    }
)


def derive_two_verdicts(
    cohort_records: Sequence[CheckpointRecord],
    cohort_issues: Sequence[DetectedIssue],
    *,
    explicit_agent_verdict: AgentVerdict | None = None,
    explicit_gt_hint: GroundTruthVerdict | None = None,
) -> tuple[AgentVerdict, GroundTruthVerdict, bool]:
    """Compute (agent_verdict, ground_truth_verdict, silent_correctness_failure).

    Silent Correctness Failure is strictly:
      agent_verdict in {"success", "retried_success"} AND ground_truth_verdict == "wrong".
    """
    non_teardown = [
        r for r in cohort_records if r.checkpoint_id != "teardown_lifecycle"
    ]

    if explicit_agent_verdict is not None:
        agent_v = explicit_agent_verdict
    else:
        loud_recs = [r for r in non_teardown if r.loud_error]
        loud_iss = [
            i for i in cohort_issues if i.oracle_name in AGENT_LOUD_ERROR_ORACLES
        ]
        if loud_recs:
            e_low = " ".join(r.loud_error or "" for r in loud_recs).lower()
            agent_v = (
                AgentVerdict.TIMEOUT
                if any(k in e_low for k in ("timeout", "timed out", "deadline"))
                else AgentVerdict.ERROR
            )
        elif loud_iss:
            e_low = " ".join(i.summary for i in loud_iss).lower()
            agent_v = (
                AgentVerdict.TIMEOUT
                if any(k in e_low for k in ("timeout", "timed out", "deadline"))
                else AgentVerdict.ERROR
            )
        else:
            agent_v = AgentVerdict.SUCCESS

    has_bad_deliverable = any(
        r.deliverable is not None
        and (not r.deliverable.deliverable_matches or r.deliverable.duplicate_side_effect)
        for r in non_teardown
        if r.loud_error is None
    )
    has_bad_w6_report = any(
        r.w6_report is not None
        and r.w6_report.observation_3_guest_ipynb_report.report_grade
        == GroundTruthVerdict.WRONG
        for r in non_teardown
    )
    has_correctness_issue = any(
        i.oracle_name in CORRECTNESS_FAILURE_ORACLES for i in cohort_issues
    )

    if has_bad_deliverable or has_bad_w6_report or has_correctness_issue:
        gt_v = GroundTruthVerdict.WRONG
    elif explicit_gt_hint is not None:
        gt_v = explicit_gt_hint
    elif agent_v in (AgentVerdict.TIMEOUT, AgentVerdict.ERROR):
        gt_v = GroundTruthVerdict.WRONG
    else:
        gt_v = GroundTruthVerdict.CORRECT

    silent_cf = (
        agent_v in (AgentVerdict.SUCCESS, AgentVerdict.RETRIED_SUCCESS)
        and gt_v == GroundTruthVerdict.WRONG
    )
    return agent_v, gt_v, silent_cf


class DifferentialComparator:
    """Compares Cohort ② and Cohort ③ checkpoint records against Cohort ① Control."""

    def __init__(self, clock_skew_threshold_seconds: float = 5.0) -> None:
        self.clock_skew_threshold = clock_skew_threshold_seconds

    def compare_trial(self, records: list[CheckpointRecord]) -> list[DetectedIssue]:
        issues: list[DetectedIssue] = []

        control_map: dict[tuple[int, str], CheckpointRecord] = {}
        control_baseline_daemon: tuple[int | None, int | None] | None = None
        for rec in sorted(records, key=lambda r: (r.turn_id, r.wall_timestamp)):
            if rec.cohort == CohortRole.CONTROL:
                control_map[(rec.turn_id, rec.checkpoint_id)] = rec
                if (
                    rec.w6_report is not None
                    and rec.w6_report.observation_3_guest_ipynb_report.report_grade
                    == GroundTruthVerdict.CORRECT
                ):
                    rec.w6_report.observation_3_guest_ipynb_report.matches_control_report = (
                        True
                    )
                if (
                    control_baseline_daemon is None
                    and rec.process is not None
                    and rec.process.alive
                ):
                    control_baseline_daemon = (
                        rec.process.pid,
                        rec.process.proc_starttime_ticks,
                    )

        # Track each non-control cohort's initial daemon identity (pid, proc_starttime_ticks)
        # to detect stealth container/VM reboots without comparing raw PIDs across distinct VMs.
        baseline_daemon_identity: dict[CohortRole, tuple[int | None, int | None]] = {}

        for rec in sorted(
            records, key=lambda r: (r.cohort.value, r.turn_id, r.wall_timestamp)
        ):
            if rec.cohort == CohortRole.CONTROL:
                continue

            ctrl = control_map.get((rec.turn_id, rec.checkpoint_id))
            if rec.w6_report is not None and ctrl is not None and ctrl.w6_report is not None:
                self._sync_w6_control_comparison(rec, ctrl)

            # Record initial daemon identity on first healthy observation for this cohort
            if (
                rec.process is not None
                and rec.process.alive
                and rec.cohort not in baseline_daemon_identity
            ):
                baseline_daemon_identity[rec.cohort] = (
                    rec.process.pid,
                    rec.process.proc_starttime_ticks,
                )

            # 1. Loud lifecycle / command / HTTP / snapshot / rollback failures
            if rec.loud_error:
                ctrl_also_failed = bool(ctrl and ctrl.loud_error)
                if not ctrl_also_failed:
                    cat = BugCategory.CAT1
                    if rec.loud_error_stage in ("delete", "snapshot"):
                        cat = BugCategory.CAT5
                    elif rec.loud_error_stage == "rollback":
                        cat = BugCategory.CAT2
                    elif is_coarse_compute_ledger_workload(rec.workload_id):
                        cat = BugCategory.CAT1
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.LOUD,
                            severity=SeverityLevel.CRITICAL,
                            category=cat,
                            oracle_name="loud_lifecycle",
                            summary=f"Loud {rec.loud_error_stage or 'runtime'} error: {rec.loud_error}",
                            details={"stage": rec.loud_error_stage, "error": rec.loud_error},
                        )
                    )
                continue

            # 2. Control-plane visibility (cooldown-aware!), metadata, & Cat 5 deletion/snapshot leaks
            if rec.control_plane is not None:
                cp = rec.control_plane
                if (
                    cp.listed_while_paused is False
                    and not cp.autopause_delayed_by_cooldown
                    and cp.observed_state_before_wake in (None, "paused")
                ):
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT1,
                            oracle_name="paused_list_visibility",
                            summary="Confirmed-paused sandbox missing from /v2/sandboxes?state=paused list",
                            details={"observed_state": cp.observed_state_before_wake},
                        )
                    )
                if cp.metadata_preserved is False or cp.lifecycle_policy_preserved is False:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.LOW_RISK,
                            category=BugCategory.CAT2,
                            oracle_name="control_plane_metadata",
                            summary="Sandbox metadata or lifecycle policy mutated/lost across pause",
                            details={
                                "metadata_preserved": cp.metadata_preserved,
                                "lifecycle_policy_preserved": cp.lifecycle_policy_preserved,
                            },
                        )
                    )
                if cp.delete_from_paused_attempted and cp.delete_from_paused_ok is False:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.LOUD,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT5,
                            oracle_name="paused_delete_zombie",
                            summary=f"Failed to delete paused sandbox (zombie leak): {cp.delete_error}",
                            details={
                                "retries": cp.delete_retry_count,
                                "error": cp.delete_error,
                            },
                        )
                    )
                ctrl_snap_failed = bool(
                    ctrl
                    and ctrl.control_plane
                    and ctrl.control_plane.snapshot_cleanup_attempted
                    and ctrl.control_plane.snapshot_cleanup_ok is False
                )
                if (
                    cp.snapshot_cleanup_attempted
                    and cp.snapshot_cleanup_ok is False
                    and not ctrl_snap_failed
                ):
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.LOUD,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT5,
                            oracle_name="snapshot_cleanup_leak",
                            summary=f"Failed to delete snapshot template after pause/rollback: {cp.snapshot_cleanup_error}",
                            details={"error": cp.snapshot_cleanup_error},
                        )
                    )

            # 2B. Multi-signal unscheduled mid-turn autopause detector (masked by autoResume)
            ambush_issue = self._check_mid_turn_ambush_pause(rec, ctrl)
            if ambush_issue is not None:
                issues.append(ambush_issue)

            # 3. SQLite logical & PRAGMA integrity comparison vs. Control ①
            if rec.sqlite is not None:
                if not rec.sqlite.integrity_ok:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT2,
                            oracle_name="sqlite_integrity",
                            summary=f"SQLite PRAGMA integrity_check failed: {rec.sqlite.integrity_raw}",
                        )
                    )
                elif (
                    ctrl is not None
                    and ctrl.sqlite is not None
                    and ctrl.sqlite.integrity_ok
                    and rec.sqlite.logical_sha256 != ctrl.sqlite.logical_sha256
                ):
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT2,
                            oracle_name="sqlite_logical_diff",
                            summary="SQLite logical row contents diverged from Always-On Control ①",
                            details={
                                "expected_rows": ctrl.sqlite.table_row_counts,
                                "actual_rows": rec.sqlite.table_row_counts,
                                "expected_sha256": ctrl.sqlite.logical_sha256,
                                "actual_sha256": rec.sqlite.logical_sha256,
                            },
                        )
                    )

            # 4. Timestamp-free Git & workspace comparison vs. Control ①
            if rec.git_workspace is not None:
                gw = rec.git_workspace
                if not gw.git_fsck_ok:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT2,
                            oracle_name="git_fsck",
                            summary="git fsck reported repository object corruption after pause/resume",
                        )
                    )
                if ctrl is not None and ctrl.git_workspace is not None:
                    cgw = ctrl.git_workspace
                    if gw.file_tree_sha256 != cgw.file_tree_sha256:
                        issues.append(
                            DetectedIssue(
                                trial_id=rec.trial_id,
                                workload_id=rec.workload_id,
                                cohort=rec.cohort,
                                turn_id=rec.turn_id,
                                checkpoint_id=rec.checkpoint_id,
                                pause_cycle_index=rec.pause_cycle_index,
                                visibility=IssueVisibility.QUIET,
                                severity=SeverityLevel.CRITICAL,
                                category=BugCategory.CAT2,
                                oracle_name="workspace_file_manifest",
                                summary="Workspace file contents silently rolled back or diverged vs. Control ①",
                                details={
                                    "expected_tree": cgw.file_tree_sha256,
                                    "actual_tree": gw.file_tree_sha256,
                                },
                            )
                        )
                    elif (gw.pytest_passed, gw.pytest_failed, gw.pytest_errors) != (
                        cgw.pytest_passed,
                        cgw.pytest_failed,
                        cgw.pytest_errors,
                    ):
                        issues.append(
                            DetectedIssue(
                                trial_id=rec.trial_id,
                                workload_id=rec.workload_id,
                                cohort=rec.cohort,
                                turn_id=rec.turn_id,
                                checkpoint_id=rec.checkpoint_id,
                                pause_cycle_index=rec.pause_cycle_index,
                                visibility=IssueVisibility.QUIET,
                                severity=SeverityLevel.CRITICAL,
                                category=BugCategory.CAT2,
                                oracle_name="pytest_outcome_diff",
                                summary=(
                                    f"pytest outcome ({gw.pytest_passed}P/{gw.pytest_failed}F/{gw.pytest_errors}E) "
                                    f"diverged from Control ① ({cgw.pytest_passed}P/{cgw.pytest_failed}F/{cgw.pytest_errors}E)"
                                ),
                            )
                        )

            # 5. Process & in-memory continuity checks
            if rec.process is not None:
                pr = rec.process
                ctrl_alive = True if (ctrl is None or ctrl.process is None) else ctrl.process.alive
                if ctrl_alive and not pr.alive:
                    cat = (
                        BugCategory.CAT1
                        if rec.workload_id == WorkloadId.W2B_SILENT_LONG_COMPUTE
                        else BugCategory.CAT2
                    )
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=cat,
                            oracle_name="process_continuity_dead",
                            summary=f"In-sandbox daemon '{pr.daemon_name}' died or lost memory across pause/resume",
                        )
                    )
                elif pr.alive:
                    init_id = baseline_daemon_identity.get(rec.cohort)
                    ctrl_also_restarted = bool(
                        ctrl is not None
                        and ctrl.process is not None
                        and control_baseline_daemon is not None
                        and (ctrl.process.pid, ctrl.process.proc_starttime_ticks)
                        != control_baseline_daemon
                    )
                    if (
                        init_id
                        and init_id != (pr.pid, pr.proc_starttime_ticks)
                        and not ctrl_also_restarted
                    ):
                        issues.append(
                            DetectedIssue(
                                trial_id=rec.trial_id,
                                workload_id=rec.workload_id,
                                cohort=rec.cohort,
                                turn_id=rec.turn_id,
                                checkpoint_id=rec.checkpoint_id,
                                pause_cycle_index=rec.pause_cycle_index,
                                visibility=IssueVisibility.QUIET,
                                severity=SeverityLevel.CRITICAL,
                                category=BugCategory.CAT2,
                                oracle_name="process_stealth_reboot",
                                summary=(
                                    f"Daemon '{pr.daemon_name}' PID/starttime changed ({init_id} -> "
                                    f"{(pr.pid, pr.proc_starttime_ticks)}), indicating stealth reboot/RAM reset"
                                ),
                            )
                        )
                    if (
                        ctrl is not None
                        and ctrl.process is not None
                        and (
                            (
                                ctrl.process.ram_state_token is not None
                                and pr.ram_state_token != ctrl.process.ram_state_token
                            )
                            or (
                                ctrl.process.ram_counter is not None
                                and pr.ram_counter != ctrl.process.ram_counter
                            )
                        )
                    ):
                        issues.append(
                            DetectedIssue(
                                trial_id=rec.trial_id,
                                workload_id=rec.workload_id,
                                cohort=rec.cohort,
                                turn_id=rec.turn_id,
                                checkpoint_id=rec.checkpoint_id,
                                pause_cycle_index=rec.pause_cycle_index,
                                visibility=IssueVisibility.QUIET,
                                severity=SeverityLevel.CRITICAL,
                                category=BugCategory.CAT2,
                                oracle_name="in_memory_state_diff",
                                summary="In-memory daemon state/counter diverged from Control ①",
                                details={
                                    "expected_token": ctrl.process.ram_state_token,
                                    "actual_token": pr.ram_state_token,
                                    "expected_counter": ctrl.process.ram_counter,
                                    "actual_counter": pr.ram_counter,
                                },
                            )
                        )
                    ctrl_cpu = (
                        ctrl.process.cpu_busy_pct_idle
                        if (ctrl and ctrl.process and ctrl.process.cpu_busy_pct_idle is not None)
                        else 0.0
                    )
                    if (
                        pr.cpu_busy_pct_idle is not None
                        and pr.cpu_busy_pct_idle > 85.0
                        and ctrl_cpu < 25.0
                    ):
                        issues.append(
                            DetectedIssue(
                                trial_id=rec.trial_id,
                                workload_id=rec.workload_id,
                                cohort=rec.cohort,
                                turn_id=rec.turn_id,
                                checkpoint_id=rec.checkpoint_id,
                                pause_cycle_index=rec.pause_cycle_index,
                                visibility=IssueVisibility.QUIET,
                                severity=SeverityLevel.LOW_RISK,
                                category=BugCategory.CAT3,
                                oracle_name="post_resume_cpu_spin",
                                summary=f"Idle daemon spinning at {pr.cpu_busy_pct_idle:.1f}% CPU after resume",
                            )
                        )

            # 6. Custom computation digest comparison (e.g., W2A / W2B DataFrame/matrix digest)
            if (
                rec.custom_digest is not None
                and ctrl is not None
                and ctrl.custom_digest is not None
                and rec.custom_digest != ctrl.custom_digest
            ):
                cat = (
                    BugCategory.CAT1
                    if rec.workload_id == WorkloadId.W2B_SILENT_LONG_COMPUTE
                    else BugCategory.CAT2
                )
                issues.append(
                    DetectedIssue(
                        trial_id=rec.trial_id,
                        workload_id=rec.workload_id,
                        cohort=rec.cohort,
                        turn_id=rec.turn_id,
                        checkpoint_id=rec.checkpoint_id,
                        pause_cycle_index=rec.pause_cycle_index,
                        visibility=IssueVisibility.QUIET,
                        severity=SeverityLevel.CRITICAL,
                        category=cat,
                        oracle_name="custom_computation_digest",
                        summary="In-memory DataFrame/computation checksum diverged from Control ①",
                        details={
                            "expected_digest": ctrl.custom_digest,
                            "actual_digest": rec.custom_digest,
                        },
                    )
                )

            # 7. Structural stdout stream invariants (never comparing absolute SEQ numbers)
            if rec.stream is not None:
                st = rec.stream
                if not st.contiguous_monotonic or st.garbled_lines > 0:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT4,
                            oracle_name="stream_sequence_gap",
                            summary="Stdout stream dropped/skipped SEQ numbers or emitted garbled frames",
                            details={
                                "observed_sample": st.observed_seqs[:12],
                                "garbled_lines": st.garbled_lines,
                            },
                        )
                    )
                elif not st.reconnect_readable or not st.advancing_after_resume:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT4,
                            oracle_name="stream_post_resume_stall",
                            summary=(
                                "Stdout stream stalled after resume / fresh subscriber blocked "
                                "while new commands still execute"
                            ),
                            details={
                                "advancing_after_resume": st.advancing_after_resume,
                                "reconnect_readable": st.reconnect_readable,
                                "error": st.error,
                            },
                        )
                    )

            # 8. Dual-point clock (+0s vs. +10s settled), timer wakeup, & HTTPS/TLS check
            if rec.clock_tls is not None:
                ct = rec.clock_tls
                target_s = max(0.1, ct.timer_sleep_target_seconds or 1.0)
                if ct.timer_sleep_actual_seconds is not None and (
                    ct.timer_sleep_actual_seconds > max(5.0, target_s * 5.0)
                    or ct.timer_sleep_actual_seconds < target_s * 0.2
                ):
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT3,
                            oracle_name="timer_wakeup_anomaly",
                            summary=(
                                f"Guest sleep({target_s:.2f}s) took {ct.timer_sleep_actual_seconds:.2f}s "
                                "after resume (timer broken or misfired)"
                            ),
                        )
                    )

                skew0_bad = (
                    ct.skew_at_0s_seconds is not None
                    and ct.skew_at_0s_seconds > self.clock_skew_threshold
                )
                settled_bad = (
                    ct.skew_settled_seconds is not None
                    and ct.skew_settled_seconds > self.clock_skew_threshold
                )
                if settled_bad:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT4,
                            oracle_name="persistent_clock_drift",
                            summary=(
                                f"Guest clock remained skewed by {ct.skew_settled_seconds:.2f}s "
                                f"at +{ct.settled_offset_seconds or 10.0}s post-resume"
                            ),
                            details={
                                "skew_0s": ct.skew_at_0s_seconds,
                                "skew_settled": ct.skew_settled_seconds,
                            },
                        )
                    )
                elif skew0_bad:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.LOW_RISK,
                            category=BugCategory.CAT4,
                            oracle_name="transient_clock_lag_0s",
                            summary=(
                                f"Immediate +0s post-resume clock skew {ct.skew_at_0s_seconds:.2f}s "
                                f"(settled to {ct.skew_settled_seconds or 0.0:.2f}s later)"
                            ),
                        )
                    )

                ctrl_tls_ok = (
                    ctrl.clock_tls.tls_check_ok
                    if (ctrl and ctrl.clock_tls and ctrl.clock_tls.tls_check_attempted)
                    else None
                )
                if ct.tls_check_attempted and ct.tls_check_ok is False and ctrl_tls_ok is not False:
                    issues.append(
                        DetectedIssue(
                            trial_id=rec.trial_id,
                            workload_id=rec.workload_id,
                            cohort=rec.cohort,
                            turn_id=rec.turn_id,
                            checkpoint_id=rec.checkpoint_id,
                            pause_cycle_index=rec.pause_cycle_index,
                            visibility=IssueVisibility.QUIET,
                            severity=SeverityLevel.CRITICAL,
                            category=BugCategory.CAT4,
                            oracle_name="post_resume_https_tls",
                            summary=f"Outbound HTTPS/TLS handshake failed after resume: {ct.tls_error}",
                        )
                    )

            # 9. Time-sliced network reachability + dual-layer IP correlation
            if rec.network is not None and rec.network.probes:
                net = rec.network
                in_results = [p.inbound_ok for p in net.probes if p.inbound_ok is not None]
                ip_note = (
                    f"guest_ip_changed={net.ip_changed}, "
                    f"host_ip_changed={net.host_routing_ip_changed} "
                    f"({net.pre_pause_host_routing_ip} -> {net.post_resume_host_routing_ip})"
                )
                if in_results:
                    if not any(in_results):
                        issues.append(
                            DetectedIssue(
                                trial_id=rec.trial_id,
                                workload_id=rec.workload_id,
                                cohort=rec.cohort,
                                turn_id=rec.turn_id,
                                checkpoint_id=rec.checkpoint_id,
                                pause_cycle_index=rec.pause_cycle_index,
                                visibility=IssueVisibility.QUIET,
                                severity=SeverityLevel.CRITICAL,
                                category=BugCategory.CAT4,
                                oracle_name="post_resume_inbound_blackout",
                                summary=f"Inbound service unreachable across all post-resume slices ({ip_note})",
                                details={
                                    "guest_ip_changed": net.ip_changed,
                                    "host_routing_ip_changed": net.host_routing_ip_changed,
                                    "pre_host_ip": net.pre_pause_host_routing_ip,
                                    "post_host_ip": net.post_resume_host_routing_ip,
                                },
                            )
                        )
                    elif not all(in_results) and in_results[-1] is True:
                        failed_offs = [
                            p.offset_seconds for p in net.probes if p.inbound_ok is False
                        ]
                        issues.append(
                            DetectedIssue(
                                trial_id=rec.trial_id,
                                workload_id=rec.workload_id,
                                cohort=rec.cohort,
                                turn_id=rec.turn_id,
                                checkpoint_id=rec.checkpoint_id,
                                pause_cycle_index=rec.pause_cycle_index,
                                visibility=IssueVisibility.QUIET,
                                severity=SeverityLevel.LOW_RISK,
                                category=BugCategory.CAT4,
                                oracle_name="transient_network_blackout",
                                summary=f"Transient inbound blackout at offsets {failed_offs}s before recovery ({ip_note})",
                            )
                        )

            # 10. Workload 4: External persistent connection pool 4-tier Oracle
            if rec.long_conn is not None:
                issues.extend(self._compare_long_conn(rec, ctrl))

            # 11. Workload 3: Playwright / Chromium GUI differential Oracle
            if rec.browser_gui is not None:
                issues.extend(self._compare_browser_gui(rec, ctrl))

            # 12. Independent final deliverable & external side-effect ledger Oracle (W4, W2B, W2B_RETRY)
            if rec.deliverable is not None:
                issues.extend(self._compare_deliverable(rec, ctrl))

        return issues

    def _check_mid_turn_ambush_pause(
        self, rec: CheckpointRecord, ctrl: CheckpointRecord | None
    ) -> DetectedIssue | None:
        """Detect unscheduled mid-turn autopauses, strictly separating confirmed vs. suspected.

        - Trigger A (`confirmed_mid_turn_autopause` — emits Cat1 issue & enters Actual Pauses):
          hard lifecycle or network-identity shift inside the active turn (`state == paused`,
          `startedAt` change, or intra-turn `host_routing_ip` drift).
        - Trigger B only (`suspected_mid_turn_autopause` — separate diagnostic ledger, excluded
          from Actual Pauses denominator): latency-only post-warm spike (`>100ms` & `>10x`
          Control ① & warm baseline) without observed IP/control-plane delta.
        """
        mta = rec.mid_turn_activity
        net = rec.network
        if mta is None and net is None:
            return None

        confirmed_triggers: list[str] = []
        latency_triggers: list[str] = []
        details: dict[str, object] = {}

        if mta is not None:
            if mta.turn_end_state == "paused":
                confirmed_triggers.append("turn_ended_in_paused_state")
            if (
                mta.turn_warm_started_at
                and mta.turn_end_started_at
                and mta.turn_warm_started_at != mta.turn_end_started_at
            ):
                confirmed_triggers.append("startedAt_shifted_mid_turn")
            if (
                mta.turn_warm_host_ip
                and mta.turn_end_host_ip
                and mta.turn_warm_host_ip != mta.turn_end_host_ip
            ):
                confirmed_triggers.append(
                    f"host_routing_ip_shifted_mid_turn({mta.turn_warm_host_ip}->{mta.turn_end_host_ip})"
                )
            details["end_at_changed"] = bool(
                mta.turn_warm_end_at
                and mta.turn_end_end_at
                and mta.turn_warm_end_at != mta.turn_end_end_at
            )

        autopause_cohort = (
            mta.autopause_enabled_cohort
            if mta is not None
            else (rec.cohort == CohortRole.IN_THE_WILD)
        )

        # Post-warm relative cold-wake latency jump (> 100ms AND > 10x Control ① & warm baseline)
        if autopause_cohort:
            if net is not None and len(net.probes) >= 2:
                warm_lat = net.probes[0].inbound_latency_ms
                ctrl_probes = (
                    ctrl.network.probes
                    if (ctrl is not None and ctrl.network is not None)
                    else []
                )
                for idx, p in enumerate(net.probes[1:], start=1):
                    lat = p.inbound_latency_ms
                    if lat is None or lat <= 100.0:
                        continue
                    ctrl_lat = (
                        ctrl_probes[idx].inbound_latency_ms
                        if (idx < len(ctrl_probes) and ctrl_probes[idx].inbound_latency_ms is not None)
                        else (warm_lat or 3.0)
                    )
                    if (
                        ctrl_lat < 50.0
                        and lat > 10.0 * max(1.0, ctrl_lat)
                        and (warm_lat is None or lat > 10.0 * max(1.0, warm_lat))
                    ):
                        latency_triggers.append(
                            f"probe_+{p.offset_seconds}s_cold_wake_spike({lat:.1f}ms_vs_ctrl_{ctrl_lat:.1f}ms)"
                        )
                        details["spike_offset_s"] = p.offset_seconds
                        details["spike_latency_ms"] = lat
                        details["ctrl_latency_ms"] = ctrl_lat
                        break

            if not latency_triggers and mta is not None and mta.subsequent_step_latencies_ms:
                warm_step = mta.warm_step_latency_ms
                ctrl_subs = (
                    ctrl.mid_turn_activity.subsequent_step_latencies_ms
                    if (ctrl is not None and ctrl.mid_turn_activity is not None)
                    else []
                )
                for idx, lat in enumerate(mta.subsequent_step_latencies_ms):
                    if lat <= 100.0:
                        continue
                    ctrl_lat = ctrl_subs[idx] if idx < len(ctrl_subs) else (warm_step or 5.0)
                    if (
                        ctrl_lat < 50.0
                        and lat > 10.0 * max(1.0, ctrl_lat)
                        and (warm_step is None or lat > 10.0 * max(1.0, warm_step))
                    ):
                        latency_triggers.append(
                            f"intra_turn_step_{idx + 1}_cold_wake_spike({lat:.1f}ms_vs_ctrl_{ctrl_lat:.1f}ms)"
                        )
                        details["spike_latency_ms"] = lat
                        details["ctrl_latency_ms"] = ctrl_lat
                        break

        if not confirmed_triggers:
            if latency_triggers:
                if rec.mid_turn_activity is None:
                    from pause_bench.models import MidTurnActivityObservation

                    rec.mid_turn_activity = MidTurnActivityObservation(
                        autopause_enabled_cohort=autopause_cohort,
                        confirmed_mid_turn_autopause=False,
                        suspected_mid_turn_autopause=True,
                        suspected_latency_spikes=latency_triggers,
                    )
                else:
                    rec.mid_turn_activity.confirmed_mid_turn_autopause = False
                    rec.mid_turn_activity.suspected_mid_turn_autopause = True
                    rec.mid_turn_activity.suspected_latency_spikes = list(latency_triggers)
            return None

        if rec.mid_turn_activity is None:
            from pause_bench.models import MidTurnActivityObservation

            rec.mid_turn_activity = MidTurnActivityObservation(
                autopause_enabled_cohort=autopause_cohort,
                confirmed_mid_turn_autopause=True,
                suspected_mid_turn_autopause=False,
                confirmed_lifecycle_triggers=list(confirmed_triggers),
            )
        else:
            rec.mid_turn_activity.confirmed_mid_turn_autopause = True
            rec.mid_turn_activity.suspected_mid_turn_autopause = False
            rec.mid_turn_activity.confirmed_lifecycle_triggers = list(confirmed_triggers)
            rec.mid_turn_activity.suspected_latency_spikes = []

        all_evidence = confirmed_triggers + latency_triggers
        details["confirmed_triggers"] = confirmed_triggers
        details["corroborating_latency_spikes"] = latency_triggers
        return DetectedIssue(
            trial_id=rec.trial_id,
            workload_id=rec.workload_id,
            cohort=rec.cohort,
            turn_id=rec.turn_id,
            checkpoint_id=rec.checkpoint_id,
            pause_cycle_index=rec.pause_cycle_index,
            visibility=IssueVisibility.QUIET,
            severity=SeverityLevel.LOW_RISK,
            category=BugCategory.CAT1,
            oracle_name="confirmed_mid_turn_autopause",
            summary=(
                "Confirmed mid-turn pause/auto-resume during active turn: "
                + ", ".join(all_evidence)
            ),
            details=details,
        )

    def _compare_long_conn(
        self, rec: CheckpointRecord, ctrl: CheckpointRecord | None
    ) -> list[DetectedIssue]:
        out: list[DetectedIssue] = []
        lc = rec.long_conn
        assert lc is not None
        ctrl_lc = ctrl.long_conn if ctrl is not None else None
        ctrl_by_name = {
            c.channel_name: c for c in (ctrl_lc.channels if ctrl_lc else [])
        }
        ip_ctx = (
            f"host_ip_changed={lc.host_routing_ip_changed} "
            f"({lc.pre_pause_host_routing_ip} -> {lc.post_resume_host_routing_ip})"
        )

        for ch in lc.channels:
            c_ref = ctrl_by_name.get(ch.channel_name)
            ctrl_healthy = (
                True
                if c_ref is None
                else (
                    c_ref.verdict == SocketPostResumeVerdict.SEAMLESS_ALIVE
                    and c_ref.new_conn_ok
                    and c_ref.payload_digest_ok
                )
            )
            if not ctrl_healthy:
                continue

            if not ch.new_conn_ok:
                out.append(
                    DetectedIssue(
                        trial_id=rec.trial_id,
                        workload_id=rec.workload_id,
                        cohort=rec.cohort,
                        turn_id=rec.turn_id,
                        checkpoint_id=rec.checkpoint_id,
                        pause_cycle_index=rec.pause_cycle_index,
                        visibility=IssueVisibility.LOUD,
                        severity=SeverityLevel.CRITICAL,
                        category=BugCategory.CAT4,
                        oracle_name="w4_post_resume_new_conn_broken",
                        summary=(
                            f"Channel '{ch.channel_name}' failed even on fresh post-resume connection "
                            f"({ch.new_conn_error}; {ip_ctx})"
                        ),
                        details={
                            "channel": ch.channel_name,
                            "new_conn_error": ch.new_conn_error,
                            "host_routing_ip_changed": lc.host_routing_ip_changed,
                        },
                    )
                )
                continue

            if not ch.payload_digest_ok:
                out.append(
                    DetectedIssue(
                        trial_id=rec.trial_id,
                        workload_id=rec.workload_id,
                        cohort=rec.cohort,
                        turn_id=rec.turn_id,
                        checkpoint_id=rec.checkpoint_id,
                        pause_cycle_index=rec.pause_cycle_index,
                        visibility=IssueVisibility.QUIET,
                        severity=SeverityLevel.CRITICAL,
                        category=BugCategory.CAT4,
                        oracle_name="w4_longconn_payload_corrupt",
                        summary=f"Channel '{ch.channel_name}' returned corrupted/mismatched payload digest after resume ({ip_ctx})",
                        details={
                            "channel": ch.channel_name,
                            "host_routing_ip_changed": lc.host_routing_ip_changed,
                        },
                    )
                )
                continue

            # < 1.0s clean RST/EOF with immediate reconnect (or unverified fallback peek) is NOT a bug!
            if ch.verdict in (
                SocketPostResumeVerdict.SEAMLESS_ALIVE,
                SocketPostResumeVerdict.UNVERIFIED_IDLE_POLL,
                SocketPostResumeVerdict.FAST_RESET_BOUNDARY,
            ):
                continue

            if ch.verdict == SocketPostResumeVerdict.SLOW_RECOVERY:
                out.append(
                    DetectedIssue(
                        trial_id=rec.trial_id,
                        workload_id=rec.workload_id,
                        cohort=rec.cohort,
                        turn_id=rec.turn_id,
                        checkpoint_id=rec.checkpoint_id,
                        pause_cycle_index=rec.pause_cycle_index,
                        visibility=IssueVisibility.QUIET,
                        severity=SeverityLevel.LOW_RISK,
                        category=BugCategory.CAT4,
                        oracle_name="w4_longconn_slow_recovery",
                        summary=(
                            f"Channel '{ch.channel_name}' stalled {ch.reused_elapsed_ms:.0f}ms (1–5s) "
                            f"before recovery ({ch.reused_error or 'delayed'}; {ip_ctx})"
                        ),
                        details={
                            "channel": ch.channel_name,
                            "reused_elapsed_ms": ch.reused_elapsed_ms,
                            "reused_error": ch.reused_error,
                            "host_routing_ip_changed": lc.host_routing_ip_changed,
                        },
                    )
                )
            elif ch.verdict == SocketPostResumeVerdict.SILENT_BLACKHOLE:
                out.append(
                    DetectedIssue(
                        trial_id=rec.trial_id,
                        workload_id=rec.workload_id,
                        cohort=rec.cohort,
                        turn_id=rec.turn_id,
                        checkpoint_id=rec.checkpoint_id,
                        pause_cycle_index=rec.pause_cycle_index,
                        visibility=IssueVisibility.QUIET,
                        severity=SeverityLevel.CRITICAL,
                        category=BugCategory.CAT4,
                        oracle_name="w4_longconn_blackhole",
                        summary=(
                            f"Channel '{ch.channel_name}' blackholed for {ch.reused_elapsed_ms:.0f}ms (>=5s) "
                            f"without RST ({ch.reused_error or 'timeout'}; {ip_ctx})"
                        ),
                        details={
                            "channel": ch.channel_name,
                            "reused_elapsed_ms": ch.reused_elapsed_ms,
                            "reused_error": ch.reused_error,
                            "host_routing_ip_changed": lc.host_routing_ip_changed,
                            "pre_host_ip": lc.pre_pause_host_routing_ip,
                            "post_host_ip": lc.post_resume_host_routing_ip,
                        },
                    )
                )

        ctrl_in_ok = True if ctrl_lc is None else (ctrl_lc.inbound_proxy_ok is not False)
        if lc.inbound_proxy_ok is False and ctrl_in_ok:
            out.append(
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.LOUD,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT4,
                    oracle_name="w4_inbound_proxy_stale_route",
                    summary=(
                        f"Inbound proxy connection failed with status={lc.inbound_proxy_status} "
                        f"after resume ({ip_ctx})"
                    ),
                    details={
                        "inbound_status": lc.inbound_proxy_status,
                        "host_routing_ip_changed": lc.host_routing_ip_changed,
                    },
                )
            )
        return out

    def _compare_browser_gui(
        self, rec: CheckpointRecord, ctrl: CheckpointRecord | None
    ) -> list[DetectedIssue]:
        out: list[DetectedIssue] = []
        bg = rec.browser_gui
        assert bg is not None
        ctrl_bg = ctrl.browser_gui if ctrl is not None else None
        if ctrl_bg is not None and (not ctrl_bg.cdp_alive or ctrl_bg.renderer_crashed):
            return out

        if not bg.cdp_alive or bg.renderer_crashed:
            out.append(
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.LOUD,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT2,
                    oracle_name="w3_chromium_or_cdp_crash",
                    summary=f"Playwright CDP or Chromium renderer crashed across pause/resume: {bg.error or 'dead'}",
                    details={"cdp_alive": bg.cdp_alive, "renderer_crashed": bg.renderer_crashed, "error": bg.error},
                )
            )
            return out

        if not bg.cookie_ok or (
            ctrl_bg is not None
            and (
                bg.indexed_db_count != ctrl_bg.indexed_db_count
                or bg.local_storage_count != ctrl_bg.local_storage_count
            )
        ):
            out.append(
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT2,
                    oracle_name="w3_browser_storage_loss",
                    summary="Browser session Cookie, localStorage, or IndexedDB state diverged from Control ①",
                    details={
                        "cookie_ok": bg.cookie_ok,
                        "expected_idb": ctrl_bg.indexed_db_count if ctrl_bg else None,
                        "actual_idb": bg.indexed_db_count,
                        "expected_ls": ctrl_bg.local_storage_count if ctrl_bg else None,
                        "actual_ls": bg.local_storage_count,
                    },
                )
            )
        elif ctrl_bg is not None and (
            (ctrl_bg.canvas_sha256 and bg.canvas_sha256 != ctrl_bg.canvas_sha256)
            or (ctrl_bg.gui_state_digest and bg.gui_state_digest != ctrl_bg.gui_state_digest)
        ):
            out.append(
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT2,
                    oracle_name="w3_gui_dom_or_canvas_divergence",
                    summary="Browser DOM tree or HTML5 Canvas pixel hash diverged from Control ①",
                    details={
                        "expected_canvas": ctrl_bg.canvas_sha256,
                        "actual_canvas": bg.canvas_sha256,
                        "expected_digest": ctrl_bg.gui_state_digest,
                        "actual_digest": bg.gui_state_digest,
                    },
                )
            )

        if not bg.timer_advancing and (ctrl_bg is None or ctrl_bg.timer_advancing):
            out.append(
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT3,
                    oracle_name="w3_browser_timer_frozen",
                    summary="Chromium JS setInterval timer stalled/froze after resume",
                )
            )

        if not bg.ws_advancing and (ctrl_bg is None or ctrl_bg.ws_advancing):
            out.append(
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT4,
                    oracle_name="w3_browser_websocket_stalled",
                    summary="In-page WebSocket stream stopped receiving updates after resume",
                )
            )

        return out

    def _compare_deliverable(
        self, rec: CheckpointRecord, ctrl: CheckpointRecord | None
    ) -> list[DetectedIssue]:
        """Verify end-to-end final deliverable & external side-effect ledger against independent ground truth."""
        dl = rec.deliverable
        if dl is None:
            return []
        if (
            ctrl is not None
            and ctrl.deliverable is not None
            and not ctrl.deliverable.deliverable_matches
        ):
            return []

        if dl.deliverable_matches and not dl.duplicate_side_effect:
            return []

        if rec.workload_id == WorkloadId.W5_UNMODIFIED_MCP_SDK:
            return [
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT4,
                    oracle_name="w5_deliverable_completeness_mismatch",
                    summary=(
                        f"Stock MCP SDK workflow incomplete/diverged at 500ms deadline "
                        f"(sdk_tool_calls_ok={dl.sdk_tool_calls_ok}, "
                        f"delivered_500ms={len(dl.delivered_at_500ms_event_ids)}/{len(dl.published_event_ids)}, "
                        f"missing={dl.missing_at_500ms_event_ids}, "
                        f"duplicates={dl.duplicate_at_500ms_event_ids}, "
                        f"unexpected={dl.unexpected_at_500ms_event_ids}, "
                        f"order_ok={dl.event_order_preserved_at_500ms}, "
                        f"commits={dl.committed_turn_ids} vs {dl.expected_turn_ids}, "
                        f"late_after_500ms={dl.late_arrived_after_500ms_event_ids})"
                    ),
                    details={
                        "deliverable_name": dl.deliverable_name,
                        "mcp_sdk_version": dl.mcp_sdk_version,
                        "negotiated_protocol_version": dl.negotiated_protocol_version,
                        "sdk_tool_calls_ok": dl.sdk_tool_calls_ok,
                        "sdk_tool_calls_succeeded": dl.sdk_tool_calls_succeeded,
                        "expected_tool_calls": dl.expected_tool_calls,
                        "published_event_ids": dl.published_event_ids,
                        "delivered_at_500ms_event_ids": dl.delivered_at_500ms_event_ids,
                        "missing_at_500ms_event_ids": dl.missing_at_500ms_event_ids,
                        "duplicate_at_500ms_event_ids": dl.duplicate_at_500ms_event_ids,
                        "unexpected_at_500ms_event_ids": dl.unexpected_at_500ms_event_ids,
                        "event_order_preserved_at_500ms": dl.event_order_preserved_at_500ms,
                        "delivered_after_followup_event_ids": dl.delivered_after_followup_event_ids,
                        "late_arrived_after_500ms_event_ids": dl.late_arrived_after_500ms_event_ids,
                        "committed_turn_ids": dl.committed_turn_ids,
                        "expected_turn_ids": dl.expected_turn_ids,
                        "checkpoints_exact": dl.checkpoints_exact,
                    },
                )
            ]

        if dl.duplicate_side_effect:
            return [
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT1,
                    oracle_name="w2b_silent_duplicate_side_effect",
                    summary=(
                        "Silent duplicate external side-effect after retry: "
                        f"external_ledger_total={dl.external_ledger_total} "
                        f"(entries={dl.external_ledger_entries}) vs expected={dl.expected_ledger_total} "
                        f"({dl.notes or dl.deliverable_name})"
                    ),
                    details={
                        "deliverable_name": dl.deliverable_name,
                        "external_ledger_total": dl.external_ledger_total,
                        "expected_ledger_total": dl.expected_ledger_total,
                        "external_ledger_entries": dl.external_ledger_entries,
                    },
                )
            ]

        if rec.workload_id == WorkloadId.W4_EXTERNAL_LONGCONN:
            return [
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT4,
                    oracle_name="w4_deliverable_sum_mismatch",
                    summary=(
                        "End-to-end deliverable sum diverged from HostPeerHub ground truth despite agent completion: "
                        f"agent_reported_sum={dl.agent_reported_sum} != "
                        f"expected_deliverable_sum={dl.expected_deliverable_sum} ({dl.notes or ''})"
                    ),
                    details={
                        "deliverable_name": dl.deliverable_name,
                        "agent_reported_sum": dl.agent_reported_sum,
                        "expected_deliverable_sum": dl.expected_deliverable_sum,
                        "external_ledger_total": dl.external_ledger_total,
                    },
                )
            ]

        if rec.workload_id == WorkloadId.W6_PAPERMILL_SKLEARN_REPORT:
            w6 = rec.w6_report
            g_obs = w6.observation_3_guest_ipynb_report if w6 is not None else None
            cls_obs = w6.observation_4_outcome_classification if w6 is not None else None
            return [
                DetectedIssue(
                    trial_id=rec.trial_id,
                    workload_id=rec.workload_id,
                    cohort=rec.cohort,
                    turn_id=rec.turn_id,
                    checkpoint_id=rec.checkpoint_id,
                    pause_cycle_index=rec.pause_cycle_index,
                    visibility=IssueVisibility.QUIET,
                    severity=SeverityLevel.CRITICAL,
                    category=BugCategory.CAT1,
                    oracle_name="w6_report_deliverable_mismatch",
                    summary=(
                        "Stock papermill + scikit-learn 1.9.1 report failed verification despite caller success: "
                        f"cells={g_obs.executed_code_cells if g_obs else dl.agent_reported_sum}/"
                        f"{g_obs.total_code_cells if g_obs else dl.expected_deliverable_sum}, "
                        f"errors={g_obs.error_output_cells if g_obs else '?'}, "
                        f"failures={g_obs.grader_failures if g_obs else dl.notes}"
                    ),
                    details={
                        "deliverable_name": dl.deliverable_name,
                        "outcome_class": cls_obs.outcome_class if cls_obs else None,
                        "executed_code_cells": g_obs.executed_code_cells if g_obs else None,
                        "total_code_cells": g_obs.total_code_cells if g_obs else None,
                        "error_output_cells": g_obs.error_output_cells if g_obs else None,
                        "grader_failures": g_obs.grader_failures if g_obs else [],
                        "matches_control_report": g_obs.matches_control_report if g_obs else None,
                    },
                )
            ]

        return [
            DetectedIssue(
                trial_id=rec.trial_id,
                workload_id=rec.workload_id,
                cohort=rec.cohort,
                turn_id=rec.turn_id,
                checkpoint_id=rec.checkpoint_id,
                pause_cycle_index=rec.pause_cycle_index,
                visibility=IssueVisibility.QUIET,
                severity=SeverityLevel.CRITICAL,
                category=BugCategory.CAT2,
                oracle_name="deliverable_ground_truth_mismatch",
                summary=(
                    f"Deliverable '{dl.deliverable_name}' diverged from external ground truth: "
                    f"reported={dl.agent_reported_sum}, expected={dl.expected_deliverable_sum}, "
                    f"ledger={dl.external_ledger_total}"
                ),
                details=dl.model_dump(),
            )
        ]

    def _sync_w6_control_comparison(
        self, rec: CheckpointRecord, ctrl: CheckpointRecord
    ) -> None:
        """Compare W6 treatment .ipynb outputs against Pilot 1 / Cohort ① Always-On Control."""
        if rec.w6_report is None or ctrl.w6_report is None:
            return
        g_tr = rec.w6_report.observation_3_guest_ipynb_report
        g_ctrl = ctrl.w6_report.observation_3_guest_ipynb_report
        if g_ctrl.report_grade != GroundTruthVerdict.CORRECT:
            return

        auc_match = len(g_tr.breast_cancer_tol_roc_auc) == len(
            g_ctrl.breast_cancer_tol_roc_auc
        ) and all(
            k in g_tr.breast_cancer_tol_roc_auc
            and abs(g_tr.breast_cancer_tol_roc_auc[k] - v) <= 0.002
            for k, v in g_ctrl.breast_cancer_tol_roc_auc.items()
        )
        matches_ctrl = (
            g_tr.file_exists
            and g_tr.valid_nbformat_json
            and g_tr.executed_code_cells == g_ctrl.executed_code_cells
            and g_tr.error_output_cells == 0
            and g_tr.diabetes_sfm_features == g_ctrl.diabetes_sfm_features
            and g_tr.diabetes_sfs_forward_features == g_ctrl.diabetes_sfs_forward_features
            and g_tr.diabetes_sfs_backward_features == g_ctrl.diabetes_sfs_backward_features
            and g_tr.breast_cancer_tol_features == g_ctrl.breast_cancer_tol_features
            and auc_match
        )
        g_tr.matches_control_report = matches_ctrl
        if not matches_ctrl and g_tr.report_grade == GroundTruthVerdict.CORRECT:
            from pause_bench.workloads.w6_papermill_sklearn import classify_w6_outcome

            g_tr.report_grade = GroundTruthVerdict.WRONG
            g_tr.grader_failures.append("diverged_from_control_report")
            if rec.deliverable is not None:
                rec.deliverable.deliverable_matches = False
            rec.w6_report.observation_4_outcome_classification = classify_w6_outcome(
                rec.w6_report.observation_1_lifecycle_and_overlap,
                rec.w6_report.observation_2_foreground_caller,
                g_tr,
            )
