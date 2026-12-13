"""Unit tests verifying false-positive-proof differential oracles & W2A/W2B split stats."""

from __future__ import annotations

from pause_bench.models import (
    BugCategory,
    CheckpointRecord,
    ClockTlsObservation,
    CohortRole,
    CohortTrialMetrics,
    ControlPlaneObservation,
    IssueVisibility,
    ProcessContinuityObservation,
    SeverityLevel,
    SQLiteObservation,
    TrialReport,
    WorkloadId,
)
from pause_bench.oracles.comparator import DifferentialComparator
from pause_bench.oracles.invariants import evaluate_stream_lines
from pause_bench.runner import compute_aggregates


def test_different_pids_across_vms_no_false_positive_but_stealth_reboot_caught():
    comp = DifferentialComparator()

    records = [
        # Turn 0: Control PID=101, Injector PID=245 (different VM PIDs -> totally normal!)
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W1_CODING_DEVSERVER,
            cohort=CohortRole.CONTROL,
            turn_id=0,
            checkpoint_id="t0",
            wall_timestamp=1.0,
            process=ProcessContinuityObservation(
                daemon_name="fastapi",
                alive=True,
                pid=101,
                proc_starttime_ticks=500,
                ram_state_token="tok-a",
                ram_counter=1,
            ),
            sqlite=SQLiteObservation(
                db_path="/db", integrity_ok=True, logical_sha256="sha-same"
            ),
            stream=evaluate_stream_lines("s", ["SEQ=80", "SEQ=81", "SEQ=82"]),
        ),
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W1_CODING_DEVSERVER,
            cohort=CohortRole.INJECTOR,
            turn_id=0,
            checkpoint_id="t0",
            wall_timestamp=1.1,
            process=ProcessContinuityObservation(
                daemon_name="fastapi",
                alive=True,
                pid=245,
                proc_starttime_ticks=910,
                ram_state_token="tok-a",
                ram_counter=1,
            ),
            sqlite=SQLiteObservation(
                db_path="/db", integrity_ok=True, logical_sha256="sha-same"
            ),
            # Different absolute SEQ numbers than Control -> must NOT trigger false positive!
            stream=evaluate_stream_lines("s", ["SEQ=12", "SEQ=13", "SEQ=14"]),
        ),
        # Turn 1: Healthy resume (Injector keeps PID 245 & starttime 910, lower absolute SEQ=15..17)
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W1_CODING_DEVSERVER,
            cohort=CohortRole.CONTROL,
            turn_id=1,
            checkpoint_id="t1",
            wall_timestamp=5.0,
            process=ProcessContinuityObservation(
                daemon_name="fastapi",
                alive=True,
                pid=101,
                proc_starttime_ticks=500,
                ram_state_token="tok-b",
                ram_counter=2,
            ),
        ),
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W1_CODING_DEVSERVER,
            cohort=CohortRole.INJECTOR,
            turn_id=1,
            checkpoint_id="t1",
            pause_cycle_index=1,
            wall_timestamp=12.0,
            process=ProcessContinuityObservation(
                daemon_name="fastapi",
                alive=True,
                pid=245,
                proc_starttime_ticks=910,
                ram_state_token="tok-b",
                ram_counter=2,
            ),
            stream=evaluate_stream_lines(
                "s",
                ["SEQ=18", "SEQ=19", "SEQ=20"],
                expect_advancing_after_resume=True,
                is_reconnected_subscriber=True,
            ),
        ),
    ]
    assert comp.compare_trial(records) == []

    # Turn 2: Simulate stealth disk-only fallback reboot (PID 245 -> PID 18) + dead reconnected stream!
    records.append(
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W1_CODING_DEVSERVER,
            cohort=CohortRole.INJECTOR,
            turn_id=2,
            checkpoint_id="t2",
            pause_cycle_index=2,
            wall_timestamp=25.0,
            process=ProcessContinuityObservation(
                daemon_name="fastapi",
                alive=True,
                pid=18,
                proc_starttime_ticks=1500,
                ram_state_token="tok-reset",
                ram_counter=0,
            ),
            stream=evaluate_stream_lines(
                "s",
                [],
                expect_advancing_after_resume=True,
                is_reconnected_subscriber=True,
            ),
        )
    )
    issues = comp.compare_trial(records)
    names = {i.oracle_name for i in issues}
    assert "process_stealth_reboot" in names
    assert "stream_post_resume_stall" in names
    assert all(i.visibility == IssueVisibility.QUIET for i in issues)


def test_dual_point_clock_and_zombie_delete_classification():
    comp = DifferentialComparator(clock_skew_threshold_seconds=5.0)
    recs = [
        # Transient +0s clock lag (18s at +0s, settled to 0.4s at +10s) -> Low-risk Cat4
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W2A_IDLE_RAM_RETENTION,
            cohort=CohortRole.IN_THE_WILD,
            turn_id=1,
            checkpoint_id="c1",
            pause_cycle_index=1,
            wall_timestamp=10.0,
            clock_tls=ClockTlsObservation(
                skew_at_0s_seconds=18.0,
                skew_settled_seconds=0.4,
                settled_offset_seconds=10.0,
                timer_sleep_actual_seconds=1.01,
            ),
        ),
        # Failed deletion from paused state -> Loud Critical Cat5
        CheckpointRecord(
            trial_id=1,
            workload_id=WorkloadId.W2A_IDLE_RAM_RETENTION,
            cohort=CohortRole.INJECTOR,
            turn_id=2,
            checkpoint_id="teardown_lifecycle",
            pause_cycle_index=1,
            wall_timestamp=20.0,
            control_plane=ControlPlaneObservation(
                delete_from_paused_attempted=True,
                delete_from_paused_ok=False,
                delete_error="HTTP 500 cannot delete paused sandbox without resume",
            ),
        ),
    ]
    issues = comp.compare_trial(recs)
    by_oracle = {i.oracle_name: i for i in issues}
    assert by_oracle["transient_clock_lag_0s"].severity == SeverityLevel.LOW_RISK
    assert by_oracle["transient_clock_lag_0s"].category == BugCategory.CAT4
    assert by_oracle["paused_delete_zombie"].visibility == IssueVisibility.LOUD
    assert by_oracle["paused_delete_zombie"].category == BugCategory.CAT5


def test_w2a_and_w2b_aggregates_stay_strictly_separated():
    comp = DifferentialComparator()
    r_w2a = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W2A_IDLE_RAM_RETENTION,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=1,
        checkpoint_id="x",
        pause_cycle_index=1,
        wall_timestamp=1.0,
        custom_digest="ok",
    )
    r_w2a_ctrl = r_w2a.model_copy(update={"cohort": CohortRole.CONTROL})
    tr_w2a = TrialReport(
        trial_id=1,
        workload_id=WorkloadId.W2A_IDLE_RAM_RETENTION,
        backend_name="cubesandbox",
        cohort_metrics={
            CohortRole.IN_THE_WILD: CohortTrialMetrics(
                cohort=CohortRole.IN_THE_WILD, pause_cycles_completed=2
            )
        },
        records=[r_w2a_ctrl, r_w2a],
        issues=comp.compare_trial([r_w2a_ctrl, r_w2a]),
    )

    r_w2b_bad = CheckpointRecord(
        trial_id=1,
        workload_id=WorkloadId.W2B_SILENT_LONG_COMPUTE,
        cohort=CohortRole.IN_THE_WILD,
        turn_id=1,
        checkpoint_id="y",
        pause_cycle_index=1,
        wall_timestamp=2.0,
        loud_error="Long compute (>T) interrupted mid-flight",
        loud_error_stage="exec",
    )
    tr_w2b = TrialReport(
        trial_id=1,
        workload_id=WorkloadId.W2B_SILENT_LONG_COMPUTE,
        backend_name="cubesandbox",
        cohort_metrics={
            CohortRole.IN_THE_WILD: CohortTrialMetrics(
                cohort=CohortRole.IN_THE_WILD, pause_cycles_failed=1
            )
        },
        records=[r_w2b_bad],
        issues=comp.compare_trial([r_w2b_bad]),
    )

    aggs = compute_aggregates(
        [tr_w2a, tr_w2b],
        [WorkloadId.W2A_IDLE_RAM_RETENTION, WorkloadId.W2B_SILENT_LONG_COMPUTE],
        [CohortRole.CONTROL, CohortRole.IN_THE_WILD],
    )
    w2a_agg = next(a for a in aggs if a.workload_id == WorkloadId.W2A_IDLE_RAM_RETENTION)
    w2b_agg = next(a for a in aggs if a.workload_id == WorkloadId.W2B_SILENT_LONG_COMPUTE)
    assert w2a_agg.trial_failure_rate == 0.0
    assert w2b_agg.trial_failure_rate == 1.0
    assert w2b_agg.cycle_failure_rate == 1.0
