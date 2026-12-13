"""End-to-end 3-cohort calibration tests on live local Docker containers."""

from __future__ import annotations

import pytest

from pause_bench.backends.local_docker import LocalDockerBackend
from pause_bench.models import (
    CohortRole,
    ContractSpec,
    InjectorSpec,
    IssueVisibility,
    ThinkDelaySpec,
    WorkloadId,
)
from pause_bench.runner import ThreeCohortRunner


@pytest.mark.asyncio
async def test_e2e_local_docker_cgroup_freeze_zero_false_positives():
    """Healthy in-place freeze preserves RAM, SQLite WAL, Git tree, and stdout streams with 0 FPs."""
    backend = LocalDockerBackend(pause_mechanism="cgroup_freeze")
    contract = ContractSpec(idle_window_t_seconds=3.5)
    injector = InjectorSpec(
        sleep_durations_dt_seconds=[1.2],
        target_cycles_k=2,
        delete_while_paused=True,
    )
    think_delay = ThinkDelaySpec(fixed_seconds=4.5)

    runner = ThreeCohortRunner(
        backend=backend,
        contract=contract,
        injector_spec=injector,
        think_delay_spec=think_delay,
        tls_check_url="https://pypi.org/simple/",
    )
    try:
        summary = await runner.run_experiment(
            workloads=[
                WorkloadId.W1_CODING_DEVSERVER,
                WorkloadId.W2A_IDLE_RAM_RETENTION,
            ],
            trials=1,
        )
        assert summary.is_calibration_only is True
        for tr in summary.trials:
            ctrl_recs = [r for r in tr.records if r.cohort == CohortRole.CONTROL]
            assert len(ctrl_recs) >= 3
            assert all(r.loud_error is None for r in ctrl_recs), (
                f"Control baseline errored: {[r.loud_error for r in ctrl_recs if r.loud_error]}"
            )
        all_issues = [iss for tr in summary.trials for iss in tr.issues]
        assert all_issues == [], f"Unexpected false-positive issues: {all_issues}"
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_e2e_local_docker_rootfs_recreate_catches_quiet_ram_and_stream_loss():
    """Degraded disk-only pause (dropping live processes/RAM) is caught as QUIET divergence."""
    backend = LocalDockerBackend(pause_mechanism="rootfs_recreate")
    contract = ContractSpec(idle_window_t_seconds=1.5)
    injector = InjectorSpec(
        sleep_durations_dt_seconds=[1.0],
        target_cycles_k=1,
        delete_while_paused=False,
    )
    runner = ThreeCohortRunner(
        backend=backend,
        contract=contract,
        injector_spec=injector,
        cohorts=(CohortRole.CONTROL, CohortRole.INJECTOR),
        tls_check_url=None,
    )
    try:
        summary = await runner.run_experiment(
            workloads=[
                WorkloadId.W1_CODING_DEVSERVER,
                WorkloadId.W2A_IDLE_RAM_RETENTION,
            ],
            trials=1,
        )
        for tr in summary.trials:
            ctrl_recs = [r for r in tr.records if r.cohort == CohortRole.CONTROL]
            assert all(r.loud_error is None for r in ctrl_recs), (
                f"Control baseline errored: {[r.loud_error for r in ctrl_recs if r.loud_error]}"
            )
            quiet_issues = [
                i for i in tr.issues if i.visibility == IssueVisibility.QUIET
            ]
            assert len(quiet_issues) >= 1, (
                f"Expected quiet RAM/stream divergence in {tr.workload_id}, got none! "
                f"All issues: {tr.issues}"
            )
    finally:
        await backend.close()
