"""Unit tests for (C, T) contract gating, Zero-Probe Silence guard, and T-clamped probes."""

from __future__ import annotations

import pytest

from pause_bench.contract.tracker import (
    ContractTracker,
    ZeroProbeSilenceViolationError,
    compute_post_resume_probe_offsets,
)
from pause_bench.models import ConditionType, ContractSpec


def test_contract_gate_resets_on_activity_and_unlocks_strictly_at_t():
    now = [100.0]
    spec = ContractSpec(
        condition=ConditionType.INGRESS_START_END_SILENCE,
        idle_window_t_seconds=10.0,
    )
    tracker = ContractTracker(spec, clock=lambda: now[0])
    assert not tracker.is_pause_contract_met()

    # Advance to 0.9 * T -> still blocked
    now[0] = 109.0
    assert not tracker.is_pause_contract_met()
    assert pytest.approx(tracker.remaining_until_t(), rel=1e-3) == 1.0

    # Legitimate request arrives at 109.0 and finishes at 109.5 -> timer resets!
    tracker.on_request_start(operation="exec")
    now[0] = 109.5
    tracker.on_request_end()

    now[0] = 115.0
    assert not tracker.is_pause_contract_met()

    # Strictly reaches T=10.0s after 109.5 -> eligible at 119.5
    now[0] = 119.5
    assert tracker.is_pause_contract_met()


def test_start_end_silence_vs_active_requests_zero_on_long_command():
    now = [0.0]
    # 1. CubeSandbox rule (INGRESS_START_END_SILENCE): mid-command time is NOT refreshed
    t_cube = ContractTracker(
        ContractSpec(condition=ConditionType.INGRESS_START_END_SILENCE, idle_window_t_seconds=10.0),
        clock=lambda: now[0],
    )
    # 2. Strict zero-inflight rule (ACTIVE_REQUESTS_ZERO): blocks pause while request active
    t_zero = ContractTracker(
        ContractSpec(condition=ConditionType.ACTIVE_REQUESTS_ZERO, idle_window_t_seconds=10.0),
        clock=lambda: now[0],
    )

    t_cube.on_request_start(operation="long_compute")
    t_zero.on_request_start(operation="long_compute")

    now[0] = 12.0  # > T while command is still running!
    assert t_cube.is_pause_contract_met() is True
    assert t_zero.is_pause_contract_met() is False


def test_zero_probe_silence_window_blocks_dataplane_and_refreshing_get_info():
    spec = ContractSpec(idle_window_t_seconds=15.0)
    tracker = ContractTracker(spec, get_info_refreshes_idle=True)

    with tracker.silence_window("think_gap"):
        with pytest.raises(ZeroProbeSilenceViolationError):
            tracker.on_request_start(operation="accidental_probe")
        with pytest.raises(ZeroProbeSilenceViolationError):
            tracker.assert_get_info_allowed()

    # Outside silence window, calls are permitted again
    tracker.assert_get_info_allowed()
    tracker.on_request_start(operation="normal_turn")
    tracker.on_request_end()


def test_post_resume_probe_offsets_clamped_relative_to_t():
    short_t = ContractSpec(idle_window_t_seconds=20.0, max_post_resume_probe_t_ratio=0.55)
    # 0.55 * 20s = 11.0s -> +30s and +70s must be dropped when autopause is active!
    offsets_active = compute_post_resume_probe_offsets(short_t, autopause_active=True)
    assert offsets_active == [0.0, 2.0, 10.0]

    # When autopause is OFF (or T is large, e.g., 150s), full +70s schedule runs
    offsets_off = compute_post_resume_probe_offsets(short_t, autopause_active=False)
    assert offsets_off == [0.0, 2.0, 10.0, 30.0, 70.0]

    long_t = ContractSpec(idle_window_t_seconds=150.0, max_post_resume_probe_t_ratio=0.55)
    assert compute_post_resume_probe_offsets(long_t, autopause_active=True) == [
        0.0,
        2.0,
        10.0,
        30.0,
        70.0,
    ]
