"""Activity tracking, (C, T) eligibility state machine, and Zero-Probe Silence guard."""

from __future__ import annotations

import contextlib
import random
import time
from typing import Callable, Iterator

from pause_bench.models import ConditionType, ContractSpec, ThinkDelayMode, ThinkDelaySpec


class ZeroProbeSilenceViolationError(RuntimeError):
    """Raised if any probe/request attempts to touch a sandbox during a silence window."""


DEFAULT_RAW_PROBE_OFFSETS: tuple[float, ...] = (0.0, 2.0, 10.0, 30.0, 70.0)


def compute_post_resume_probe_offsets(
    contract: ContractSpec,
    autopause_active: bool,
    raw_offsets: tuple[float, ...] = DEFAULT_RAW_PROBE_OFFSETS,
) -> list[float]:
    """Parameterize post-resume probe offsets relative to T to avoid re-triggering autopause."""
    if not autopause_active:
        return sorted(set(float(x) for x in raw_offsets))

    max_allowed_total = contract.idle_window_t_seconds * contract.max_post_resume_probe_t_ratio
    clamped = [float(o) for o in raw_offsets if o <= max_allowed_total]
    if 0.0 not in clamped:
        clamped.insert(0, 0.0)
    # Also ensure no single gap between consecutive probes exceeds 0.6 * T
    safe: list[float] = [clamped[0]]
    max_step = contract.idle_window_t_seconds * 0.6
    for off in clamped[1:]:
        if off - safe[-1] <= max_step:
            safe.append(off)
    return safe


def compute_settled_clock_offset(contract: ContractSpec, autopause_active: bool) -> float:
    """Return the settled clock check delay (+10s normally, clamped safely below T)."""
    if not autopause_active:
        return 10.0
    return min(10.0, max(1.0, round(contract.idle_window_t_seconds * 0.3, 2)))


def sample_think_delay(
    spec: ThinkDelaySpec,
    idle_window_t_seconds: float,
    rng: random.Random,
) -> float:
    """Deterministically sample a think-time gap from the configured distribution."""
    if spec.mode == ThinkDelayMode.FIXED:
        return max(0.0, spec.fixed_seconds)
    if spec.mode == ThinkDelayMode.UNIFORM:
        lo = min(spec.min_seconds, spec.max_seconds)
        hi = max(spec.min_seconds, spec.max_seconds)
        return max(0.0, rng.uniform(lo, hi))
    if spec.mode == ThinkDelayMode.BIMODAL_AGENT:
        if rng.random() < spec.short_prob:
            return max(0.0, rng.uniform(*spec.short_range))
        return max(0.0, rng.uniform(*spec.long_range))
    if spec.mode == ThinkDelayMode.BOUNDARY_JITTER:
        eps = abs(spec.epsilon_seconds)
        return max(0.05, idle_window_t_seconds + rng.uniform(-eps, eps))
    return max(0.0, spec.fixed_seconds)


class ContractTracker:
    """Tracks platform idle condition C over window T and enforces Zero-Probe Silence."""

    def __init__(
        self,
        contract: ContractSpec,
        clock: Callable[[], float] = time.monotonic,
        get_info_refreshes_idle: bool = False,
    ) -> None:
        self.contract = contract
        self._clock = clock
        self.get_info_refreshes_idle = get_info_refreshes_idle

        now = self._clock()
        self.last_activity_at: float = now
        self.active_requests: int = 0
        self.last_probe_inactive: bool = True
        self._silence_depth: int = 0
        self._silence_reason: str = ""

    @property
    def in_silence_window(self) -> bool:
        return self._silence_depth > 0

    @contextlib.contextmanager
    def silence_window(self, reason: str = "think_gap_or_dt") -> Iterator[None]:
        """Block all data-plane activity (and refreshing get_info) inside this scope."""
        self._silence_depth += 1
        prev_reason = self._silence_reason
        self._silence_reason = reason
        try:
            yield
        finally:
            self._silence_depth -= 1
            self._silence_reason = prev_reason

    def assert_dataplane_allowed(self, operation: str) -> None:
        if self.in_silence_window:
            raise ZeroProbeSilenceViolationError(
                f"Forbidden data-plane call '{operation}' inside Zero-Probe Silence Window "
                f"({self._silence_reason})"
            )

    def assert_get_info_allowed(self) -> None:
        if self.in_silence_window and self.get_info_refreshes_idle:
            raise ZeroProbeSilenceViolationError(
                f"Forbidden get_info() call inside Zero-Probe Silence Window "
                f"({self._silence_reason}): calibration showed get_info refreshes idle timer."
            )

    def mark_lifecycle_start_or_resume(self) -> None:
        """Create and resume both reset the platform idle clock."""
        self.last_activity_at = self._clock()

    def on_request_start(self, *, is_stream_frame: bool = False, operation: str = "req") -> None:
        self.assert_dataplane_allowed(operation)
        if is_stream_frame:
            # Open stream frames do NOT count as new HTTP requests in OpenSandbox/CubeSandbox
            return
        now = self._clock()
        self.active_requests += 1
        self.last_activity_at = now

    def on_request_end(self, *, is_stream_frame: bool = False) -> None:
        if is_stream_frame:
            return
        now = self._clock()
        self.active_requests = max(0, self.active_requests - 1)
        if self.contract.condition in (
            ConditionType.INGRESS_START_END_SILENCE,
            ConditionType.ACTIVE_REQUESTS_ZERO,
        ):
            self.last_activity_at = now

    def record_custom_probe_result(self, *, active: bool) -> None:
        self.last_probe_inactive = not active
        if active:
            self.last_activity_at = self._clock()

    def condition_c_satisfied_now(self) -> bool:
        c = self.contract.condition
        if c == ConditionType.ACTIVE_REQUESTS_ZERO:
            return self.active_requests == 0
        if c == ConditionType.CUSTOM_PROBE:
            return self.active_requests == 0 and self.last_probe_inactive
        # For INGRESS_START_END_SILENCE and INGRESS_NEW_HTTP_SILENCE:
        # Platform considers sandbox idle strictly by elapsed time since last recorded event,
        # even if a long single command or open stream is still running!
        return True

    def continuous_c_elapsed(self) -> float:
        if not self.condition_c_satisfied_now():
            return 0.0
        return max(0.0, self._clock() - self.last_activity_at)

    def remaining_until_t(self) -> float:
        if not self.condition_c_satisfied_now():
            return self.contract.idle_window_t_seconds
        return max(0.0, self.contract.idle_window_t_seconds - self.continuous_c_elapsed())

    def is_pause_contract_met(self) -> bool:
        """True strictly when condition C holds AND has held continuously for >= T."""
        return (
            self.condition_c_satisfied_now()
            and self.continuous_c_elapsed() + 1e-6 >= self.contract.idle_window_t_seconds
        )
