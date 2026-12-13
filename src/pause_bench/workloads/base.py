"""Base deterministic trajectory runner with decoupled inter-turn silence/injection windows."""

from __future__ import annotations

import abc
import asyncio
import inspect
import random
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Sequence

from pause_bench.backends.base import SandboxBackend, SandboxInfo, SandboxInstance
from pause_bench.contract.injector import ContractGatedInjector, PauseTransitionOutcome
from pause_bench.contract.tracker import sample_think_delay
from pause_bench.models import (
    AgentVerdict,
    CheckpointRecord,
    CohortRole,
    ControlPlaneObservation,
    ContractSpec,
    GroundTruthVerdict,
    InjectorSpec,
    InjectorSubmode,
    MidTurnActivityObservation,
    ThinkDelaySpec,
    WorkloadId,
)


@dataclass
class CohortCycleStats:
    """Exact dual-denominator pause cycle & Two-Verdict accounting for a single cohort trial."""

    eligible_idle_gaps: int = 0
    autopause_delayed_by_cooldown_count: int = 0
    completed_cycles: int = 0
    failed_cycles: int = 0
    boundary_fast_reset_count: int = 0
    host_ip_observed_cycles: int = 0
    host_ip_drift_cycles: int = 0
    agent_verdict: AgentVerdict | None = None
    ground_truth_verdict_hint: GroundTruthVerdict | None = None

    def record_outcome_metadata(self, outcome: PauseTransitionOutcome) -> None:
        if outcome.eligible_for_pause:
            self.eligible_idle_gaps += 1
        if outcome.autopause_delayed_by_cooldown:
            self.autopause_delayed_by_cooldown_count += 1
        if outcome.paused_executed and outcome.pre_pause_host_ip and outcome.post_resume_host_ip:
            self.host_ip_observed_cycles += 1
            if outcome.pre_pause_host_ip != outcome.post_resume_host_ip:
                self.host_ip_drift_cycles += 1


@dataclass
class MidTurnStartContext:
    autopause_enabled: bool
    start_info: SandboxInfo | None
    warm_host_ip: str | None


class BaseWorkload(abc.ABC):
    """Base class for deterministic single-cohort trajectory execution (no cross-cohort barriers)."""

    workload_id: WorkloadId

    def __init__(
        self,
        backend: SandboxBackend,
        contract: ContractSpec,
        injector_spec: InjectorSpec,
        think_delay_spec: ThinkDelaySpec,
        *,
        tls_check_url: str | None = "https://pypi.org/simple/",
        auto_install_deps: bool = False,
        extra_config: dict[str, Any] | None = None,
    ) -> None:
        self.backend = backend
        self.contract = contract
        self.injector_spec = injector_spec
        self.think_delay_spec = think_delay_spec
        self.tls_check_url = tls_check_url
        self.auto_install_deps = auto_install_deps
        self.extra_config = dict(extra_config or {})
        self.injector = ContractGatedInjector(backend, contract, injector_spec)

    def cohort_uses_native_autopause(self, cohort: CohortRole) -> bool:
        if cohort == CohortRole.IN_THE_WILD:
            return True
        if (
            cohort == CohortRole.INJECTOR
            and self.injector_spec.submode == InjectorSubmode.BOUNDARY_ARRIVAL
        ):
            return True
        return False

    async def capture_mid_turn_start(
        self,
        sandbox: SandboxInstance,
        *,
        autopause_enabled: bool,
        warm_host_ip: str | None,
    ) -> MidTurnStartContext:
        info: SandboxInfo | None = None
        if not sandbox.tracker.get_info_refreshes_idle:
            try:
                info = await sandbox.get_info()
            except Exception:
                info = None
        return MidTurnStartContext(
            autopause_enabled=autopause_enabled,
            start_info=info,
            warm_host_ip=warm_host_ip,
        )

    async def capture_mid_turn_end(
        self,
        sandbox: SandboxInstance,
        ctx: MidTurnStartContext,
        *,
        warm_step_latency_ms: float | None = None,
        subsequent_step_latencies_ms: Sequence[float] = (),
    ) -> MidTurnActivityObservation:
        end_info: SandboxInfo | None = None
        if not sandbox.tracker.get_info_refreshes_idle:
            try:
                end_info = await sandbox.get_info()
            except Exception:
                end_info = None

        end_host_ip = ctx.warm_host_ip
        hub = sandbox.peer_hub
        if hub is not None and getattr(hub, "http_port", 0) > 0:
            try:
                probed = await hub.probe_observed_peer_ip(
                    sandbox, host=sandbox._resolved_peer_host
                )
                if probed:
                    end_host_ip = probed
            except Exception:
                pass
        elif end_info and end_info.host_routing_ip:
            end_host_ip = end_info.host_routing_ip

        subs = [round(float(x), 2) for x in subsequent_step_latencies_ms if x is not None]
        return MidTurnActivityObservation(
            autopause_enabled_cohort=ctx.autopause_enabled,
            turn_warm_started_at=ctx.start_info.started_at if ctx.start_info else None,
            turn_end_started_at=end_info.started_at if end_info else None,
            turn_warm_end_at=ctx.start_info.end_at if ctx.start_info else None,
            turn_end_end_at=end_info.end_at if end_info else None,
            turn_end_state=end_info.state if end_info else None,
            turn_warm_host_ip=ctx.warm_host_ip,
            turn_end_host_ip=end_host_ip,
            warm_step_latency_ms=(
                round(float(warm_step_latency_ms), 2)
                if warm_step_latency_ms is not None
                else None
            ),
            subsequent_step_latencies_ms=subs,
            max_subsequent_latency_ms=max(subs) if subs else None,
        )

    async def execute_inter_turn_gap(
        self,
        sandbox: SandboxInstance,
        cohort: CohortRole,
        cycle_index: int,
        rng: random.Random,
        *,
        preview_wake_port: int | None = None,
        during_pause_hook: Callable[..., Awaitable[None]] | None = None,
        control_sleep_seconds: float = 0.8,
    ) -> PauseTransitionOutcome:
        """Run the inter-turn window independently for ① Control, ② In-the-Wild, or ③ Injector."""
        if cohort == CohortRole.CONTROL:
            # Always-On Control never pauses; W4 overrides control_sleep_seconds to match Δt!
            pre_net = await sandbox.get_network_identity()
            if during_pause_hook is not None:
                half_sleep = max(0.025, control_sleep_seconds * 0.5)
                await asyncio.sleep(half_sleep)
                sig = inspect.signature(during_pause_hook)
                if len(sig.parameters) >= 1:
                    await during_pause_hook(False)
                else:
                    await during_pause_hook()
                await asyncio.sleep(half_sleep)
            else:
                await asyncio.sleep(max(0.05, control_sleep_seconds))
            post_net = await sandbox.get_network_identity()
            return PauseTransitionOutcome(
                paused_executed=False,
                pause_cycle_index=0,
                eligible_for_pause=False,
                pre_pause_ip=pre_net.guest_internal_ip,
                post_resume_ip=post_net.guest_internal_ip,
                pre_pause_host_ip=pre_net.host_routing_ip,
                post_resume_host_ip=post_net.host_routing_ip,
                sleep_dt_seconds=control_sleep_seconds,
            )

        if cohort == CohortRole.IN_THE_WILD:
            pre_net = await sandbox.get_network_identity()
            delay = sample_think_delay(
                self.think_delay_spec, self.contract.idle_window_t_seconds, rng
            )
            eligible = delay >= self.contract.idle_window_t_seconds
            cp_obs = ControlPlaneObservation()
            paused_observed = False

            with sandbox.tracker.silence_window(f"in_the_wild_think_{delay:.2f}s"):
                await asyncio.sleep(delay)
                # 1. First verify via GET /sandboxes/{id} whether the sandbox ACTUALLY paused
                # (avoiding false positives during CubeSandbox's 60s Post-Resume Cooldown!).
                try:
                    if not sandbox.tracker.get_info_refreshes_idle:
                        info = await sandbox.get_info()
                        cp_obs.observed_state_before_wake = info.state
                        if info.state == "paused":
                            paused_observed = True
                            paused_list = await self.backend.list_sandboxes(state="paused")
                            cp_obs.listed_while_paused = any(
                                s.sandbox_id == sandbox.sandbox_id for s in paused_list
                            )
                        else:
                            paused_observed = False
                            cp_obs.listed_while_paused = None
                            if eligible:
                                cp_obs.autopause_delayed_by_cooldown = True
                    else:
                        paused_list = await self.backend.list_sandboxes(state="paused")
                        paused_observed = any(
                            s.sandbox_id == sandbox.sandbox_id for s in paused_list
                        )
                        if delay >= self.contract.idle_window_t_seconds * 1.15:
                            cp_obs.listed_while_paused = paused_observed
                except Exception:
                    pass

                if during_pause_hook is not None:
                    sig = inspect.signature(during_pause_hook)
                    if len(sig.parameters) >= 1:
                        await during_pause_hook(paused_observed)
                    else:
                        await during_pause_hook()

            try:
                post_net = await sandbox.get_network_identity()
            except Exception as exc:
                return PauseTransitionOutcome(
                    paused_executed=True,
                    pause_cycle_index=cycle_index,
                    eligible_for_pause=eligible,
                    autopause_delayed_by_cooldown=cp_obs.autopause_delayed_by_cooldown,
                    pre_pause_ip=pre_net.guest_internal_ip,
                    pre_pause_host_ip=pre_net.host_routing_ip,
                    sleep_dt_seconds=delay,
                    loud_error=f"Auto-resume failed after {delay:.2f}s idle gap: {exc}",
                    loud_error_stage="resume",
                    control_plane=cp_obs,
                )

            host_ip_shifted = bool(
                pre_net.host_routing_ip
                and post_net.host_routing_ip
                and pre_net.host_routing_ip != post_net.host_routing_ip
            )
            return PauseTransitionOutcome(
                paused_executed=paused_observed or host_ip_shifted,
                pause_cycle_index=cycle_index,
                eligible_for_pause=eligible,
                autopause_delayed_by_cooldown=cp_obs.autopause_delayed_by_cooldown,
                pre_pause_ip=pre_net.guest_internal_ip,
                post_resume_ip=post_net.guest_internal_ip,
                pre_pause_host_ip=pre_net.host_routing_ip,
                post_resume_host_ip=post_net.host_routing_ip,
                sleep_dt_seconds=delay,
                control_plane=cp_obs,
            )

        # Cohort ③: Contract-Gated Injector
        return await self.injector.execute_inter_turn_window(
            sandbox,
            cycle_index,
            preview_wake_port=preview_wake_port,
            during_pause_hook=during_pause_hook,
        )

    async def finalize_and_cleanup(
        self,
        sandbox: SandboxInstance,
        cohort: CohortRole,
        trial_id: int,
        last_turn_id: int,
        last_cycle_index: int,
        *,
        snapshot_ids_to_delete: Sequence[str] = (),
    ) -> CheckpointRecord:
        """Teardown sandbox (& optional snapshots), auditing paused deletion & Cat 5 leaks."""
        cp_obs = ControlPlaneObservation()

        if snapshot_ids_to_delete:
            cp_obs.snapshot_cleanup_attempted = True
            all_snap_ok = True
            snap_errs: list[str] = []
            for snap_id in snapshot_ids_to_delete:
                if not snap_id:
                    continue
                try:
                    ok_s, err_s = await sandbox.delete_snapshot(snap_id)
                    if not ok_s:
                        all_snap_ok = False
                        if err_s:
                            snap_errs.append(err_s)
                except Exception as exc:
                    all_snap_ok = False
                    snap_errs.append(str(exc))
            cp_obs.snapshot_cleanup_ok = all_snap_ok
            cp_obs.snapshot_cleanup_error = "; ".join(snap_errs) if snap_errs else None

        if (
            cohort == CohortRole.INJECTOR
            and self.injector_spec.delete_while_paused
            and self.injector_spec.submode == InjectorSubmode.GATED_API
        ):
            # Obey (C, T) contract before entering final paused state for deletion audit
            with sandbox.tracker.silence_window("final_pause_before_delete"):
                while not sandbox.tracker.is_pause_contract_met():
                    rem = sandbox.tracker.remaining_until_t()
                    if rem <= 0:
                        break
                    await asyncio.sleep(rem + 0.02)
            try:
                await sandbox.pause()
                cp_obs.delete_from_paused_attempted = True
                ok, retries, err = await sandbox.kill()
                cp_obs.delete_from_paused_ok = ok
                cp_obs.delete_retry_count = retries
                cp_obs.delete_error = err
            except Exception as exc:
                cp_obs.delete_from_paused_attempted = True
                cp_obs.delete_from_paused_ok = False
                cp_obs.delete_error = str(exc)
                await sandbox.kill()
        else:
            ok, retries, err = await sandbox.kill()
            cp_obs.delete_from_paused_attempted = False
            cp_obs.delete_from_paused_ok = ok
            cp_obs.delete_retry_count = retries
            cp_obs.delete_error = err

        return CheckpointRecord(
            trial_id=trial_id,
            workload_id=self.workload_id,
            cohort=cohort,
            turn_id=last_turn_id,
            checkpoint_id="teardown_lifecycle",
            pause_cycle_index=last_cycle_index,
            wall_timestamp=time.time(),
            control_plane=cp_obs,
        )

    @abc.abstractmethod
    async def run_cohort_trajectory(
        self,
        trial_id: int,
        cohort: CohortRole,
        seed: int,
    ) -> tuple[list[CheckpointRecord], CohortCycleStats]:
        """Execute full trajectory for one cohort. Returns (records, cycle_stats)."""
