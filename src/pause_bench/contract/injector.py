"""Contract-Gated Pause Injector executing (C, T) gating, Δt sleep, and boundary arrivals."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Awaitable, Callable

from pause_bench.backends.base import SandboxBackend, SandboxInstance
from pause_bench.models import (
    ConditionType,
    ControlPlaneObservation,
    ContractSpec,
    InjectorSpec,
    InjectorSubmode,
)


@dataclass
class PauseTransitionOutcome:
    paused_executed: bool
    pause_cycle_index: int
    eligible_for_pause: bool = False
    autopause_delayed_by_cooldown: bool = False
    pre_pause_ip: str | None = None
    post_resume_ip: str | None = None
    pre_pause_host_ip: str | None = None
    post_resume_host_ip: str | None = None
    sleep_dt_seconds: float = 0.0
    loud_error: str | None = None
    loud_error_stage: str | None = None
    control_plane: ControlPlaneObservation | None = None


class ContractGatedInjector:
    """Drives contract-respecting pause/resume transitions for Cohort ③."""

    def __init__(
        self,
        backend: SandboxBackend,
        contract: ContractSpec,
        spec: InjectorSpec,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.backend = backend
        self.contract = contract
        self.spec = spec
        self._sleep = sleep_fn

    async def execute_inter_turn_window(
        self,
        sandbox: SandboxInstance,
        cycle_index: int,
        *,
        preview_wake_port: int | None = None,
        preview_wake_path: str = "/health",
        before_pause_hook: Callable[[], Awaitable[None]] | None = None,
        during_pause_hook: Callable[[bool], Awaitable[None]] | Callable[[], Awaitable[None]] | None = None,
    ) -> PauseTransitionOutcome:
        """Run one inter-turn window according to gated_api or boundary_arrival submode."""
        if self.spec.submode == InjectorSubmode.BOUNDARY_ARRIVAL:
            return await self._run_boundary_arrival(
                sandbox,
                cycle_index,
                during_pause_hook=during_pause_hook,
            )
        return await self._run_gated_api(
            sandbox,
            cycle_index,
            preview_wake_port=preview_wake_port,
            preview_wake_path=preview_wake_path,
            before_pause_hook=before_pause_hook,
            during_pause_hook=during_pause_hook,
        )

    async def _invoke_during_pause_hook(
        self,
        hook: Callable[..., Awaitable[None]] | None,
        is_paused: bool,
    ) -> None:
        if hook is None:
            return
        import inspect

        sig = inspect.signature(hook)
        if len(sig.parameters) >= 1:
            await hook(is_paused)
        else:
            await hook()

    async def _run_gated_api(
        self,
        sandbox: SandboxInstance,
        cycle_index: int,
        *,
        preview_wake_port: int | None = None,
        preview_wake_path: str = "/health",
        before_pause_hook: Callable[[], Awaitable[None]] | None = None,
        during_pause_hook: Callable[..., Awaitable[None]] | None = None,
    ) -> PauseTransitionOutcome:
        pre_net = await sandbox.get_network_identity()
        pre_pause_metadata: dict[str, str] = dict(sandbox.initial_metadata)
        if not sandbox.tracker.get_info_refreshes_idle:
            try:
                pre_info = await sandbox.get_info()
                if pre_info.metadata:
                    pre_pause_metadata = dict(pre_info.metadata)
            except Exception:
                pass

        if before_pause_hook is not None:
            await before_pause_hook()

        # Optional custom probe check right before committing to the silence wait
        if self.contract.condition == ConditionType.CUSTOM_PROBE and self.contract.probe_port:
            resp = await sandbox.http_request(
                "GET", self.contract.probe_port, self.contract.probe_path, timeout=2.0
            )
            is_active = (
                resp.status_code != 200
                or '"active": true' in resp.text.lower()
                or '"active":true' in resp.text.lower()
            )
            sandbox.tracker.record_custom_probe_result(active=is_active)
            if is_active:
                return PauseTransitionOutcome(
                    paused_executed=False,
                    pause_cycle_index=cycle_index,
                    eligible_for_pause=False,
                    pre_pause_ip=pre_net.guest_internal_ip,
                    post_resume_ip=pre_net.guest_internal_ip,
                    pre_pause_host_ip=pre_net.host_routing_ip,
                    post_resume_host_ip=pre_net.host_routing_ip,
                )

        # Phase 1: Strictly wait in Zero-Probe Silence until C holds continuously for T
        with sandbox.tracker.silence_window("gated_api_wait_for_T"):
            while not sandbox.tracker.is_pause_contract_met():
                rem = sandbox.tracker.remaining_until_t()
                if rem <= 0:
                    break
                await self._sleep(rem + 0.02)

        assert sandbox.tracker.is_pause_contract_met(), (
            "Contract violation: attempted pause before C held continuously for T"
        )

        # Phase 2: Trigger pause
        try:
            await sandbox.pause()
        except Exception as exc:
            return PauseTransitionOutcome(
                paused_executed=False,
                pause_cycle_index=cycle_index,
                eligible_for_pause=True,
                pre_pause_ip=pre_net.guest_internal_ip,
                pre_pause_host_ip=pre_net.host_routing_ip,
                loud_error=f"pause() failed: {exc}",
                loud_error_stage="pause",
            )

        dts = self.spec.sleep_durations_dt_seconds or [4.0]
        dt = float(dts[(cycle_index - 1) % len(dts)])
        cp_obs = ControlPlaneObservation(observed_state_before_wake="paused")

        # Phase 3: Hold paused for Δt under Zero-Probe Silence while auditing control-plane list
        with sandbox.tracker.silence_window(f"gated_api_sleep_dt_{dt}s"):
            try:
                confirmed_paused = True
                if not sandbox.tracker.get_info_refreshes_idle:
                    info = await sandbox.get_info()
                    cp_obs.observed_state_before_wake = info.state
                    confirmed_paused = info.state == "paused"
                    cp_obs.metadata_preserved = all(
                        info.metadata.get(k) == v for k, v in pre_pause_metadata.items()
                    )
                    if info.lifecycle:
                        on_to = info.lifecycle.get("onTimeout") or info.lifecycle.get("on_timeout")
                        cp_obs.lifecycle_policy_preserved = on_to in (None, "pause", "kill")
                    else:
                        cp_obs.lifecycle_policy_preserved = True

                if confirmed_paused:
                    paused_list = await self.backend.list_sandboxes(state="paused")
                    found = next(
                        (s for s in paused_list if s.sandbox_id == sandbox.sandbox_id),
                        None,
                    )
                    cp_obs.listed_while_paused = found is not None
            except Exception:
                pass

            await self._sleep(dt * 0.5)
            await self._invoke_during_pause_hook(during_pause_hook, True)
            await self._sleep(dt * 0.5)

        # Phase 4: Wake / Resume
        try:
            if self.spec.wake_via_http_preview and preview_wake_port is not None:
                resp = await sandbox.http_request(
                    "GET", preview_wake_port, preview_wake_path, timeout=30.0
                )
                if resp.status_code >= 500:
                    return PauseTransitionOutcome(
                        paused_executed=True,
                        pause_cycle_index=cycle_index,
                        eligible_for_pause=True,
                        pre_pause_ip=pre_net.guest_internal_ip,
                        pre_pause_host_ip=pre_net.host_routing_ip,
                        sleep_dt_seconds=dt,
                        loud_error=f"Preview HTTP wake failed with status {resp.status_code}",
                        loud_error_stage="resume",
                        control_plane=cp_obs,
                    )
                sandbox.tracker.mark_lifecycle_start_or_resume()
            else:
                await sandbox.resume()
        except Exception as exc:
            return PauseTransitionOutcome(
                paused_executed=True,
                pause_cycle_index=cycle_index,
                eligible_for_pause=True,
                pre_pause_ip=pre_net.guest_internal_ip,
                pre_pause_host_ip=pre_net.host_routing_ip,
                sleep_dt_seconds=dt,
                loud_error=f"resume() failed: {exc}",
                loud_error_stage="resume",
                control_plane=cp_obs,
            )

        post_net = await sandbox.get_network_identity()
        return PauseTransitionOutcome(
            paused_executed=True,
            pause_cycle_index=cycle_index,
            eligible_for_pause=True,
            pre_pause_ip=pre_net.guest_internal_ip,
            post_resume_ip=post_net.guest_internal_ip,
            pre_pause_host_ip=pre_net.host_routing_ip,
            post_resume_host_ip=post_net.host_routing_ip,
            sleep_dt_seconds=dt,
            control_plane=cp_obs,
        )

    async def _run_boundary_arrival(
        self,
        sandbox: SandboxInstance,
        cycle_index: int,
        *,
        during_pause_hook: Callable[..., Awaitable[None]] | None = None,
    ) -> PauseTransitionOutcome:
        """Keep native autopause ON and schedule arrival right around T ± ε."""
        pre_net = await sandbox.get_network_identity()
        offsets = self.spec.boundary_offsets_seconds or [-0.5, 0.0, 0.5]
        eps = float(offsets[(cycle_index - 1) % len(offsets)])
        target_wait = max(0.1, self.contract.idle_window_t_seconds + eps)
        eligible = target_wait >= self.contract.idle_window_t_seconds
        cp_obs = ControlPlaneObservation()
        paused_before_wake = False

        with sandbox.tracker.silence_window(f"boundary_arrival_T_plus_{eps}s"):
            await self._sleep(target_wait)
            try:
                if not sandbox.tracker.get_info_refreshes_idle:
                    info = await sandbox.get_info()
                    cp_obs.observed_state_before_wake = info.state
                    paused_before_wake = info.state == "paused"
                    if paused_before_wake:
                        paused_list = await self.backend.list_sandboxes(state="paused")
                        cp_obs.listed_while_paused = any(
                            s.sandbox_id == sandbox.sandbox_id for s in paused_list
                        )
                    elif target_wait >= self.contract.idle_window_t_seconds * 1.15:
                        cp_obs.autopause_delayed_by_cooldown = True
            except Exception:
                pass
            await self._invoke_during_pause_hook(during_pause_hook, paused_before_wake)

        # Next normal guest interaction wakes or races with native sweeper
        try:
            post_net = await sandbox.get_network_identity()
        except Exception as exc:
            return PauseTransitionOutcome(
                paused_executed=True,
                pause_cycle_index=cycle_index,
                eligible_for_pause=True,
                pre_pause_ip=pre_net.guest_internal_ip,
                pre_pause_host_ip=pre_net.host_routing_ip,
                sleep_dt_seconds=target_wait,
                loud_error=f"Boundary-arrival wake failed at T+{eps}s: {exc}",
                loud_error_stage="resume",
                control_plane=cp_obs,
            )

        host_ip_shifted = bool(
            pre_net.host_routing_ip
            and post_net.host_routing_ip
            and pre_net.host_routing_ip != post_net.host_routing_ip
        )
        return PauseTransitionOutcome(
            paused_executed=paused_before_wake or host_ip_shifted,
            pause_cycle_index=cycle_index,
            eligible_for_pause=eligible,
            autopause_delayed_by_cooldown=cp_obs.autopause_delayed_by_cooldown,
            pre_pause_ip=pre_net.guest_internal_ip,
            post_resume_ip=post_net.guest_internal_ip,
            pre_pause_host_ip=pre_net.host_routing_ip,
            post_resume_host_ip=post_net.host_routing_ip,
            sleep_dt_seconds=target_wait,
            control_plane=cp_obs,
        )
