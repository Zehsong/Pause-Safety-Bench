"""Barrier-free 3-Cohort Orchestrator and Multi-Trial Experiment Runner (Phase 2)."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import Counter
from typing import Any, Sequence

from pause_bench.backends.base import SandboxBackend
from pause_bench.models import (
    AgentVerdict,
    CohortRole,
    CohortTrialMetrics,
    ContractSpec,
    ExperimentSummary,
    GroundTruthVerdict,
    InjectorSpec,
    IssueVisibility,
    PeerHubConfig,
    ThinkDelaySpec,
    TrialReport,
    WorkloadCohortAggregate,
    WorkloadId,
)
from pause_bench.oracles.comparator import DifferentialComparator, derive_two_verdicts
from pause_bench.peer.host_peer_hub import HostPeerHub
from pause_bench.peer.mcp_sdk_server import McpSdkHostServer
from pause_bench.workloads.base import BaseWorkload, CohortCycleStats
from pause_bench.workloads.w1_coding_devserver import (
    Workload1CheckpointRollback,
    Workload1CodingDevServer,
)
from pause_bench.workloads.w2_stateful_jupyter import (
    Workload2AIdleRamRetention,
    Workload2BRetryAfterTimeout,
    Workload2BSilentLongCompute,
)
from pause_bench.workloads.w3_browser_gui import Workload3BrowserGui
from pause_bench.workloads.w4_external_longconn import Workload4ExternalLongConn
from pause_bench.workloads.w5_unmodified_mcp_sdk import Workload5UnmodifiedMcpSdk
from pause_bench.workloads.w6_papermill_sklearn import Workload6PapermillSklearnReport

# Session-wide end-of-trial deliverable audits count toward trial/silent failures,
# never assigned automatically to the final pause cycle in multi-cycle workloads.
SESSION_WIDE_DELIVERABLE_ORACLES: frozenset[str] = frozenset(
    {
        "w4_deliverable_sum_mismatch",
        "w5_deliverable_completeness_mismatch",
        "deliverable_ground_truth_mismatch",
    }
)


def create_workload(
    workload_id: WorkloadId,
    backend: SandboxBackend,
    contract: ContractSpec,
    injector_spec: InjectorSpec,
    think_delay_spec: ThinkDelaySpec,
    *,
    tls_check_url: str | None = "https://pypi.org/simple/",
    auto_install_deps: bool = False,
    extra_config: dict[str, Any] | None = None,
) -> BaseWorkload:
    cls_map: dict[WorkloadId, type[BaseWorkload]] = {
        WorkloadId.W1_CODING_DEVSERVER: Workload1CodingDevServer,
        WorkloadId.W1_ROLLBACK: Workload1CheckpointRollback,
        WorkloadId.W2A_IDLE_RAM_RETENTION: Workload2AIdleRamRetention,
        WorkloadId.W2B_SILENT_LONG_COMPUTE: Workload2BSilentLongCompute,
        WorkloadId.W2B_RETRY: Workload2BRetryAfterTimeout,
        WorkloadId.W3_BROWSER_GUI: Workload3BrowserGui,
        WorkloadId.W4_EXTERNAL_LONGCONN: Workload4ExternalLongConn,
        WorkloadId.W5_UNMODIFIED_MCP_SDK: Workload5UnmodifiedMcpSdk,
        WorkloadId.W6_PAPERMILL_SKLEARN_REPORT: Workload6PapermillSklearnReport,
    }
    w_cls = cls_map[workload_id]
    return w_cls(
        backend=backend,
        contract=contract,
        injector_spec=injector_spec,
        think_delay_spec=think_delay_spec,
        tls_check_url=tls_check_url,
        auto_install_deps=auto_install_deps,
        extra_config=extra_config,
    )


class ThreeCohortRunner:
    """Runs ① Control, ② In-the-Wild, and ③ Contract-Gated Injector with zero step barriers."""

    def __init__(
        self,
        backend: SandboxBackend,
        contract: ContractSpec,
        injector_spec: InjectorSpec,
        think_delay_spec: ThinkDelaySpec | None = None,
        *,
        cohorts: Sequence[CohortRole] = (
            CohortRole.CONTROL,
            CohortRole.IN_THE_WILD,
            CohortRole.INJECTOR,
        ),
        tls_check_url: str | None = "https://pypi.org/simple/",
        clock_skew_threshold_seconds: float = 5.0,
        auto_install_deps: bool = False,
        peer_hub_config: PeerHubConfig | None = None,
        extra_config: dict[str, Any] | None = None,
    ) -> None:
        self.backend = backend
        self.contract = contract
        self.injector_spec = injector_spec
        self.think_delay_spec = think_delay_spec or ThinkDelaySpec(
            fixed_seconds=round(contract.idle_window_t_seconds * 1.35, 2)
        )
        self.cohorts = list(cohorts)
        self.tls_check_url = tls_check_url
        self.auto_install_deps = auto_install_deps
        self.peer_hub_config = peer_hub_config or PeerHubConfig()
        self.extra_config = dict(extra_config or {})
        self.comparator = DifferentialComparator(
            clock_skew_threshold_seconds=clock_skew_threshold_seconds
        )

    async def run_single_trial(
        self,
        workload_id: WorkloadId,
        trial_id: int,
        base_seed: int = 20261207,
    ) -> TrialReport:
        workload = create_workload(
            workload_id,
            self.backend,
            self.contract,
            self.injector_spec,
            self.think_delay_spec,
            tls_check_url=self.tls_check_url,
            auto_install_deps=self.auto_install_deps,
            extra_config=self.extra_config,
        )
        trial_seed = base_seed + trial_id * 997

        async def _run_one(cohort: CohortRole):
            t0 = time.monotonic()
            recs, stats = await workload.run_cohort_trajectory(
                trial_id=trial_id,
                cohort=cohort,
                seed=trial_seed,
            )
            dur = round(time.monotonic() - t0, 3)
            return cohort, recs, stats, dur

        # Decoupled concurrent execution: zero barriers across cohorts ①, ②, ③!
        results = await asyncio.gather(*[_run_one(c) for c in self.cohorts])

        all_records: list = []
        metrics_map: dict[CohortRole, CohortTrialMetrics] = {}
        stats_map: dict[CohortRole, CohortCycleStats] = {}
        recs_by_cohort: dict[CohortRole, list] = {}
        for cohort, recs, stats, dur in results:
            all_records.extend(recs)
            stats_map[cohort] = stats
            recs_by_cohort[cohort] = recs
            metrics_map[cohort] = CohortTrialMetrics(
                cohort=cohort,
                completed_turns=len(
                    [r for r in recs if r.checkpoint_id != "teardown_lifecycle"]
                ),
                eligible_idle_gaps=stats.eligible_idle_gaps,
                autopause_delayed_by_cooldown_count=stats.autopause_delayed_by_cooldown_count,
                pause_cycles_completed=stats.completed_cycles,
                pause_cycles_failed=stats.failed_cycles,
                boundary_fast_reset_count=stats.boundary_fast_reset_count,
                host_ip_observed_cycles=stats.host_ip_observed_cycles,
                host_ip_drift_cycles=stats.host_ip_drift_cycles,
                duration_seconds=dur,
            )

        issues = self.comparator.compare_trial(all_records)

        # Trigger B only: suspected_mid_turn_autopause is logged in its own separate counter
        # and NEVER merged into Actual Pauses denominator!
        for rec in all_records:
            if (
                rec.cohort != CohortRole.CONTROL
                and rec.mid_turn_activity is not None
                and (
                    rec.mid_turn_activity.suspected_mid_turn_autopause
                    or bool(rec.mid_turn_activity.suspected_latency_spikes)
                )
            ):
                m_s = metrics_map.get(rec.cohort)
                if m_s is not None:
                    m_s.suspected_mid_turn_autopause_count += 1
                    m_s.suspected_mid_turn_spike_count += 1

        # Trigger A: ONLY confirmed_mid_turn_autopause (backed by IP drift, startedAt shift,
        # or paused state observation) enters Actual Pauses denominator!
        promoted_cycles: set[tuple[CohortRole, int]] = set()
        for iss in issues:
            m = metrics_map.get(iss.cohort)
            if m is not None:
                if iss.visibility == IssueVisibility.LOUD:
                    m.loud_issue_count += 1
                else:
                    m.quiet_issue_count += 1

                if iss.oracle_name in (
                    "confirmed_mid_turn_autopause",
                    "unscheduled_mid_turn_autopause",
                ):
                    m.confirmed_mid_turn_autopause_count += 1
                    if (
                        iss.pause_cycle_index >= 1
                        and (iss.cohort, iss.pause_cycle_index) not in promoted_cycles
                    ):
                        matching_recs = [
                            r
                            for r in all_records
                            if r.cohort == iss.cohort
                            and r.pause_cycle_index == iss.pause_cycle_index
                            and r.checkpoint_id != "teardown_lifecycle"
                        ]
                        if matching_recs and not any(
                            r.actually_paused for r in matching_recs
                        ):
                            for r in matching_recs:
                                r.actually_paused = True
                            m.pause_cycles_completed += 1
                            m.eligible_idle_gaps = max(
                                m.eligible_idle_gaps,
                                m.pause_cycles_completed + m.pause_cycles_failed,
                            )
                            # Reporting Fix 1: Count intra-turn Host IP observations on promoted mid-turn pauses
                            mt_rec = next(
                                (
                                    r
                                    for r in matching_recs
                                    if r.mid_turn_activity is not None
                                ),
                                None,
                            )
                            if mt_rec is not None and mt_rec.mid_turn_activity is not None:
                                mt = mt_rec.mid_turn_activity
                                shifted_trig = any(
                                    "host_routing_ip_shifted_mid_turn" in t
                                    for t in mt.confirmed_lifecycle_triggers
                                )
                                if (mt.turn_warm_host_ip and mt.turn_end_host_ip) or shifted_trig:
                                    m.host_ip_observed_cycles += 1
                                    if shifted_trig or (
                                        mt.turn_warm_host_ip
                                        and mt.turn_end_host_ip
                                        and mt.turn_warm_host_ip != mt.turn_end_host_ip
                                    ):
                                        m.host_ip_drift_cycles += 1
                            promoted_cycles.add((iss.cohort, iss.pause_cycle_index))

        # Populate Two-Verdict fields (agent_verdict, ground_truth_verdict, silent_correctness_failure)
        for cohort, m in metrics_map.items():
            c_recs = recs_by_cohort.get(cohort) or []
            c_issues = [i for i in issues if i.cohort == cohort]
            st = stats_map.get(cohort)
            av, gtv, scf = derive_two_verdicts(
                c_recs,
                c_issues,
                explicit_agent_verdict=st.agent_verdict if st else None,
                explicit_gt_hint=st.ground_truth_verdict_hint if st else None,
            )
            m.agent_verdict = av
            m.ground_truth_verdict = gtv
            m.silent_correctness_failure = scf

        return TrialReport(
            trial_id=trial_id,
            workload_id=workload_id,
            backend_name=self.backend.name,
            is_calibration_only=self.backend.is_calibration_only,
            cohort_metrics=metrics_map,
            records=all_records,
            issues=issues,
        )

    async def run_experiment(
        self,
        workloads: Sequence[WorkloadId],
        *,
        trials: int = 1,
        run_calibration: bool = True,
        base_seed: int = 20261207,
    ) -> ExperimentSummary:
        exp_id = f"exp-{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
        managed_hub: HostPeerHub | None = None
        managed_mcp_srv: McpSdkHostServer | None = None
        if self.peer_hub_config.enabled and self.backend.peer_hub is None:
            managed_hub = HostPeerHub(
                bind_host=self.peer_hub_config.bind_host,
                http_port=self.peer_hub_config.http_port,
                resp_port=self.peer_hub_config.resp_port,
                announce_host=self.peer_hub_config.announce_host,
                idle_timeout_seconds=self.peer_hub_config.idle_timeout_seconds,
            )
            await managed_hub.start()
            self.backend.peer_hub = managed_hub

        if (
            WorkloadId.W5_UNMODIFIED_MCP_SDK in workloads
            and getattr(self.backend, "mcp_sdk_server", None) is None
        ):
            managed_mcp_srv = McpSdkHostServer(
                bind_host=self.peer_hub_config.bind_host,
                announce_host=self.peer_hub_config.announce_host,
                idle_timeout_seconds=self.peer_hub_config.idle_timeout_seconds,
            )
            await managed_mcp_srv.start()
            setattr(self.backend, "mcp_sdk_server", managed_mcp_srv)

        try:
            calib = await self.backend.calibrate(self.contract) if run_calibration else None

            if managed_hub is not None and calib is not None:
                calib.notes.append(
                    f"HostPeerHub started (http_port={managed_hub.http_port}, "
                    f"resp_port={managed_hub.resp_port}, idle_timeout={int(managed_hub.idle_timeout_seconds)}s)."
                )
            if managed_mcp_srv is not None and calib is not None:
                calib.notes.append(
                    f"McpSdkHostServer started (port={managed_mcp_srv.port}, "
                    f"idle_timeout={int(managed_mcp_srv.idle_timeout_seconds)}s)."
                )

            if run_calibration and not self.auto_install_deps:
                from pause_bench.preflight import run_preflight_template_check

                env_rep = await run_preflight_template_check(
                    self.backend, self.contract, workloads, auto_install=False
                )
                if calib is not None:
                    calib.notes.append(
                        f"Template Python {env_rep.python_version} dependencies verified OK "
                        f"for {[w.value for w in workloads]}."
                    )

            all_trials: list[TrialReport] = []
            for w_id in workloads:
                for t_idx in range(1, trials + 1):
                    tr = await self.run_single_trial(
                        w_id, trial_id=t_idx, base_seed=base_seed
                    )
                    all_trials.append(tr)

            aggregates = compute_aggregates(all_trials, workloads, self.cohorts)
            return ExperimentSummary(
                experiment_id=exp_id,
                backend_name=self.backend.name,
                is_calibration_only=self.backend.is_calibration_only,
                calibration=calib,
                contract=self.contract,
                injector=self.injector_spec,
                aggregates=aggregates,
                trials=all_trials,
            )
        finally:
            if managed_mcp_srv is not None:
                await managed_mcp_srv.stop()
                setattr(self.backend, "mcp_sdk_server", None)
            if managed_hub is not None:
                await managed_hub.stop()
                self.backend.peer_hub = None


def _derive_record_ip_observations(c_recs: Sequence[Any]) -> tuple[int, int]:
    """Derive (observed_cycles, drift_cycles) across confirmed pauses, including mid-turn pauses."""
    seen_cycles: set[int] = set()
    obs = 0
    drift = 0
    for r in c_recs:
        if r.checkpoint_id == "teardown_lifecycle" or not r.actually_paused:
            continue
        cyc = int(r.pause_cycle_index or r.turn_id or 0)
        if cyc >= 1 and cyc in seen_cycles:
            continue
        net = r.network
        mt = r.mid_turn_activity
        has_net_obs = bool(
            net is not None
            and net.pre_pause_host_routing_ip
            and net.post_resume_host_routing_ip
        )
        net_drifted = bool(
            has_net_obs
            and net is not None
            and net.pre_pause_host_routing_ip != net.post_resume_host_routing_ip
        )
        shifted_trig = bool(
            mt is not None
            and any(
                "host_routing_ip_shifted_mid_turn" in t
                for t in mt.confirmed_lifecycle_triggers
            )
        )
        has_mt_obs = bool(
            mt is not None
            and mt.confirmed_mid_turn_autopause
            and ((mt.turn_warm_host_ip and mt.turn_end_host_ip) or shifted_trig)
        )
        mt_drifted = bool(
            has_mt_obs
            and mt is not None
            and (
                shifted_trig
                or (
                    mt.turn_warm_host_ip
                    and mt.turn_end_host_ip
                    and mt.turn_warm_host_ip != mt.turn_end_host_ip
                )
            )
        )
        if has_net_obs or has_mt_obs:
            if cyc >= 1:
                seen_cycles.add(cyc)
            obs += 1
            if net_drifted or mt_drifted:
                drift += 1
    return obs, drift


def compute_aggregates(
    trial_reports: Sequence[TrialReport],
    workloads: Sequence[WorkloadId],
    cohorts: Sequence[CohortRole],
) -> list[WorkloadCohortAggregate]:
    """Compute dual-denominator & Two-Verdict aggregates keeping W2B/W2B_RETRY separate."""
    out: list[WorkloadCohortAggregate] = []
    for w_id in workloads:
        w_trials = [t for t in trial_reports if t.workload_id == w_id]
        for cohort in cohorts:
            if cohort == CohortRole.CONTROL:
                continue
            total_t = len(w_trials)
            failed_t = 0
            loud_t = 0
            quiet_only_t = 0
            silent_cf_t = 0
            eligible_gaps = 0
            cooldown_skips = 0
            total_cycles = 0
            failed_cycles = 0
            fast_resets = 0
            confirmed_mt = 0
            suspected_mt = 0
            host_ip_obs = 0
            host_ip_drifts = 0
            av_cnt: Counter[str] = Counter()
            gtv_cnt: Counter[str] = Counter()
            vis_cnt: Counter[str] = Counter()
            sev_cnt: Counter[str] = Counter()
            cat_cnt: Counter[str] = Counter()

            for tr in w_trials:
                cm = tr.cohort_metrics.get(cohort)
                c_recs = [r for r in tr.records if r.cohort == cohort]
                c_issues = [i for i in tr.issues if i.cohort == cohort]
                for iss in c_issues:
                    vis_cnt[iss.visibility.value] += 1
                    sev_cnt[iss.severity.value] += 1
                    cat_cnt[iss.category.value] += 1

                if c_issues:
                    failed_t += 1
                    has_loud = any(
                        i.visibility == IssueVisibility.LOUD for i in c_issues
                    )
                    if has_loud:
                        loud_t += 1
                    else:
                        quiet_only_t += 1

                # Resolve Two-Verdict values (supporting both live runner reports & synthetic test fixtures)
                if cm is not None and (
                    cm.silent_correctness_failure
                    or cm.agent_verdict != AgentVerdict.SUCCESS
                    or cm.ground_truth_verdict != GroundTruthVerdict.CORRECT
                ):
                    av = cm.agent_verdict
                    gtv = cm.ground_truth_verdict
                    scf = (
                        av in (AgentVerdict.SUCCESS, AgentVerdict.RETRIED_SUCCESS)
                        and gtv == GroundTruthVerdict.WRONG
                    )
                    cm.silent_correctness_failure = scf
                else:
                    av, gtv, scf = derive_two_verdicts(c_recs, c_issues)
                    if cm is not None:
                        cm.agent_verdict = av
                        cm.ground_truth_verdict = gtv
                        cm.silent_correctness_failure = scf

                av_cnt[av.value] += 1
                gtv_cnt[gtv.value] += 1
                if scf:
                    silent_cf_t += 1

                if cm is not None:
                    t_actual = cm.pause_cycles_completed + cm.pause_cycles_failed
                    t_elig = max(cm.eligible_idle_gaps, t_actual)
                    eligible_gaps += t_elig
                    cooldown_skips += cm.autopause_delayed_by_cooldown_count
                    total_cycles += t_actual
                    fast_resets += cm.boundary_fast_reset_count
                    confirmed_mt += cm.confirmed_mid_turn_autopause_count
                    sus_c = max(
                        cm.suspected_mid_turn_autopause_count,
                        cm.suspected_mid_turn_spike_count,
                    )
                    suspected_mt += sus_c
                    rec_ip_obs, rec_ip_drift = _derive_record_ip_observations(c_recs)
                    host_ip_obs += max(cm.host_ip_observed_cycles, rec_ip_obs)
                    host_ip_drifts += max(cm.host_ip_drift_cycles, rec_ip_drift)

                    # Reporting Fix 2: Count failed cycles strictly among cycle-scoped issues on
                    # actually_paused cycles; never assign session-wide deliverable errors automatically
                    # to the last pause cycle!
                    cycle_scoped_issues = [
                        i
                        for i in c_issues
                        if i.oracle_name not in SESSION_WIDE_DELIVERABLE_ORACLES
                    ]
                    paused_cycle_indices = {
                        r.pause_cycle_index
                        for r in c_recs
                        if r.pause_cycle_index >= 1
                        and (r.actually_paused or r.loud_error is not None)
                    }
                    bad_cycle_ids = {
                        i.pause_cycle_index
                        for i in cycle_scoped_issues
                        if i.pause_cycle_index >= 1
                        and (
                            not paused_cycle_indices
                            or i.pause_cycle_index in paused_cycle_indices
                        )
                    }
                    extra_bad = (
                        1
                        if (cycle_scoped_issues and not bad_cycle_ids and t_actual > 0)
                        else 0
                    )
                    failed_cycles += min(t_actual, len(bad_cycle_ids) + extra_bad)

            out.append(
                WorkloadCohortAggregate(
                    workload_id=w_id,
                    cohort=cohort,
                    total_trials=total_t,
                    failed_trials=failed_t,
                    trial_failure_rate=(
                        round(failed_t / total_t, 4) if total_t else 0.0
                    ),
                    loud_failed_trials=loud_t,
                    quiet_only_failed_trials=quiet_only_t,
                    silent_correctness_failed_trials=silent_cf_t,
                    silent_correctness_failure_rate=(
                        round(silent_cf_t / total_t, 4) if total_t else 0.0
                    ),
                    agent_verdict_counts=dict(av_cnt),
                    ground_truth_verdict_counts=dict(gtv_cnt),
                    eligible_idle_gaps=eligible_gaps,
                    autopause_delayed_by_cooldown_count=cooldown_skips,
                    total_pause_cycles=total_cycles,
                    failed_pause_cycles=failed_cycles,
                    cycle_failure_rate=(
                        round(failed_cycles / total_cycles, 4)
                        if total_cycles
                        else 0.0
                    ),
                    effective_pause_trigger_rate=(
                        round(min(1.0, total_cycles / eligible_gaps), 4)
                        if eligible_gaps
                        else 0.0
                    ),
                    boundary_fast_reset_count=fast_resets,
                    confirmed_mid_turn_autopause_count=confirmed_mt,
                    suspected_mid_turn_autopause_count=suspected_mt,
                    suspected_mid_turn_spike_count=suspected_mt,
                    host_ip_observed_cycles=host_ip_obs,
                    host_ip_drift_cycles=host_ip_drifts,
                    issues_by_visibility=dict(vis_cnt),
                    issues_by_severity=dict(sev_cnt),
                    issues_by_category=dict(cat_cnt),
                )
            )
    return out
