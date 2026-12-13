"""Core domain schemas for the Contract-Gated Pause Injector & 3-Way Evaluator (Phase 2)."""

from __future__ import annotations

from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field


class CohortRole(str, Enum):
    CONTROL = "control"            # ① Always-On Control (Autopause OFF)
    IN_THE_WILD = "in_the_wild"    # ② Native Platform Autopause ON
    INJECTOR = "injector"          # ③ Contract-Gated Pause Injector


class ConditionType(str, Enum):
    # CubeSandbox rule: clock refreshes on request start & end, NOT while running
    INGRESS_START_END_SILENCE = "ingress_start_end_silence"
    # OpenSandbox rule: only new HTTP requests refresh; open stream frames do not
    INGRESS_NEW_HTTP_SILENCE = "ingress_new_http_silence"
    # Conservative rule: zero active in-flight foreground requests
    ACTIVE_REQUESTS_ZERO = "active_requests_zero"
    # App-declared probe inside guest returns inactive
    CUSTOM_PROBE = "custom_probe"


class InjectorSubmode(str, Enum):
    # Injector calls pause() strictly after (C, T) holds, sleeps Δt, wakes, loops k
    GATED_API = "gated_api"
    # Platform native autopause stays ON; injector schedules legitimate requests at T ± ε
    BOUNDARY_ARRIVAL = "boundary_arrival"


class ThinkDelayMode(str, Enum):
    FIXED = "fixed"
    UNIFORM = "uniform"
    BIMODAL_AGENT = "bimodal_agent"
    BOUNDARY_JITTER = "boundary_jitter"


class WorkloadId(str, Enum):
    W1_CODING_DEVSERVER = "w1_coding_devserver"
    W1_ROLLBACK = "w1_rollback"
    W2A_IDLE_RAM_RETENTION = "w2a_idle_ram_retention"
    W2B_SILENT_LONG_COMPUTE = "w2b_silent_long_compute"
    W2B_RETRY = "w2b_retry"
    W3_BROWSER_GUI = "w3_browser_gui"
    W4_EXTERNAL_LONGCONN = "w4_external_longconn"
    W5_UNMODIFIED_MCP_SDK = "w5_unmodified_mcp_sdk"
    W6_PAPERMILL_SKLEARN_REPORT = "w6_papermill_sklearn_report"


def is_coarse_compute_ledger_workload(workload_id: WorkloadId) -> bool:
    """Return True for Ledger 2B workloads (foreground compute > T colliding with start/end-only idle)."""
    return workload_id in (
        WorkloadId.W2B_SILENT_LONG_COMPUTE,
        WorkloadId.W2B_RETRY,
        WorkloadId.W6_PAPERMILL_SKLEARN_REPORT,
    )


class AgentVerdict(str, Enum):
    """Task outcome from an ordinary Agent framework's own execution perspective."""

    SUCCESS = "success"
    RETRIED_SUCCESS = "retried_success"
    TIMEOUT = "timeout"
    ERROR = "error"


class GroundTruthVerdict(str, Enum):
    """Independent external checker verdict on final deliverables & external side-effects."""

    CORRECT = "correct"
    WRONG = "wrong"
    UNKNOWN = "unknown"


class BugCategory(str, Enum):
    CAT1 = "Cat1"  # Idle-check vs. pause execution race & non-atomic transitions
    CAT2 = "Cat2"  # Incomplete or torn snapshot capture
    CAT3 = "Cat3"  # Inverted restore ordering or missing wakeup/queue replay
    CAT4 = "Cat4"  # External world drifted while frozen
    CAT5 = "Cat5"  # Snapshot artifact & sandbox lifecycle mismatch


class IssueVisibility(str, Enum):
    LOUD = "loud"
    QUIET = "quiet"


class SeverityLevel(str, Enum):
    CRITICAL = "Critical"
    LOW_RISK = "Low-risk"


class SocketPostResumeVerdict(str, Enum):
    # Reused connection succeeded cleanly in < 1.0s with verified event/payload & conn_id intact
    SEAMLESS_ALIVE = "seamless_alive"
    # Fallback non-destructive peek when no expected event was confirmed sent on wire (NOT a verified event read)
    UNVERIFIED_IDLE_POLL = "unverified_idle_poll"
    # Reused connection received clean RST/EOF in < 1.0s and fresh reconnect succeeded in < 1.0s (NOT a bug)
    FAST_RESET_BOUNDARY = "fast_reset_boundary"
    # Reused connection stalled 1.0s..5.0s before failing/recovering (Low-risk Cat4)
    SLOW_RECOVERY = "slow_recovery"
    # Reused connection blackholed >= 5.0s without RST, OR fresh connection also failed, OR payload corrupted (Critical Cat4)
    SILENT_BLACKHOLE = "silent_blackhole"


class PeerHubConfig(BaseModel):
    """Configuration for the self-contained deterministic HostPeerHub external server."""

    enabled: bool = True
    bind_host: str = "0.0.0.0"
    http_port: int = 0
    resp_port: int = 0
    # "auto" discovers non-loopback bridge/NIC IPs reachable from inside the sandbox
    announce_host: str = "auto"
    # Must remain > 1800s so external server never drops idle connections during Δt
    idle_timeout_seconds: float = Field(default=3600.0, ge=600.0)
    # Optional external service URLs if connecting to an existing host peer / DB
    external_hub_http_url: str | None = None
    external_resp_host_port: str | None = None


class ThinkDelaySpec(BaseModel):
    mode: ThinkDelayMode = ThinkDelayMode.FIXED
    fixed_seconds: float = 10.0
    min_seconds: float = 3.0
    max_seconds: float = 15.0
    # For bimodal_agent: short LLM turn vs. longer human/tool wait
    short_prob: float = 0.4
    short_range: tuple[float, float] = (2.0, 5.0)
    long_range: tuple[float, float] = (10.0, 20.0)
    # For boundary_jitter around platform T: T + U(-epsilon, +epsilon)
    epsilon_seconds: float = 1.5


class ContractSpec(BaseModel):
    condition: ConditionType = ConditionType.INGRESS_START_END_SILENCE
    idle_window_t_seconds: float = Field(default=10.0, gt=0.0)
    probe_port: int | None = None
    probe_path: str = "/active"
    # Maximum fraction of T allowed for post-resume multi-slice network probing
    # when autopause is active, preventing unintended extra autopauses in Cohort ②.
    max_post_resume_probe_t_ratio: float = Field(default=0.55, gt=0.0, le=0.9)


class InjectorSpec(BaseModel):
    submode: InjectorSubmode = InjectorSubmode.GATED_API
    sleep_durations_dt_seconds: list[float] = Field(default_factory=lambda: [4.0, 8.0])
    target_cycles_k: int = Field(default=2, ge=1)
    boundary_offsets_seconds: list[float] = Field(default_factory=lambda: [-0.8, 0.0, 0.8])
    wake_via_http_preview: bool = False
    delete_while_paused: bool = True


class CalibrationResult(BaseModel):
    backend_name: str
    is_calibration_only_backend: bool = False
    supports_never_timeout: bool = True
    get_info_refreshes_idle: bool = False
    notes: list[str] = Field(default_factory=list)


class NetworkIdentitySnapshot(BaseModel):
    """Dual-layer sandbox network identity (Guest Internal IP vs. Host CNI Routing IP)."""

    guest_internal_ip: str | None = None
    host_routing_ip: str | None = None


class SQLiteObservation(BaseModel):
    db_path: str
    integrity_ok: bool
    integrity_raw: str = "ok"
    logical_sha256: str
    table_row_counts: dict[str, int] = Field(default_factory=dict)


class GitWorkspaceObservation(BaseModel):
    repo_path: str
    file_tree_sha256: str
    file_hashes: dict[str, str] = Field(default_factory=dict)
    git_status_clean: bool = True
    git_status_porcelain: str = ""
    git_fsck_ok: bool = True
    pytest_passed: int = 0
    pytest_failed: int = 0
    pytest_errors: int = 0


class ProcessContinuityObservation(BaseModel):
    daemon_name: str
    alive: bool
    pid: int | None = None
    proc_starttime_ticks: int | None = None
    ram_state_token: str | None = None
    ram_counter: int | None = None
    cpu_busy_pct_idle: float | None = None


class StreamObservation(BaseModel):
    stream_name: str
    observed_seqs: list[int] = Field(default_factory=list)
    garbled_lines: int = 0
    contiguous_monotonic: bool = True
    advancing_after_resume: bool = True
    reconnect_readable: bool = True
    error: str | None = None


class ClockTlsObservation(BaseModel):
    skew_at_0s_seconds: float | None = None
    skew_settled_seconds: float | None = None
    settled_offset_seconds: float | None = None
    timer_sleep_target_seconds: float = 1.0
    timer_sleep_actual_seconds: float | None = None
    tls_check_attempted: bool = False
    tls_check_ok: bool | None = None
    tls_error: str | None = None


class NetworkProbePoint(BaseModel):
    offset_seconds: float
    inbound_ok: bool | None = None
    inbound_status: int | None = None
    inbound_latency_ms: float | None = None
    outbound_ok: bool | None = None
    outbound_error: str | None = None


class NetworkSliceObservation(BaseModel):
    # Guest-internal IP (e.g. 169.254.68.6 on Firecracker)
    pre_pause_sandbox_ip: str | None = None
    post_resume_sandbox_ip: str | None = None
    ip_changed: bool = False
    # Host CNI / proxy-visible routing IP (e.g. 192.168.0.2 -> 192.168.0.3 on CubeSandbox)
    pre_pause_host_routing_ip: str | None = None
    post_resume_host_routing_ip: str | None = None
    host_routing_ip_changed: bool = False
    probes: list[NetworkProbePoint] = Field(default_factory=list)


class ControlPlaneObservation(BaseModel):
    observed_state_before_wake: str | None = None
    autopause_delayed_by_cooldown: bool = False
    listed_while_paused: bool | None = None
    metadata_preserved: bool | None = None
    lifecycle_policy_preserved: bool | None = None
    delete_from_paused_attempted: bool = False
    delete_from_paused_ok: bool | None = None
    delete_retry_count: int = 0
    delete_error: str | None = None
    snapshot_cleanup_attempted: bool = False
    snapshot_cleanup_ok: bool | None = None
    snapshot_cleanup_error: str | None = None


class MidTurnActivityObservation(BaseModel):
    """Multi-signal telemetry for catching unscheduled mid-turn autopauses masked by autoResume."""

    autopause_enabled_cohort: bool = False
    turn_warm_started_at: str | None = None
    turn_end_started_at: str | None = None
    turn_warm_end_at: str | None = None
    turn_end_end_at: str | None = None
    turn_end_state: str | None = None
    turn_warm_host_ip: str | None = None
    turn_end_host_ip: str | None = None
    warm_step_latency_ms: float | None = None
    subsequent_step_latencies_ms: list[float] = Field(default_factory=list)
    max_subsequent_latency_ms: float | None = None
    confirmed_mid_turn_autopause: bool = False
    suspected_mid_turn_autopause: bool = False
    confirmed_lifecycle_triggers: list[str] = Field(default_factory=list)
    suspected_latency_spikes: list[str] = Field(default_factory=list)


class DeliverableObservation(BaseModel):
    """Independent external ground-truth check on final deliverables & external side-effect ledgers."""

    deliverable_name: str
    agent_reported_sum: int | None = None
    expected_deliverable_sum: int | None = None
    external_ledger_total: int | None = None
    expected_ledger_total: int | None = None
    external_ledger_entries: int | None = None
    deliverable_matches: bool = True
    duplicate_side_effect: bool = False
    post_deadline_internal_completed: bool | None = None
    # W5 stock MCP SDK separate client-verdict & 5-condition set/order-exact fields
    sdk_tool_calls_ok: bool | None = None
    sdk_tool_calls_succeeded: int | None = None
    expected_tool_calls: int | None = None
    mcp_sdk_version: str | None = None
    negotiated_protocol_version: str | None = None
    subscription_accepted: bool | None = None
    published_event_ids: list[str] = Field(default_factory=list)
    delivered_at_500ms_event_ids: list[str] = Field(default_factory=list)
    missing_at_500ms_event_ids: list[str] = Field(default_factory=list)
    duplicate_at_500ms_event_ids: list[str] = Field(default_factory=list)
    unexpected_at_500ms_event_ids: list[str] = Field(default_factory=list)
    event_order_preserved_at_500ms: bool | None = None
    delivered_after_followup_event_ids: list[str] = Field(default_factory=list)
    late_arrived_after_500ms_event_ids: list[str] = Field(default_factory=list)
    committed_turn_ids: list[int] = Field(default_factory=list)
    expected_turn_ids: list[int] = Field(default_factory=list)
    checkpoints_exact: bool | None = None
    standalone_get_stream_deliveries: int | None = None
    notes: str | None = None


class LongConnChannelResult(BaseModel):
    """Per-protocol post-resume outcome for Workload 4 external persistent sockets."""

    channel_name: str
    reused_ok: bool
    reused_elapsed_ms: float
    same_conn_id: bool = False
    session_preserved: bool = False
    pre_conn_id: str | None = None
    post_conn_id: str | None = None
    reused_error: str | None = None
    new_conn_ok: bool = True
    new_conn_elapsed_ms: float | None = None
    new_conn_error: str | None = None
    payload_digest_ok: bool = True
    event_verified: bool = True
    verdict: SocketPostResumeVerdict = SocketPostResumeVerdict.SEAMLESS_ALIVE


class ExternalLongConnObservation(BaseModel):
    channels: list[LongConnChannelResult] = Field(default_factory=list)
    inbound_proxy_ok: bool | None = None
    inbound_proxy_status: int | None = None
    inbound_proxy_latency_ms: float | None = None
    pre_pause_host_routing_ip: str | None = None
    post_resume_host_routing_ip: str | None = None
    host_routing_ip_changed: bool = False


class BrowserGuiObservation(BaseModel):
    """Stateful Playwright + Chromium GUI observation for Workload 3."""

    cdp_alive: bool = True
    renderer_crashed: bool = False
    browser_pid: int | None = None
    renderer_pids: list[int] = Field(default_factory=list)
    dev_shm_ok: bool = True
    cookie_ok: bool = True
    local_storage_count: int = 0
    indexed_db_count: int = 0
    dom_item_count: int = 0
    canvas_sha256: str | None = None
    timer_advancing: bool = True
    ws_advancing: bool = True
    gui_state_digest: str | None = None
    error: str | None = None


class W6LifecyclePollPoint(BaseModel):
    t_rel_seconds: float
    state: str
    started_at: str | None = None
    end_at: str | None = None
    host_routing_ip: str | None = None


class W6LifecycleOverlapObservation(BaseModel):
    """Observation 1 (out-of-band): control-plane pause-overlap & endAt timeline during foreground papermill."""

    poll_interval_seconds: float = 2.0
    poll_count: int = 0
    state_transitions: list[W6LifecyclePollPoint] = Field(default_factory=list)
    pause_overlapped_foreground: bool = False
    t_pause_observed_rel_seconds: float | None = None
    initial_started_at: str | None = None
    final_started_at: str | None = None
    started_at_shifted: bool = False
    initial_end_at: str | None = None
    final_end_at: str | None = None
    end_at_shift_count: int = 0
    end_at_refreshed_during_stream: bool = False
    initial_host_routing_ip: str | None = None
    final_host_routing_ip: str | None = None
    host_routing_ip_changed: bool = False


class W6ForegroundCallerObservation(BaseModel):
    """Observation 2: exact foreground papermill caller outcome via envd Process/Start."""

    caller_verdict: Literal["success", "error", "timeout"]
    caller_exit_code: int | None = None
    caller_wall_duration_seconds: float
    caller_timeout_budget_seconds: float
    caller_exception: str | None = None
    stdout_tail: str = ""
    stderr_tail: str = ""


class W6GuestReportObservation(BaseModel):
    """Observation 3: independent guest .ipynb inspection & published scikit-learn 1.9.1 truth grading."""

    inspection_mode: Literal[
        "immediate_post_call",
        "post_wake_after_caller_failure",
    ] = "immediate_post_call"
    inspection_wall_timestamp: float
    wake_required_for_inspection: bool = False
    papermill_still_running_at_wake: bool = False
    immediate_wake_executed_cells: int | None = None
    post_wake_settle_wait_seconds: float = 0.0
    output_path: str
    file_exists: bool = False
    valid_nbformat_json: bool = False
    total_code_cells: int = 7
    executed_code_cells: int = 0
    error_output_cells: int = 0
    cell_error_summaries: list[str] = Field(default_factory=list)
    diabetes_instances_ok: bool = False
    breast_cancer_instances_ok: bool = False
    diabetes_sfm_features: list[str] = Field(default_factory=list)
    diabetes_sfs_forward_features: list[str] = Field(default_factory=list)
    diabetes_sfs_backward_features: list[str] = Field(default_factory=list)
    breast_cancer_tol_features: dict[str, list[str]] = Field(default_factory=dict)
    breast_cancer_tol_roc_auc: dict[str, float] = Field(default_factory=dict)
    published_ground_truth_matches: bool = False
    matches_control_report: bool | None = None
    report_grade: GroundTruthVerdict = GroundTruthVerdict.UNKNOWN
    grader_failures: list[str] = Field(default_factory=list)


class W6OutcomeClassificationObservation(BaseModel):
    """Observation 4: explicit 5-way outcome classification & Prototype 1 carry-forward decision."""

    outcome_class: Literal[
        "a_completed_seamlessly_no_pause_overlap",
        "b_caller_timeout_or_disconnect_guest_completed_on_wake",
        "c_explicit_error_partial_or_missing_report",
        "d_silent_corrupt_or_incomplete_report",
        "e_completed_correct_with_pause_overlap",
    ]
    carry_forward_to_lease_eval: bool = False
    rationale: str = ""


class W6ForegroundReportObservation(BaseModel):
    """Four strictly separated observations for Workload 6 (stock papermill + scikit-learn 1.9.1)."""

    upstream_notebook_sha256: str
    cleared_input_notebook_sha256: str
    code_cells_sha256: str
    package_versions: dict[str, str] = Field(default_factory=dict)
    observation_1_lifecycle_and_overlap: W6LifecycleOverlapObservation
    observation_2_foreground_caller: W6ForegroundCallerObservation
    observation_3_guest_ipynb_report: W6GuestReportObservation
    observation_4_outcome_classification: W6OutcomeClassificationObservation


class CheckpointRecord(BaseModel):
    trial_id: int
    workload_id: WorkloadId
    cohort: CohortRole
    turn_id: int
    checkpoint_id: str
    pause_cycle_index: int = 0
    actually_paused: bool = False
    wall_timestamp: float
    loud_error: str | None = None
    loud_error_stage: Literal[
        "create",
        "exec",
        "pause",
        "resume",
        "http",
        "list",
        "delete",
        "snapshot",
        "rollback",
    ] | None = None
    sqlite: SQLiteObservation | None = None
    git_workspace: GitWorkspaceObservation | None = None
    process: ProcessContinuityObservation | None = None
    stream: StreamObservation | None = None
    clock_tls: ClockTlsObservation | None = None
    network: NetworkSliceObservation | None = None
    control_plane: ControlPlaneObservation | None = None
    mid_turn_activity: MidTurnActivityObservation | None = None
    long_conn: ExternalLongConnObservation | None = None
    browser_gui: BrowserGuiObservation | None = None
    deliverable: DeliverableObservation | None = None
    w6_report: W6ForegroundReportObservation | None = None
    custom_digest: str | None = None
    custom_metrics: dict[str, Any] = Field(default_factory=dict)


class DetectedIssue(BaseModel):
    trial_id: int
    workload_id: WorkloadId
    cohort: CohortRole
    turn_id: int
    checkpoint_id: str
    pause_cycle_index: int
    visibility: IssueVisibility
    severity: SeverityLevel
    category: BugCategory
    oracle_name: str
    summary: str
    details: dict[str, Any] = Field(default_factory=dict)


class CohortTrialMetrics(BaseModel):
    cohort: CohortRole
    agent_verdict: AgentVerdict = AgentVerdict.SUCCESS
    ground_truth_verdict: GroundTruthVerdict = GroundTruthVerdict.CORRECT
    silent_correctness_failure: bool = False
    completed_turns: int = 0
    eligible_idle_gaps: int = 0
    autopause_delayed_by_cooldown_count: int = 0
    pause_cycles_completed: int = 0
    pause_cycles_failed: int = 0
    boundary_fast_reset_count: int = 0
    confirmed_mid_turn_autopause_count: int = 0
    suspected_mid_turn_autopause_count: int = 0
    suspected_mid_turn_spike_count: int = 0
    host_ip_observed_cycles: int = 0
    host_ip_drift_cycles: int = 0
    loud_issue_count: int = 0
    quiet_issue_count: int = 0
    duration_seconds: float = 0.0


class TrialReport(BaseModel):
    trial_id: int
    workload_id: WorkloadId
    backend_name: str
    is_calibration_only: bool = False
    cohort_metrics: dict[CohortRole, CohortTrialMetrics] = Field(default_factory=dict)
    records: list[CheckpointRecord] = Field(default_factory=list)
    issues: list[DetectedIssue] = Field(default_factory=list)


class WorkloadCohortAggregate(BaseModel):
    workload_id: WorkloadId
    cohort: CohortRole
    total_trials: int = 0
    failed_trials: int = 0
    trial_failure_rate: float = 0.0
    loud_failed_trials: int = 0
    quiet_only_failed_trials: int = 0
    # Two-Verdict silent correctness accounting:
    # strictly agent_verdict in {"success", "retried_success"} AND ground_truth_verdict == "wrong"
    silent_correctness_failed_trials: int = 0
    silent_correctness_failure_rate: float = 0.0
    agent_verdict_counts: dict[str, int] = Field(default_factory=dict)
    ground_truth_verdict_counts: dict[str, int] = Field(default_factory=dict)
    # Dual-denominator pause cycle accounting
    eligible_idle_gaps: int = 0
    autopause_delayed_by_cooldown_count: int = 0
    total_pause_cycles: int = 0       # strictly confirmed actually_paused cycles (completed + failed)
    failed_pause_cycles: int = 0
    cycle_failure_rate: float = 0.0   # Effective Cycle Fail Rate = failed_pause_cycles / total_pause_cycles
    effective_pause_trigger_rate: float = 0.0
    boundary_fast_reset_count: int = 0
    confirmed_mid_turn_autopause_count: int = 0
    suspected_mid_turn_autopause_count: int = 0
    suspected_mid_turn_spike_count: int = 0
    host_ip_observed_cycles: int = 0
    host_ip_drift_cycles: int = 0
    issues_by_visibility: dict[str, int] = Field(default_factory=dict)
    issues_by_severity: dict[str, int] = Field(default_factory=dict)
    issues_by_category: dict[str, int] = Field(default_factory=dict)


class ExperimentSummary(BaseModel):
    experiment_id: str
    backend_name: str
    is_calibration_only: bool = False
    calibration: CalibrationResult | None = None
    contract: ContractSpec
    injector: InjectorSpec
    aggregates: list[WorkloadCohortAggregate] = Field(default_factory=list)
    trials: list[TrialReport] = Field(default_factory=list)
