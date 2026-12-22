//! Native, operation-owned Plan A search. No legacy request/checkpoint, shared
//! cache, registry dispatch or persistence. Only one winner retains a matrix.
use super::*;
use crate::{
    AnalyticsParams, ContinuousCellDiagnostics, MatrixCell, RobustCell, StudyPhase,
    TerminationReason,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "resistance_study_search.rs"]
mod scheduling;
use scheduling::{Record, Scheduler};
use setups_analytics::MAX_HORIZON_MINUTES;

#[path = "resistance_post_chain.rs"]
pub mod post_chain;
pub use post_chain::*;

pub const RESISTANCE_STUDY_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResistanceStudyFailurePolicy {
    #[default]
    FailFast,
    ContinuousSetupCapInfeasible,
}
impl ResistanceStudyFailurePolicy {
    fn is_strict(&self) -> bool {
        *self == Self::FailFast
    }
}
fn is_false(value: &bool) -> bool {
    !*value
}
fn is_zero(value: &usize) -> bool {
    *value == 0
}

/// A proven lower bound, never a truncated raw count or an analytical result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResistanceSetupCapInfeasibility {
    pub group_hash: String,
    pub observed_raw_at_least: usize,
    pub allowed_raw: usize,
    /// True only when a previous proof for the same raw detector group avoided
    /// this evaluation entirely; its zero work then means actual no work.
    pub reused: bool,
    pub work: ResistanceBatchProgress,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResistanceStudyInfeasibleEvent {
    pub trial_index: usize,
    pub observed_raw_at_least: usize,
    pub allowed_raw: usize,
}

/// Controller-admitted exact requirement for THIS signal duration. Prefer new()
/// so admission reuses the shared exact-decimal calculator, never display f64.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResistanceAdmittedFrequencyProfile {
    pub profile_id: String,
    pub min_setups_per_day: f64,
    pub duration_seconds: u64,
    /// None means the exact minimum overflows usize: no candidate can pass.
    pub required_setup_count: Option<usize>,
}
impl ResistanceAdmittedFrequencyProfile {
    pub fn new(
        profile_id: impl Into<String>,
        min_setups_per_day: f64,
        from_unix: i64,
        to_unix: i64,
    ) -> StudyResult<Self> {
        let profile_id = profile_id.into();
        if profile_id.is_empty()
            || profile_id.len() > 128
            || profile_id.chars().any(char::is_control)
            || !min_setups_per_day.is_finite()
            || min_setups_per_day < 0.0
            || from_unix < 0
        {
            return Err(invalid("invalid native frequency profile"));
        }
        let duration_seconds = to_unix
            .checked_sub(from_unix)
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("positive native frequency duration required"))?
            as u64;
        Ok(Self {
            profile_id,
            min_setups_per_day,
            duration_seconds,
            required_setup_count: crate::frequency::required_count(
                min_setups_per_day,
                duration_seconds,
            ),
        })
    }
}
#[derive(Debug, Clone, Serialize)]
pub struct ResistanceNativeStudySpec {
    pub plan: ResistanceBatchPlan,
    pub options: ResistanceBatchOptions,
    pub research: ResistanceResearchSpec,
    pub objective: ResistanceResearchObjective,
    pub analytics_search: BTreeMap<String, Vec<Value>>,
    pub profile: ResistanceAdmittedFrequencyProfile,
    pub seed: u64,
    pub max_trials: usize,
    pub packet_size: usize,
    pub started_at_unix_ms: i64,
    /// Original absolute deadline; pause/restart never resets it.
    pub deadline_unix_ms: i64,
}
#[derive(Debug, Clone, Copy)]
pub struct ResistanceStudyLimits {
    pub research: ResistanceResearchLimits,
    pub max_retained_bytes: usize,
    pub max_checkpoint_bytes: usize,
    pub max_domain_values: usize,
    pub max_committed_core_steps: u64,
}
impl Default for ResistanceStudyLimits {
    fn default() -> Self {
        Self {
            research: ResistanceResearchLimits::default(),
            max_retained_bytes: 16 * 1024 * 1024,
            max_checkpoint_bytes: 8 * 1024 * 1024,
            max_domain_values: 5120,
            max_committed_core_steps: 100_000_000,
        }
    }
}
#[derive(Debug)]
pub enum ResistanceStudyError {
    Evaluation(ResistanceEvaluationError),
    InvalidRequest(String),
    InvalidCheckpoint(&'static str),
    EvaluatorContract(&'static str),
    ResourceLimit {
        resource: &'static str,
        requested: u128,
        limit: u128,
    },
}
impl fmt::Display for ResistanceStudyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "native resistance study: {self:?}")
    }
}
impl std::error::Error for ResistanceStudyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Evaluation(error) => Some(error),
            _ => None,
        }
    }
}
impl From<ResistanceEvaluationError> for ResistanceStudyError {
    fn from(error: ResistanceEvaluationError) -> Self {
        Self::Evaluation(error)
    }
}
type StudyResult<T> = std::result::Result<T, ResistanceStudyError>;
fn invalid(message: impl Into<String>) -> ResistanceStudyError {
    ResistanceStudyError::InvalidRequest(message.into())
}
fn bounded(resource: &'static str, requested: usize, limit: usize) -> StudyResult<()> {
    if requested > limit {
        Err(ResistanceStudyError::ResourceLimit {
            resource,
            requested: requested as u128,
            limit: limit as u128,
        })
    } else {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResistanceStudyTrial {
    pub trial_index: usize,
    pub candidate_id: String,
    pub params: ResistanceShortParams,
    pub analytics: AnalyticsParams,
    pub phase: StudyPhase,
}
/// Trusted native evaluator seam. An archive-backed implementation can replace
/// Cold without changing proposal order or introducing a legacy request.
pub struct ResistanceStudyTrialEvaluation {
    pub original: Option<ResistanceManualOriginal>,
    pub candidate_id: String,
    pub research_hash: String,
    pub matrix: Vec<MatrixCell>,
    pub diagnostics: Vec<ContinuousCellDiagnostics>,
    pub raw_setup_count: usize,
    pub cluster_selected_count: usize,
    pub eligible_setup_count: usize,
    pub core_steps: u64,
    pub assessments: u64,
}
/// Operation-local proof. A Weak prevents in-place mutation without keeping
/// the snapshot alive; Arc::make_mut detaches it before changing the data.
pub struct ResistanceVerifiedInput {
    input: std::sync::Weak<ResistanceStudyInput>,
    hash: String,
    max_input_bytes: usize,
    pub(super) research: Option<(usize, String)>,
    pub(super) identities: Option<Vec<Identity>>,
}
impl ResistanceVerifiedInput {
    pub(super) fn matches(&self, input: &ResistanceStudyInput) -> bool {
        self.input.upgrade().is_some_and(|owner| std::ptr::eq(owner.as_ref(), input))
    }

    fn matching_hash(&self, input: &ResistanceStudyInput, limits: &ResistanceStudyLimits) -> Option<String> {
        (self.matches(input)
            && self.max_input_bytes <= limits.research.detector.max_input_bytes)
            .then(|| self.hash.clone())
    }
}

pub trait ResistanceStudyEvaluator {
    fn verified_input(&self) -> Option<&ResistanceVerifiedInput> {
        None
    }
    fn evaluate(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        trial: &ResistanceStudyTrial,
        control: &ResistanceStudyEvaluationControl<'_>,
    ) -> StudyResult<ResistanceStudyTrialEvaluation>;
}
pub struct ResistanceStudyEvaluationControl<'a> {
    cancel: &'a CancelToken,
    local: CancelToken,
    clock: &'a dyn Fn() -> i64,
    wall_deadline: i64,
    monotonic_deadline: Instant,
    detector_work: std::cell::Cell<Option<ResistanceBatchProgress>>,
    frozen_scope: compact::Scope<'a>,
}
impl ResistanceStudyEvaluationControl<'_> {
    /// Trusted evaluators report actual successful detector work, including the
    /// final failed-cap minute. No scientific counts are inferred from this.
    pub fn observe_detector_progress(&self, progress: ResistanceBatchProgress) {
        self.detector_work.set(Some(progress));
    }
    pub fn stopped(&self) -> bool {
        let stopped = self.cancel.is_cancelled()
            || (self.clock)() >= self.wall_deadline
            || Instant::now() >= self.monotonic_deadline;
        if stopped {
            self.local.cancel();
        }
        stopped
    }
    pub fn cancel_token(&self) -> &CancelToken {
        &self.local
    }
}
pub struct ResistanceColdStudyEvaluator<'a> {
    pub input: &'a ResistanceStudyInput,
    pub limits: &'a ResistanceResearchLimits,
}
impl ResistanceStudyEvaluator for ResistanceColdStudyEvaluator<'_> {
    fn evaluate(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        trial: &ResistanceStudyTrial,
        control: &ResistanceStudyEvaluationControl<'_>,
    ) -> StudyResult<ResistanceStudyTrialEvaluation> {
        control.stopped();
        let mut research = spec.research.clone();
        research.analytics = trial.analytics.clone();
        research.required_setup_count = 0;
        let result = evaluate_resistance_research_batch_with_objective(
            self.input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: trial.candidate_id.clone(),
                params: trial.params.clone(),
            }],
            &spec.options,
            &research,
            &spec.objective,
            self.limits,
            control.cancel_token(),
            |p| {
                control.observe_detector_progress(p.detector);
                control.stopped();
            },
        )?;
        native_trial_result(result)
    }
}
fn native_trial_result(
    result: ResistanceResearchResult,
) -> StudyResult<ResistanceStudyTrialEvaluation> {
    let score = result
        .scores
        .into_iter()
        .next()
        .ok_or(ResistanceStudyError::EvaluatorContract(
            "missing native score",
        ))?;
    Ok(ResistanceStudyTrialEvaluation {
        original: None,
        candidate_id: score.candidate_id,
        research_hash: result.research_hash,
        matrix: score.matrix,
        diagnostics: score.diagnostics,
        raw_setup_count: score.raw_setup_count,
        cluster_selected_count: score.cluster_selected_count,
        eligible_setup_count: score.eligible_setup_count,
        core_steps: result.progress.detector.core_steps,
        assessments: result.progress.detector.assessments,
    })
}

/// Keep this adapter across pause/resume calls in one operation. Restarted
/// operations rebuild seals from frozen HLC, never from checkpoint/display JSON.
pub struct ResistanceArchivedStudyEvaluator<'a> {
    pub input: &'a ResistanceStudyInput,
    pub limits: &'a ResistanceResearchLimits,
    pub archives: ResistanceOperationArchives,
}

/// Same-process Continuous acceleration only. Move `store` through joined
/// packet workers/ACKs; drop or close it before winner-only post-chain work.
pub struct ResistanceCompactStudyEvaluator<'a> {
    pub input: &'a ResistanceStudyInput,
    pub limits: &'a ResistanceResearchLimits,
    pub store: ResistanceCompactStudyStore,
}
impl<'a> ResistanceCompactStudyEvaluator<'a> {
    pub fn new(
        input: &'a ResistanceStudyInput,
        limits: &'a ResistanceResearchLimits,
    ) -> StudyResult<Self> {
        Ok(Self {
            input,
            limits,
            store: ResistanceCompactStudyStore::new(Default::default())?,
        })
    }
    pub fn stats(&self) -> ResistanceCompactStoreStats {
        self.store.stats()
    }
    pub fn close(mut self) -> StudyResult<ResistanceCompactStoreStats> {
        let stats = self.store.stats();
        self.store.close();
        Ok(stats)
    }
}
impl ResistanceStudyEvaluator for ResistanceCompactStudyEvaluator<'_> {
    fn evaluate(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        trial: &ResistanceStudyTrial,
        control: &ResistanceStudyEvaluationControl<'_>,
    ) -> StudyResult<ResistanceStudyTrialEvaluation> {
        control.stopped();
        let mut research = spec.research.clone();
        research.analytics = trial.analytics.clone();
        research.required_setup_count = 0;
        let result = evaluate_resistance_research_batch_with_compact(
            self.input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: trial.candidate_id.clone(),
                params: trial.params.clone(),
            }],
            &spec.options,
            &research,
            &spec.objective,
            self.limits,
            control.cancel_token(),
            &mut self.store,
            control.frozen_scope,
            |p| {
                control.observe_detector_progress(p.detector);
                control.stopped();
            },
        )?;
        native_trial_result(result)
    }
}
impl<'a> ResistanceArchivedStudyEvaluator<'a> {
    pub fn new(
        input: &'a ResistanceStudyInput,
        limits: &'a ResistanceResearchLimits,
        root: &std::path::Path,
        archive_limits: ResistanceOperationArchiveLimits,
    ) -> StudyResult<Self> {
        Ok(Self {
            input,
            limits,
            archives: ResistanceOperationArchives::new(root, archive_limits)?,
        })
    }
    pub fn close(self) -> StudyResult<ResistanceOperationArchiveStats> {
        let stats = self.archives.stats();
        self.archives.close()?;
        Ok(stats)
    }
}
impl ResistanceStudyEvaluator for ResistanceArchivedStudyEvaluator<'_> {
    fn evaluate(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        trial: &ResistanceStudyTrial,
        control: &ResistanceStudyEvaluationControl<'_>,
    ) -> StudyResult<ResistanceStudyTrialEvaluation> {
        control.stopped();
        let mut research = spec.research.clone();
        research.analytics = trial.analytics.clone();
        research.required_setup_count = 0;
        let result = evaluate_resistance_research_batch_with_archives(
            self.input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: trial.candidate_id.clone(),
                params: trial.params.clone(),
            }],
            &spec.options,
            &research,
            &spec.objective,
            self.limits,
            control.cancel_token(),
            &mut self.archives,
            |p| {
                control.observe_detector_progress(p.detector);
                control.stopped();
            },
        )?;
        native_trial_result(result)
    }
}

/// Ephemeral Manual failure accounting, not an analytical or persisted result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResistanceManualOutputBudgetFailure {
    pub resource: &'static str,
    pub stage: &'static str,
    pub requested: u128,
    pub limit: u128,
    pub emitted_setups: usize,
    pub nonempty_vectors: usize,
    pub fixed_overhead_bytes: usize,
    pub used_setup_slots: usize,
    pub reserved_setup_slots: usize,
    pub setup_slot_bytes: usize,
    pub accepted_setup_heap_bytes: usize,
    pub accepted_prefix_budget_bytes: usize,
    pub pending_failed_charge_bytes: usize,
}

/// Paid prefix only. Distinct indices are counted separately per instrument and pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ResistanceManualVisitFailure {
    pub matrix: VisitPrefix,
    pub original: VisitPrefix,
    pub failed_window_paid: u64,
    pub in_original: bool,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct VisitPrefix {
    pub rows_started: u64,
    pub paid: u64,
    pub distinct: u64,
}

/// Manual-only evaluator: genuine winning-pair minutes travel with each
/// evaluable candidate, then only the committed incumbent survives a packet.
pub struct ResistanceManualStudyEvaluator<'a> {
    pub detector_observer: Option<&'a mut dyn FnMut(usize, ResistanceBatchProgress)>,
    pub input: &'a ResistanceStudyInput,
    pub limits: &'a ResistanceResearchLimits,
    pub archives: ResistanceOperationArchives,
    /// One operation-local failure, cleared on every evaluation. Never persisted.
    pub output_budget_failure: Option<&'a mut Option<ResistanceManualOutputBudgetFailure>>,
    pub visit_failure: Option<ResistanceManualVisitFailure>,
}
impl ResistanceStudyEvaluator for ResistanceManualStudyEvaluator<'_> {
    fn verified_input(&self) -> Option<&ResistanceVerifiedInput> {
        self.archives.verified.as_ref()
    }
    fn evaluate(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        trial: &ResistanceStudyTrial,
        control: &ResistanceStudyEvaluationControl<'_>,
    ) -> StudyResult<ResistanceStudyTrialEvaluation> {
        self.visit_failure = None;
        if let Some(failure) = self.output_budget_failure.as_deref_mut() {
            *failure = None;
        }
        control.stopped();
        let mut research = spec.research.clone();
        research.analytics = trial.analytics.clone();
        research.required_setup_count = 0;
        let mut accounting = OutputBudgetAccounting::default();
        let signals = super::ManualSignals::new(self.input, &spec.options,
            self.limits.detector.max_output_bytes, &mut accounting).inspect_err(|_| {
                if let Some(failure) = self.output_budget_failure.as_deref_mut() {
                    *failure = accounting.failure;
                }
            })?;
        let result = research::evaluate_resistance_research_archived_with_output_budget(
            self.input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: trial.candidate_id.clone(),
                params: trial.params.clone(),
            }],
            &spec.options,
            &research,
            &spec.objective,
            self.limits,
            control.cancel_token(),
            &mut self.archives,
            SetupReservation::Bitmap(&signals),
            Some(&mut accounting),
            |p| {
                control.observe_detector_progress(p.detector);
                if let Some(observer) = &mut self.detector_observer {
                    observer(trial.trial_index, p.detector);
                }
                control.stopped();
            },
        );
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                self.visit_failure = accounting.visit_failed.then_some(accounting.visits);
                if let Some(failure) = self.output_budget_failure.as_deref_mut() {
                    *failure = accounting.failure;
                }
                return Err(error.into());
            }
        };
        let score = result
            .scores
            .first()
            .ok_or(ResistanceStudyError::EvaluatorContract(
                "missing native manual score",
            ))?;
        let mut evaluated = ResistanceStudyTrialEvaluation {
            original: None,
            candidate_id: score.candidate_id.clone(),
            research_hash: result.research_hash.clone(),
            matrix: score.matrix.clone(),
            diagnostics: score.diagnostics.clone(),
            raw_setup_count: score.raw_setup_count,
            cluster_selected_count: score.cluster_selected_count,
            eligible_setup_count: score.eligible_setup_count,
            core_steps: result.progress.detector.core_steps,
            assessments: result.progress.detector.assessments,
        };
        if super::study::score(spec, &evaluated).is_some() {
            let pair = crate::select_robust_cell_for_mode(
                &evaluated.matrix,
                &research.tp_levels,
                &research.sl_levels,
                research.min_closed_per_cell,
                spec.objective.trend_mode,
            )
            .map_err(|e| invalid(e.to_string()))?
            .ok_or(ResistanceStudyError::EvaluatorContract(
                "scorable native manual matrix has no selected pair",
            ))?;
            let (original, _) = research::capture_resistance_original_with_budget(
                self.input,
                &spec.plan,
                &spec.options,
                &research,
                &spec.objective,
                self.limits,
                control.cancel_token(),
                result,
                pair,
                self.limits.detector.max_output_bytes.min(self.limits.detector.max_working_bytes),
                SetupReservation::Bitmap(&signals),
                Some(&mut accounting),
            ).inspect_err(|_| {
                self.visit_failure = accounting.visit_failed.then_some(accounting.visits);
            })?;
            evaluated.original = Some(original);
        }
        Ok(evaluated)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ResistanceStudyTrialSummary {
    pub trial_index: usize,
    pub eligible_setup_count: usize,
    pub objective_score: Option<f64>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResistanceStudyWinner {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original: Option<ResistanceManualOriginal>,
    pub trial: ResistanceStudyTrial,
    pub research_hash: String,
    pub objective_score: f64,
    pub mean_score: Option<f64>,
    pub eligible_setup_count: usize,
    pub matrix: Vec<MatrixCell>,
    pub diagnostics: Vec<ContinuousCellDiagnostics>,
    pub recommendation: Option<RobustCell>,
    pub has_neighbors: bool,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct ResistanceNativeStudyProgress {
    pub committed_trials: usize,
    pub committed_packets: usize,
    pub scorable_trials: usize,
    pub attempted_proposals: usize,
    pub invalid_proposals: usize,
    /// Actual whole-packet committed work, including infeasibility decisions;
    /// excludes effort in interrupted/discarded packets.
    pub committed_core_steps: u64,
    pub committed_assessments: u64,
    pub best_score: Option<f64>,
    pub elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub infeasible_trials: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_infeasible: Option<ResistanceStudyInfeasibleEvent>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResistanceNativeStudyOutcome {
    pub study_hash: String,
    pub input_hash: String,
    pub profile: ResistanceAdmittedFrequencyProfile,
    pub baseline: Option<ResistanceStudyTrialSummary>,
    pub best: Option<ResistanceStudyWinner>,
    pub progress: ResistanceNativeStudyProgress,
    pub reason: TerminationReason,
    #[serde(
        default,
        skip_serializing_if = "ResistanceStudyFailurePolicy::is_strict"
    )]
    pub failure_policy: ResistanceStudyFailurePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_setup_cap: Option<usize>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub baseline_infeasible: bool,
}
pub const RESISTANCE_STUDY_OUTCOME_VERSION: u16 = 1;

/// Native original result DTO, not a resumable cursor. Its checksum belongs to
/// the same authenticated persistence owner/manifest as the original study.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceNativeStudyResultV1 {
    pub version: u16,
    pub outcome: ResistanceNativeStudyOutcome,
}
impl ResistanceNativeStudyResultV1 {
    pub fn from_outcome(outcome: ResistanceNativeStudyOutcome) -> Self {
        Self {
            version: RESISTANCE_STUDY_OUTCOME_VERSION,
            outcome,
        }
    }
    pub fn encode(&self, limits: &ResistanceStudyLimits) -> StudyResult<(Vec<u8>, String)> {
        self.validate_shape(limits)?;
        let mut sink = crate::checkpoint::BoundedBytes {
            bytes: Vec::new(),
            limit: limits.max_checkpoint_bytes,
        };
        serde_json::to_writer(&mut sink, self).map_err(|_| {
            ResistanceStudyError::ResourceLimit {
                resource: "native_outcome_bytes",
                requested: limits.max_checkpoint_bytes.saturating_add(1) as u128,
                limit: limits.max_checkpoint_bytes as u128,
            }
        })?;
        let sha = format!("{:x}", Sha256::digest(&sink.bytes));
        Ok((sink.bytes, sha))
    }
    pub fn decode(
        bytes: &[u8],
        expected_sha256: &str,
        limits: &ResistanceStudyLimits,
    ) -> StudyResult<Self> {
        bounded(
            "native_outcome_bytes",
            bytes.len(),
            limits.max_checkpoint_bytes,
        )?;
        if format!("{:x}", Sha256::digest(bytes)) != expected_sha256 {
            return Err(invalid("native outcome digest mismatch"));
        }
        let value: Value =
            serde_json::from_slice(bytes).map_err(|_| invalid("invalid native outcome JSON"))?;
        let result: Self =
            serde_json::from_value(value).map_err(|_| invalid("invalid native outcome schema"))?;
        result.validate_shape(limits)?;
        Ok(result)
    }
    fn validate_shape(&self, limits: &ResistanceStudyLimits) -> StudyResult<()> {
        let outcome = &self.outcome;
        let p = &outcome.progress;
        let f = &outcome.profile;
        if self.version != RESISTANCE_STUDY_OUTCOME_VERSION
            || !hex(&outcome.study_hash)
            || !hex(&outcome.input_hash)
            || p.committed_trials > 4096
            || p.scorable_trials > p.committed_trials
            || outcome.baseline.is_some()
                != (p.committed_trials > 0 && !outcome.baseline_infeasible)
            || outcome.best.is_some() != (p.scorable_trials > 0)
            || p.scorable_trials.saturating_add(p.infeasible_trials) > p.committed_trials
            || (p.infeasible_trials == 0) != p.last_infeasible.is_none()
            || p.last_infeasible.is_some_and(|e| {
                e.trial_index >= p.committed_trials
                    || e.allowed_raw.checked_add(1) != Some(e.observed_raw_at_least)
            })
            || (outcome.failure_policy.is_strict()
                && (outcome.candidate_setup_cap.is_some()
                    || outcome.baseline_infeasible
                    || p.infeasible_trials != 0))
            || (!outcome.failure_policy.is_strict() && outcome.candidate_setup_cap.is_none())
            || (outcome.baseline_infeasible
                && (p.infeasible_trials == 0
                    || p.committed_trials == 0
                    || outcome
                        .best
                        .as_ref()
                        .is_some_and(|w| w.trial.trial_index == 0)))
            || f.profile_id.is_empty()
            || f.profile_id.len() > 128
            || f.profile_id.chars().any(char::is_control)
            || f.duration_seconds == 0
            || !f.min_setups_per_day.is_finite()
            || f.min_setups_per_day < 0.0
            || f.required_setup_count
                != crate::frequency::required_count(f.min_setups_per_day, f.duration_seconds)
        {
            return Err(invalid("invalid native outcome header/profile/frontier"));
        }
        if p.committed_core_steps > limits.max_committed_core_steps {
            return Err(ResistanceStudyError::ResourceLimit {
                resource: "native_committed_core_steps",
                requested: p.committed_core_steps as u128,
                limit: limits.max_committed_core_steps as u128,
            });
        }
        if let Some(b) = &outcome.baseline {
            if b.trial_index != 0
                || b.eligible_setup_count > limits.research.detector.max_setups
                || b.objective_score.is_some_and(|v| !v.is_finite())
            {
                return Err(invalid("invalid native outcome baseline"));
            }
        }
        if p.best_score.map(f64::to_bits)
            != outcome.best.as_ref().map(|w| w.objective_score.to_bits())
        {
            return Err(invalid("native outcome best score differs"));
        }
        if let Some(w) = &outcome.best {
            if let Some(original) = &w.original {
                let cell = w
                    .matrix
                    .iter()
                    .find(|c| c.tp_pct == original.tp_pct && c.sl_pct == original.sl_pct)
                    .ok_or_else(|| invalid("native original selected cell missing"))?;
                original.validate(cell, limits.max_retained_bytes)?;
                if original.to_unix.checked_sub(original.from_unix)
                    != i64::try_from(outcome.profile.duration_seconds).ok()
                {
                    return Err(invalid("native original duration differs"));
                }
            }
            if w.trial.trial_index >= p.committed_trials
                || w.trial.candidate_id.len() > 256
                || !hex(&w.research_hash)
                || !w.objective_score.is_finite()
                || w.mean_score.is_some_and(|v| !v.is_finite())
                || w.matrix.is_empty()
                || w.matrix.len() > 4096
                || (!w.diagnostics.is_empty() && w.diagnostics.len() != w.matrix.len())
                || w.eligible_setup_count > limits.research.detector.max_setups
            {
                return Err(invalid("invalid native outcome winner"));
            }
            w.trial
                .params
                .validate()
                .map_err(|e| invalid(e.to_string()))?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    version: u16,
    study_hash: String,
    input_hash: String,
    ledger: Vec<Record>,
    baseline: Option<ResistanceStudyTrialSummary>,
    winner: Option<ResistanceStudyWinner>,
    progress: ResistanceNativeStudyProgress,
    #[serde(
        default,
        skip_serializing_if = "ResistanceStudyFailurePolicy::is_strict"
    )]
    failure_policy: ResistanceStudyFailurePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    candidate_setup_cap: Option<usize>,
    #[serde(default, skip_serializing_if = "is_false")]
    baseline_infeasible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline_setup_cap: Option<ResistanceSetupCapInfeasibility>,
}
pub struct ResistanceStudyCheckpoint {
    wire: Wire,
}
pub enum ResistanceNativeStudyExit {
    Finished(ResistanceNativeStudyOutcome),
    Suspended(ResistanceStudyCheckpoint),
}
impl ResistanceStudyCheckpoint {
    pub fn initial_manual(
        spec: &ResistanceNativeStudySpec,
        input: &std::sync::Arc<ResistanceStudyInput>,
        limits: &ResistanceStudyLimits,
        cancel: &CancelToken,
        threads: usize,
        archives: &mut ResistanceOperationArchives,
    ) -> StudyResult<Self> {
        let checkpoint = Self::initial_with_threads(
            spec, input, limits, cancel, ResistanceStudyFailurePolicy::FailFast, threads,
        )?;
        archives.verified = Some(ResistanceVerifiedInput {
            input: std::sync::Arc::downgrade(input),
            hash: checkpoint.input_hash().to_owned(),
            max_input_bytes: limits.research.detector.max_input_bytes,
            research: None,
            identities: None,
        });
        Ok(checkpoint)
    }
    /// Mint a genesis cursor only after validating the exact original spec and
    /// frozen HLC/OHLC universe. No evaluator, clock reset or proposal is run.
    pub fn initial(
        spec: &ResistanceNativeStudySpec,
        input: &ResistanceStudyInput,
        limits: &ResistanceStudyLimits,
        cancel: &CancelToken,
    ) -> StudyResult<Self> {
        Self::initial_with_policy(
            spec,
            input,
            limits,
            cancel,
            ResistanceStudyFailurePolicy::FailFast,
        )
    }
    pub fn initial_with_policy(
        spec: &ResistanceNativeStudySpec,
        input: &ResistanceStudyInput,
        limits: &ResistanceStudyLimits,
        cancel: &CancelToken,
        failure_policy: ResistanceStudyFailurePolicy,
    ) -> StudyResult<Self> {
        Self::initial_with_threads(spec, input, limits, cancel, failure_policy, 1)
    }
    pub fn initial_with_threads(
        spec: &ResistanceNativeStudySpec,
        input: &ResistanceStudyInput,
        limits: &ResistanceStudyLimits,
        cancel: &CancelToken,
        failure_policy: ResistanceStudyFailurePolicy,
        threads: usize,
    ) -> StudyResult<Self> {
        validate_resistance_study_spec_with_policy(spec, limits, failure_policy)?;
        let (_, input_hash) = frozen_scope(spec, input, limits, cancel, threads, None)?;
        let candidate_setup_cap = setup_cap_for_policy(failure_policy, limits);
        let study_hash = policy_scope_hash(spec, &input_hash, failure_policy, candidate_setup_cap)?;
        let checkpoint = Self {
            wire: Wire {
                version: RESISTANCE_STUDY_VERSION,
                study_hash,
                input_hash,
                ledger: Vec::new(),
                baseline: None,
                winner: None,
                progress: ResistanceNativeStudyProgress::default(),
                failure_policy,
                candidate_setup_cap,
                baseline_infeasible: false,
                baseline_setup_cap: None,
            },
        };
        checkpoint.encode(limits)?;
        Ok(checkpoint)
    }
    pub fn study_hash(&self) -> &str {
        &self.wire.study_hash
    }
    pub fn input_hash(&self) -> &str {
        &self.wire.input_hash
    }
    pub fn progress(&self) -> ResistanceNativeStudyProgress {
        self.wire.progress
    }
    /// Public progress describes confirmed work, not the next uncommitted trial.
    /// Reading existing ledger metadata does not change checkpoint bytes.
    pub fn last_committed_phase(&self) -> StudyPhase {
        self.wire
            .ledger
            .last()
            .map_or(StudyPhase::Initial, |record| record.phase)
    }
    pub fn failure_policy(&self) -> ResistanceStudyFailurePolicy {
        self.wire.failure_policy
    }
    pub fn candidate_setup_cap(&self) -> Option<usize> {
        self.wire.candidate_setup_cap
    }
    /// Decode with the owner's trusted checksum first. expected_input_hash is
    /// the authenticated native input hash retained by that same owner, not a
    /// request field. Stop validates the committed cursor without an evaluator
    /// or requiring cancelled acquisition to reread the entire frozen snapshot.
    pub fn into_cancelled_outcome(
        self,
        spec: &ResistanceNativeStudySpec,
        expected_input_hash: &str,
        limits: &ResistanceStudyLimits,
        stopped_at_unix_ms: i64,
    ) -> StudyResult<ResistanceNativeStudyOutcome> {
        if stopped_at_unix_ms < spec.started_at_unix_ms {
            return Err(invalid("stop clock precedes original study start"));
        }
        validate_resistance_study_spec_with_policy(spec, limits, self.wire.failure_policy)?;
        self.encode(limits)?;
        if self.wire.input_hash != expected_input_hash
            || self.wire.candidate_setup_cap
                != setup_cap_for_policy(self.wire.failure_policy, limits)
            || self.wire.study_hash
                != policy_scope_hash(
                    spec,
                    expected_input_hash,
                    self.wire.failure_policy,
                    self.wire.candidate_setup_cap,
                )?
        {
            return Err(ResistanceStudyError::InvalidCheckpoint(
                "stop native spec/input identity differs",
            ));
        }
        let mut scheduler = Scheduler::new(spec, limits)?;
        verify_resume(
            spec,
            &self.wire.study_hash,
            &self.wire,
            &mut scheduler,
            limits,
        )?;
        let mut wire = self.wire;
        wire.progress.elapsed_ms = wire
            .progress
            .elapsed_ms
            .max(stopped_at_unix_ms.saturating_sub(spec.started_at_unix_ms) as u64);
        Ok(ResistanceNativeStudyOutcome {
            study_hash: wire.study_hash,
            input_hash: wire.input_hash,
            profile: spec.profile.clone(),
            baseline: wire.baseline,
            best: wire.winner,
            progress: wire.progress,
            reason: TerminationReason::Cancelled,
            failure_policy: wire.failure_policy,
            candidate_setup_cap: wire.candidate_setup_cap,
            baseline_infeasible: wire.baseline_infeasible,
        })
    }
    pub fn encode(&self, limits: &ResistanceStudyLimits) -> StudyResult<(Vec<u8>, String)> {
        let mut sink = crate::checkpoint::BoundedBytes {
            bytes: Vec::new(),
            limit: limits.max_checkpoint_bytes,
        };
        serde_json::to_writer(&mut sink, &self.wire).map_err(|error| {
            if error.is_io() {
                ResistanceStudyError::ResourceLimit {
                    resource: "checkpoint_bytes",
                    requested: limits.max_checkpoint_bytes.saturating_add(1) as u128,
                    limit: limits.max_checkpoint_bytes as u128,
                }
            } else {
                ResistanceStudyError::InvalidCheckpoint("checkpoint encoding")
            }
        })?;
        let hash = format!("{:x}", Sha256::digest(&sink.bytes));
        Ok((sink.bytes, hash))
    }
    /// expected_sha256 belongs to the trusted checkpoint owner/manifest, not an
    /// editable header in these bytes. Structural/cursor checks also run later.
    pub fn decode(
        bytes: &[u8],
        expected_sha256: &str,
        limits: &ResistanceStudyLimits,
    ) -> StudyResult<Self> {
        bounded("checkpoint_bytes", bytes.len(), limits.max_checkpoint_bytes)?;
        if format!("{:x}", Sha256::digest(bytes)) != expected_sha256 {
            return Err(ResistanceStudyError::InvalidCheckpoint(
                "checkpoint digest mismatch",
            ));
        }
        // Value preserves arbitrary-precision numeric spelling before typed
        // conversion, avoiding streaming-f64 drift of saved native matrices.
        let value: Value = serde_json::from_slice(bytes).map_err(|_| {
            ResistanceStudyError::InvalidCheckpoint("invalid native checkpoint JSON")
        })?;
        let wire: Wire = serde_json::from_value(value).map_err(|_| {
            ResistanceStudyError::InvalidCheckpoint("invalid native checkpoint schema")
        })?;
        if wire.version != RESISTANCE_STUDY_VERSION || wire.ledger.len() > 4096 {
            return Err(ResistanceStudyError::InvalidCheckpoint(
                "unsupported native checkpoint/version/count",
            ));
        }
        Ok(Self { wire })
    }
}

fn input_hash(
    input: &ResistanceStudyInput,
    limits: &ResistanceStudyLimits,
    cancel: &CancelToken,
) -> StudyResult<String> {
    input_hash_with_threads(input, limits, cancel, 1)
}

fn input_hash_with_threads(
    input: &ResistanceStudyInput,
    limits: &ResistanceStudyLimits,
    cancel: &CancelToken,
    threads: usize,
) -> StudyResult<String> {
    let identities = super::validate_sources_with_threads(input, &limits.research.detector, cancel, threads)?;
    if identities.is_empty() {
        return Err(invalid("study needs a nonempty frozen universe"));
    }
    let mut hash = Sha256::new();
    hash.update(serde_json::to_vec(&identities).map_err(|e| invalid(e.to_string()))?);
    for data in &input.instruments {
        hash.update(data.source.instrument_id.to_le_bytes());
        hash.update((data.candles.len() as u64).to_le_bytes());
        for candle in &data.candles {
            cancelled(cancel, 0)?;
            hash.update(candle.open_time_unix.to_le_bytes());
            if candle.low > candle.open.min(candle.close)
                || candle.high < candle.open.max(candle.close)
                || candle.low > candle.high
            {
                return Err(invalid("invalid native frozen analytics OHLC geometry"));
            }
            for value in [candle.open, candle.high, candle.low, candle.close] {
                hash.update(value.to_bits().to_le_bytes());
            }
        }
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn study_scope_hash(spec: &ResistanceNativeStudySpec, input_hash: &str) -> StudyResult<String> {
    digest(&(
        "resistance-native-study",
        RESISTANCE_STUDY_VERSION,
        RESISTANCE_SHORT_ALGORITHM_ID,
        RESISTANCE_SHORT_ALGORITHM_VERSION,
        RESISTANCE_DEPENDENCIES,
        spec,
        input_hash,
    ))
    .map_err(Into::into)
}
fn setup_cap_for_policy(
    policy: ResistanceStudyFailurePolicy,
    limits: &ResistanceStudyLimits,
) -> Option<usize> {
    (!policy.is_strict()).then_some(limits.research.detector.max_setups)
}
fn policy_scope_hash(
    spec: &ResistanceNativeStudySpec,
    input_hash: &str,
    policy: ResistanceStudyFailurePolicy,
    cap: Option<usize>,
) -> StudyResult<String> {
    let strict = study_scope_hash(spec, input_hash)?;
    match (policy, cap) {
        (ResistanceStudyFailurePolicy::FailFast, None) => Ok(strict),
        (ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible, Some(cap)) => {
            digest(&("resistance-continuous-setup-cap-v1", strict, cap)).map_err(Into::into)
        }
        _ => Err(invalid("native failure policy/cap identity mismatch")),
    }
}
pub fn validate_resistance_study_spec_with_policy(
    spec: &ResistanceNativeStudySpec,
    limits: &ResistanceStudyLimits,
    policy: ResistanceStudyFailurePolicy,
) -> StudyResult<()> {
    validate_resistance_study_spec(spec, limits)?;
    validate_failure_policy(spec, policy)?;
    validate_policy_budget(spec, limits, policy)
}
fn validate_policy_budget(
    spec: &ResistanceNativeStudySpec,
    limits: &ResistanceStudyLimits,
    policy: ResistanceStudyFailurePolicy,
) -> StudyResult<()> {
    if !policy.is_strict() {
        // Per-trial headroom covers both ledger copies plus the bounded
        // operation-local group proof index; no raw setups/matrices are cached.
        bounded(
            "native_retained_bytes",
            retained_bytes(spec)
                .saturating_add(spec.max_trials.saturating_mul(1024))
                .saturating_add(1024),
            limits.max_retained_bytes,
        )?;
    }
    Ok(())
}
fn validate_failure_policy(
    spec: &ResistanceNativeStudySpec,
    policy: ResistanceStudyFailurePolicy,
) -> StudyResult<()> {
    if !policy.is_strict()
        && (!matches!(
            spec.options.bootstrap,
            ResistanceBootstrap::CausalWarmup { .. }
        ) || spec.research.setup_maturity != 0.0
            || spec.objective.observation_cutoff.is_none())
    {
        return Err(invalid(
            "continuous setup-cap policy requires causal bootstrap and frozen cutoff",
        ));
    }
    Ok(())
}

/// Input-free admission uses execution's native schema/domain/resource/byte
/// checks. Frozen source identity and cutoff are checked by initial().
pub fn validate_resistance_study_spec(
    spec: &ResistanceNativeStudySpec,
    limits: &ResistanceStudyLimits,
) -> StudyResult<()> {
    validate(spec, limits)?;
    validated_scheduler(spec, limits).map(|_| ())
}
fn validated_scheduler(
    spec: &ResistanceNativeStudySpec,
    limits: &ResistanceStudyLimits,
) -> StudyResult<Scheduler> {
    let scheduler = Scheduler::new(spec, limits)?;
    let mut sink = crate::checkpoint::BoundedBytes {
        bytes: Vec::new(),
        limit: 512 * 1024,
    };
    serde_json::to_writer(&mut sink, spec).map_err(|_| ResistanceStudyError::ResourceLimit {
        resource: "native_spec_bytes",
        requested: 512 * 1024 + 1,
        limit: 512 * 1024,
    })?;
    Ok(scheduler)
}
fn frozen_scope(
    spec: &ResistanceNativeStudySpec,
    input: &ResistanceStudyInput,
    limits: &ResistanceStudyLimits,
    cancel: &CancelToken,
    threads: usize,
    verified: Option<&ResistanceVerifiedInput>,
) -> StudyResult<(String, String)> {
    let input_hash = match verified.and_then(|proof| proof.matching_hash(input, limits)) {
        Some(hash) => {
            cancelled(cancel, 0)?;
            hash
        }
        None => input_hash_with_threads(input, limits, cancel, threads)?,
    };
    let last_close = (spec.options.to_unix - 1).div_euclid(60) * 60;
    if input.instruments.iter().any(|data| {
        data.source.canonical_start_unix < last_close && data.source.through_unix < last_close
    }) {
        return Err(invalid(
            "native study frozen prefix cannot cover requested signal closes",
        ));
    }
    if let Some(cutoff) = spec.objective.observation_cutoff {
        if cutoff < 0
            || cutoff % 60 != 0
            || input.instruments.iter().any(|data| {
                data.source.observation_cutoff != cutoff
                    || (data.source.canonical_start_unix < last_close && cutoff < last_close)
            })
        {
            return Err(invalid("native study cutoff differs from frozen universe"));
        }
    }
    Ok((study_scope_hash(spec, &input_hash)?, input_hash))
}

fn validate(spec: &ResistanceNativeStudySpec, limits: &ResistanceStudyLimits) -> StudyResult<()> {
    let duration = spec
        .options
        .to_unix
        .checked_sub(spec.options.from_unix)
        .filter(|d| *d > 0)
        .ok_or_else(|| invalid("positive signal duration required"))?;
    let budget = spec
        .deadline_unix_ms
        .checked_sub(spec.started_at_unix_ms)
        .ok_or_else(|| invalid("invalid original deadline"))?;
    if spec.options.from_unix < 0
        || spec.options.to_unix > 253_402_300_740
        || spec.options.run_id.is_empty()
        || spec.options.run_id.len() > 256
        || spec.options.run_id.chars().any(char::is_control)
        || !(1..=4096).contains(&spec.max_trials)
        || !(1..=64).contains(&spec.packet_size)
        || spec.started_at_unix_ms < 0
        || !(1..=86_400_000).contains(&budget)
        || spec.research.required_setup_count != 0
        || spec.profile.duration_seconds != duration as u64
        || spec.profile.profile_id.is_empty()
        || spec.profile.profile_id.len() > 128
        || spec.profile.profile_id.chars().any(char::is_control)
        || !spec.profile.min_setups_per_day.is_finite()
        || spec.profile.min_setups_per_day < 0.0
        || (spec.profile.min_setups_per_day == 0.0 && spec.profile.required_setup_count != Some(0))
        || (spec.profile.min_setups_per_day > 0.0 && spec.profile.required_setup_count == Some(0))
        || spec.profile.required_setup_count
            != crate::frequency::required_count(spec.profile.min_setups_per_day, duration as u64)
    {
        return Err(invalid(
            "invalid native budget/profile/context; research count must be zero and admission duration exact",
        ));
    }
    spec.plan
        .base
        .validate()
        .map_err(|e| invalid(e.to_string()))?;
    crate::validation::validate_analytics(&spec.research.analytics)
        .map_err(|e| invalid(e.to_string()))?;
    if !(1..=MAX_HORIZON_MINUTES).contains(&spec.research.horizon_minutes)
        || spec.research.min_closed_per_cell == 0
        || !spec.research.setup_maturity.is_finite()
        || !(0.0..=1.0).contains(&spec.research.setup_maturity)
        || (spec.research.setup_maturity * 10.0 - (spec.research.setup_maturity * 10.0).round())
            .abs()
            > 1e-9
        || (matches!(
            spec.options.bootstrap,
            ResistanceBootstrap::CausalWarmup { .. }
        ) && spec.research.setup_maturity != 0.0)
    {
        return Err(invalid("invalid native research horizon/maturity/minimum"));
    }
    for axis in [&spec.research.tp_levels, &spec.research.sl_levels] {
        if axis.is_empty()
            || axis.len() > 64
            || axis
                .iter()
                .enumerate()
                .any(|(i, v)| !v.is_finite() || *v <= 0.0 || *v > 100.0 || axis[..i].contains(v))
        {
            return Err(invalid("invalid native fixed TP/SL axes"));
        }
    }
    if !spec.objective.min_mean_expectancy.is_finite()
        || !spec.objective.min_forecast_expectancy.is_finite()
        || !(0.0..=100.0).contains(&spec.objective.min_forecast_expectancy)
        || ((!spec.objective.trend_mode.is_mean() || spec.objective.forecast.is_some())
            && spec.objective.observation_cutoff.is_none())
    {
        return Err(invalid("invalid fixed native objective"));
    }
    if let Some(recipe) = spec.objective.forecast {
        recipe
            .validate_for_study()
            .map_err(|e| invalid(e.to_string()))?;
    }
    bounded(
        "native_retained_bytes",
        retained_bytes(spec),
        limits.max_retained_bytes,
    )?;
    Ok(())
}
fn retained_bytes(spec: &ResistanceNativeStudySpec) -> usize {
    let cells = spec.research.tp_levels.len() * spec.research.sl_levels.len();
    spec.max_trials
        .saturating_mul(2 * (1024 + 20 * size_of::<usize>()))
        .saturating_add((spec.packet_size + 1).saturating_mul(
            4096 + cells * (size_of::<MatrixCell>() + size_of::<ContinuousCellDiagnostics>()),
        ))
        .saturating_add(1024 * 1024)
}
fn score(
    spec: &ResistanceNativeStudySpec,
    evaluation: &ResistanceStudyTrialEvaluation,
) -> Option<f64> {
    if !spec
        .profile
        .required_setup_count
        .is_some_and(|minimum| evaluation.eligible_setup_count >= minimum)
    {
        return None;
    }
    crate::score_matrix(&evaluation.matrix, spec.research.min_closed_per_cell)
}
fn evaluation_hash(evaluation: &ResistanceStudyTrialEvaluation) -> StudyResult<String> {
    let hash = digest(&(
        &evaluation.candidate_id,
        &evaluation.research_hash,
        &evaluation.matrix,
        &evaluation.diagnostics,
        evaluation.raw_setup_count,
        evaluation.cluster_selected_count,
        evaluation.eligible_setup_count,
        evaluation.core_steps,
        evaluation.assessments,
    ))
    .map_err(ResistanceStudyError::from)?;
    match &evaluation.original {
        Some(original) => digest(&(hash, original)).map_err(Into::into),
        None => Ok(hash),
    }
}
fn validate_evaluation(
    spec: &ResistanceNativeStudySpec,
    trial: &ResistanceStudyTrial,
    evaluation: &ResistanceStudyTrialEvaluation,
    limits: &ResistanceStudyLimits,
) -> StudyResult<()> {
    let failure = ResistanceStudyError::EvaluatorContract;
    if let Some(original) = &evaluation.original {
        let cell = evaluation
            .matrix
            .iter()
            .find(|c| c.tp_pct == original.tp_pct && c.sl_pct == original.sl_pct)
            .ok_or_else(|| failure("native original pair missing"))?;
        original.validate(cell, limits.max_retained_bytes / (spec.packet_size + 2))?;
        let rows = original
            .model_daily
            .iter()
            .try_fold(0u64, |sum, day| sum.checked_add(day.row_count))
            .ok_or_else(|| failure("native original row count overflow"))?;
        if rows != evaluation.eligible_setup_count as u64 + cell.no_data_count as u64 {
            return Err(failure("native original scientific row weights differ"));
        }
        if original.from_unix != spec.options.from_unix
            || original.to_unix != spec.options.to_unix
            || Some(original.observation_cutoff) != spec.objective.observation_cutoff
        {
            return Err(failure("native original scope differs"));
        }
    }
    if evaluation.candidate_id != trial.candidate_id
        || !hex(&evaluation.research_hash)
        || evaluation.matrix.len() != spec.research.tp_levels.len() * spec.research.sl_levels.len()
        || evaluation.eligible_setup_count > evaluation.cluster_selected_count
        || evaluation.cluster_selected_count > evaluation.raw_setup_count
        || evaluation.raw_setup_count > limits.research.detector.max_setups
        || (spec.objective.observation_cutoff.is_some() != !evaluation.diagnostics.is_empty())
        || (!evaluation.diagnostics.is_empty()
            && evaluation.diagnostics.len() != evaluation.matrix.len())
    {
        return Err(failure("native trial identity/shape/population mismatch"));
    }
    for (index, cell) in evaluation.matrix.iter().enumerate() {
        if cell.tp_pct != spec.research.tp_levels[index / spec.research.sl_levels.len()]
            || cell.sl_pct != spec.research.sl_levels[index % spec.research.sl_levels.len()]
            || cell.closed_count as u128 != cell.tp_count as u128 + cell.sl_count as u128
            || [
                cell.risk_expectancy,
                cell.mean_risk_expectancy,
                cell.forecast_risk_expectancy,
                cell.avg_move_pct,
            ]
            .into_iter()
            .flatten()
            .any(|v| !v.is_finite())
        {
            return Err(failure("native trial cell invariant failed"));
        }
        let unknown = if let Some(diagnostic) = evaluation.diagnostics.get(index) {
            if diagnostic.tp_pct != cell.tp_pct || diagnostic.sl_pct != cell.sl_pct {
                return Err(failure("native diagnostic axes mismatch"));
            }
            diagnostic.observation_gap_count as u128 + diagnostic.right_censored_count as u128
        } else {
            0
        };
        if cell.closed_count as u128 + cell.unclosed_count as u128 + unknown
            != evaluation.eligible_setup_count as u128
            || evaluation.eligible_setup_count as u128
                + cell.no_data_count as u128
                + cell.price_change_filtered_count as u128
                != evaluation.cluster_selected_count as u128
        {
            return Err(failure("native eligible/closed population mismatch"));
        }
        if !spec.objective.trend_mode.is_mean()
            && cell.risk_expectancy.is_some()
            && (cell.mean_risk_expectancy.is_none() || cell.forecast_risk_expectancy.is_none())
        {
            return Err(failure("forward metric lacks original mean/pure forecast"));
        }
    }
    Ok(())
}
fn hex(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}
fn winner(
    spec: &ResistanceNativeStudySpec,
    trial: ResistanceStudyTrial,
    evaluation: ResistanceStudyTrialEvaluation,
    metric: f64,
) -> StudyResult<ResistanceStudyWinner> {
    let passes = if spec.objective.trend_mode.is_mean() {
        metric >= spec.objective.min_mean_expectancy
    } else {
        metric > spec.objective.min_forecast_expectancy
    };
    let recommendation = if passes {
        crate::select_robust_cell_for_mode(
            &evaluation.matrix,
            &spec.research.tp_levels,
            &spec.research.sl_levels,
            spec.research.min_closed_per_cell,
            spec.objective.trend_mode,
        )
        .map_err(|e| invalid(e.to_string()))?
    } else {
        None
    };
    Ok(ResistanceStudyWinner {
        original: evaluation.original,
        trial,
        research_hash: evaluation.research_hash,
        objective_score: metric,
        mean_score: crate::score_period_mean(&evaluation.matrix, spec.research.min_closed_per_cell),
        eligible_setup_count: evaluation.eligible_setup_count,
        has_neighbors: evaluation.matrix.len() > 1,
        matrix: evaluation.matrix,
        diagnostics: evaluation.diagnostics,
        recommendation,
    })
}

fn verify_cap_proof(
    proof: &ResistanceSetupCapInfeasibility,
    trial: &ResistanceStudyTrial,
    groups: &mut BTreeMap<String, ResistanceSetupCapInfeasibility>,
    limits: &ResistanceStudyLimits,
) -> StudyResult<()> {
    let bad = ResistanceStudyError::InvalidCheckpoint;
    if proof.group_hash != scheduling::raw_group_key(&trial.params)?
        || proof.allowed_raw != limits.research.detector.max_setups
        || proof.allowed_raw.checked_add(1) != Some(proof.observed_raw_at_least)
    {
        return Err(bad("native infeasible group/cap proof differs"));
    }
    if let Some(previous) = groups.get(&proof.group_hash) {
        if !proof.reused
            || proof.work != ResistanceBatchProgress::default()
            || proof.observed_raw_at_least != previous.observed_raw_at_least
        {
            return Err(bad("native infeasible sibling work/proof differs"));
        }
    } else {
        if proof.reused
            || proof.work.setups != proof.allowed_raw
            || proof.work.core_steps > limits.research.detector.max_core_steps
        {
            return Err(bad("native original infeasible proof has invalid work"));
        }
        groups.insert(proof.group_hash.clone(), proof.clone());
    }
    Ok(())
}
fn verify_resume(
    spec: &ResistanceNativeStudySpec,
    scope: &str,
    wire: &Wire,
    scheduler: &mut Scheduler,
    limits: &ResistanceStudyLimits,
) -> StudyResult<BTreeMap<String, ResistanceSetupCapInfeasibility>> {
    let bad = ResistanceStudyError::InvalidCheckpoint;
    if wire.version != RESISTANCE_STUDY_VERSION
        || wire.ledger.len() > spec.max_trials
        || wire.progress.committed_trials > spec.max_trials
        || !hex(&wire.study_hash)
        || !hex(&wire.input_hash)
        || wire.candidate_setup_cap != setup_cap_for_policy(wire.failure_policy, limits)
        || wire.study_hash != scope
        || wire.baseline_infeasible != wire.baseline_setup_cap.is_some()
        || (wire.failure_policy.is_strict()
            && (wire.baseline_infeasible || wire.progress.infeasible_trials != 0))
    {
        return Err(bad("native cursor header/count mismatch"));
    }
    let mut groups = BTreeMap::new();
    if wire.progress.committed_trials == 0 {
        let mut empty = wire.progress;
        empty.elapsed_ms = 0;
        if wire.baseline.is_some()
            || wire.winner.is_some()
            || wire.baseline_infeasible
            || !wire.ledger.is_empty()
            || empty != ResistanceNativeStudyProgress::default()
        {
            return Err(bad("native genesis cursor contains uncommitted state"));
        }
        return Ok(groups);
    }
    let mut at = 0;
    let mut packets = 0;
    let mut core = 0_u64;
    let mut assessments = 0_u64;
    let mut baseline = None;
    let mut infeasible = 0;
    let mut last_infeasible = None;
    let mut best: Option<(&Record, ResistanceStudyTrial)> = None;
    while scheduler.committed() < wire.progress.committed_trials {
        let proposals = scheduler.packet(spec, scope, || false)?;
        if proposals.is_empty()
            || scheduler.committed() + proposals.len() > wire.progress.committed_trials
        {
            return Err(bad("checkpoint cuts a deterministic packet"));
        }
        for proposal in proposals {
            if proposal.trial.trial_index == 0
                && proposal.coordinates.is_none()
                && wire.baseline_infeasible
            {
                let proof = wire
                    .baseline_setup_cap
                    .as_ref()
                    .ok_or(bad("missing native baseline cap proof"))?;
                verify_cap_proof(proof, &proposal.trial, &mut groups, limits)?;
                core = core
                    .checked_add(proof.work.core_steps)
                    .ok_or(bad("core counter overflow"))?;
                assessments = assessments
                    .checked_add(proof.work.assessments)
                    .ok_or(bad("assessment counter overflow"))?;
                infeasible += 1;
                last_infeasible = Some(ResistanceStudyInfeasibleEvent {
                    trial_index: 0,
                    observed_raw_at_least: proof.observed_raw_at_least,
                    allowed_raw: proof.allowed_raw,
                });
                scheduler.observe_outside_infeasible_baseline();
                continue;
            }
            let record = wire
                .ledger
                .get(at)
                .ok_or(bad("native committed record missing"))?;
            at += 1;
            if record.trial != proposal.trial.trial_index
                || record.packet != packets
                || record.key != proposal.key
                || record.phase != proposal.trial.phase
                || record.coordinates != proposal.coordinates
                || record.score().is_some_and(|v| !v.is_finite())
            {
                return Err(bad("native scheduler cursor/record mismatch"));
            }
            if let Some(proof) = &record.infeasible {
                if wire.failure_policy.is_strict()
                    || record.coordinates.is_none()
                    || record.score_bits.is_some()
                    || record.raw.is_some()
                    || record.clustered.is_some()
                    || record.eligible.is_some()
                    || record.research_hash.is_some()
                    || record.evaluation_hash.is_some()
                    || record.core_steps != proof.work.core_steps
                    || record.assessments != proof.work.assessments
                {
                    return Err(bad(
                        "native infeasible record contains fabricated science/work",
                    ));
                }
                verify_cap_proof(proof, &proposal.trial, &mut groups, limits)?;
                if record.trial == 0
                    && (!wire.baseline_infeasible
                        || wire.baseline_setup_cap.as_ref() != Some(proof))
                {
                    return Err(bad("native baseline infeasible marker/proof differs"));
                }
                infeasible += 1;
                last_infeasible = Some(ResistanceStudyInfeasibleEvent {
                    trial_index: record.trial,
                    observed_raw_at_least: proof.observed_raw_at_least,
                    allowed_raw: proof.allowed_raw,
                });
            } else {
                let (Some(raw), Some(clustered), Some(eligible), Some(research), Some(evaluation)) = (
                    record.raw,
                    record.clustered,
                    record.eligible,
                    record.research_hash.as_ref(),
                    record.evaluation_hash.as_ref(),
                ) else {
                    return Err(bad("native evaluated record lost scientific fields"));
                };
                if raw > limits.research.detector.max_setups
                    || eligible > clustered
                    || clustered > raw
                    || !hex(research)
                    || !hex(evaluation)
                    || (record.score().is_some()
                        && !spec
                            .profile
                            .required_setup_count
                            .is_some_and(|n| eligible >= n))
                {
                    return Err(bad("native evaluated record counts/hash differ"));
                }
                if record.trial == 0 {
                    if wire.baseline_infeasible {
                        return Err(bad("native evaluated baseline marked infeasible"));
                    }
                    baseline = Some(ResistanceStudyTrialSummary {
                        trial_index: 0,
                        eligible_setup_count: eligible,
                        objective_score: record.score(),
                    });
                }
                if let Some(value) = record.score() {
                    if best
                        .as_ref()
                        .is_none_or(|(old, _)| value > old.score().expect("scorable record"))
                    {
                        best = Some((record, proposal.trial.clone()));
                    }
                }
            }
            core = core
                .checked_add(record.core_steps)
                .ok_or(bad("core counter overflow"))?;
            assessments = assessments
                .checked_add(record.assessments)
                .ok_or(bad("assessment counter overflow"))?;
            scheduler.observe(&proposal, record.clone());
        }
        packets += 1;
    }
    if at != wire.ledger.len() {
        return Err(bad("native ledger has uncommitted extra records"));
    }
    if core > limits.max_committed_core_steps {
        return Err(ResistanceStudyError::ResourceLimit {
            resource: "native_committed_core_steps",
            requested: core as u128,
            limit: limits.max_committed_core_steps as u128,
        });
    }
    if wire.baseline != baseline
        || wire.baseline.is_some() == wire.baseline_infeasible
        || infeasible != wire.progress.infeasible_trials
        || last_infeasible != wire.progress.last_infeasible
        || packets != wire.progress.committed_packets
        || core != wire.progress.committed_core_steps
        || assessments != wire.progress.committed_assessments
        || scheduler.attempts != wire.progress.attempted_proposals
        || scheduler.invalid != wire.progress.invalid_proposals
        || wire.progress.scorable_trials
            != wire
                .ledger
                .iter()
                .filter(|r| r.score_bits.is_some())
                .count()
        || wire.progress.best_score.map(f64::to_bits)
            != best.as_ref().and_then(|(r, _)| r.score_bits)
    {
        return Err(bad("native progress differs from committed ledger"));
    }
    match (best, &wire.winner) {
        (None, None) => {}
        (Some((record, trial)), Some(saved)) => {
            if saved.trial != trial
                || saved.objective_score.to_bits() != record.score_bits.expect("scorable record")
                || Some(saved.eligible_setup_count) != record.eligible
            {
                return Err(bad("native winner does not match committed selection"));
            }
            let evaluation = ResistanceStudyTrialEvaluation {
                original: saved.original.clone(),
                candidate_id: trial.candidate_id.clone(),
                research_hash: saved.research_hash.clone(),
                matrix: saved.matrix.clone(),
                diagnostics: saved.diagnostics.clone(),
                raw_setup_count: record.raw.expect("validated evaluated record"),
                cluster_selected_count: record.clustered.expect("validated evaluated record"),
                eligible_setup_count: record.eligible.expect("validated evaluated record"),
                core_steps: record.core_steps,
                assessments: record.assessments,
            };
            validate_evaluation(spec, &trial, &evaluation, limits)?;
            if Some(evaluation_hash(&evaluation)?) != record.evaluation_hash
                || score(spec, &evaluation).map(f64::to_bits) != record.score_bits
                || winner(spec, trial, evaluation, saved.objective_score)? != *saved
            {
                return Err(bad("native winner science differs from saved evaluation"));
            }
        }
        _ => return Err(bad("native winner presence mismatch")),
    }
    Ok(groups)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(-1)
}

enum TrialDisposition {
    Evaluated(ResistanceStudyTrialEvaluation),
    Infeasible(ResistanceSetupCapInfeasibility),
}
impl TrialDisposition {
    fn work(&self) -> (u64, u64) {
        match self {
            Self::Evaluated(e) => (e.core_steps, e.assessments),
            Self::Infeasible(e) => (e.work.core_steps, e.work.assessments),
        }
    }
}
fn is_setup_cap(error: &ResistanceStudyError) -> bool {
    matches!(
        error,
        ResistanceStudyError::Evaluation(ResistanceEvaluationError::ResourceLimit {
            resource: "setups",
            ..
        })
    )
}
fn classify_setup_cap(
    error: &ResistanceStudyError,
    group_hash: String,
    control: &ResistanceStudyEvaluationControl<'_>,
    limits: &ResistanceStudyLimits,
) -> StudyResult<ResistanceSetupCapInfeasibility> {
    let ResistanceStudyError::Evaluation(ResistanceEvaluationError::ResourceLimit {
        resource: "setups",
        requested,
        limit,
    }) = error
    else {
        return Err(ResistanceStudyError::EvaluatorContract(
            "only native raw setup cap is infeasible",
        ));
    };
    let allowed_raw = limits.research.detector.max_setups;
    let observed_raw_at_least = allowed_raw
        .checked_add(1)
        .ok_or_else(|| invalid("native setup cap count overflow"))?;
    let work = control
        .detector_work
        .get()
        .ok_or(ResistanceStudyError::EvaluatorContract(
            "setup cap lacks actual detector work",
        ))?;
    if *limit != allowed_raw as u128
        || *requested != observed_raw_at_least as u128
        || work.setups != allowed_raw
        || work.core_steps > limits.research.detector.max_core_steps
    {
        return Err(ResistanceStudyError::EvaluatorContract(
            "invalid native setup cap evidence",
        ));
    }
    Ok(ResistanceSetupCapInfeasibility {
        group_hash,
        observed_raw_at_least,
        allowed_raw,
        reused: false,
        work,
    })
}

pub fn run_resistance_study(
    spec: &ResistanceNativeStudySpec,
    input: &ResistanceStudyInput,
    limits: &ResistanceStudyLimits,
    cancel: &CancelToken,
    progress: impl FnMut(ResistanceNativeStudyProgress),
) -> StudyResult<ResistanceNativeStudyExit> {
    let mut evaluator = ResistanceColdStudyEvaluator {
        input,
        limits: &limits.research,
    };
    run_resistance_study_with_evaluator(
        spec,
        input,
        limits,
        cancel,
        None,
        None,
        now_ms,
        &mut evaluator,
        progress,
    )
}

pub fn run_resistance_study_with_policy(
    spec: &ResistanceNativeStudySpec,
    input: &ResistanceStudyInput,
    limits: &ResistanceStudyLimits,
    cancel: &CancelToken,
    failure_policy: ResistanceStudyFailurePolicy,
    progress: impl FnMut(ResistanceNativeStudyProgress),
) -> StudyResult<ResistanceNativeStudyExit> {
    let mut evaluator = ResistanceColdStudyEvaluator {
        input,
        limits: &limits.research,
    };
    run_resistance_study_with_evaluator_and_policy(
        spec,
        input,
        limits,
        cancel,
        failure_policy,
        None,
        None,
        now_ms,
        &mut evaluator,
        progress,
    )
}

/// A pause is only admitted AFTER a whole deterministic packet. The caller owns
/// checkpoint persistence and the original frozen input; no scheduler/timer is
/// created here. clock is an internal runtime dependency, never HTTP input.
#[allow(clippy::too_many_arguments)]
pub fn run_resistance_study_with_evaluator(
    spec: &ResistanceNativeStudySpec,
    input: &ResistanceStudyInput,
    limits: &ResistanceStudyLimits,
    cancel: &CancelToken,
    resume: Option<ResistanceStudyCheckpoint>,
    stop_after_packets: Option<usize>,
    clock: impl Fn() -> i64,
    evaluator: &mut impl ResistanceStudyEvaluator,
    progress: impl FnMut(ResistanceNativeStudyProgress),
) -> StudyResult<ResistanceNativeStudyExit> {
    run_resistance_study_with_evaluator_and_policy(
        spec,
        input,
        limits,
        cancel,
        ResistanceStudyFailurePolicy::FailFast,
        resume,
        stop_after_packets,
        clock,
        evaluator,
        progress,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_resistance_study_with_evaluator_and_policy(
    spec: &ResistanceNativeStudySpec,
    input: &ResistanceStudyInput,
    limits: &ResistanceStudyLimits,
    cancel: &CancelToken,
    failure_policy: ResistanceStudyFailurePolicy,
    resume: Option<ResistanceStudyCheckpoint>,
    stop_after_packets: Option<usize>,
    clock: impl Fn() -> i64,
    evaluator: &mut impl ResistanceStudyEvaluator,
    mut progress: impl FnMut(ResistanceNativeStudyProgress),
) -> StudyResult<ResistanceNativeStudyExit> {
    let start = Instant::now();
    let wall = clock();
    validate(spec, limits)?;
    validate_failure_policy(spec, failure_policy)?;
    validate_policy_budget(spec, limits, failure_policy)?;
    if stop_after_packets == Some(0) {
        return Err(invalid("pause packet budget must be positive"));
    }
    if wall < 0 {
        return Err(invalid("runtime clock before Unix epoch"));
    }
    let mut scheduler = validated_scheduler(spec, limits)?;
    let (_, input_hash) = frozen_scope(spec, input, limits, cancel, 1, evaluator.verified_input())?;
    let candidate_setup_cap = setup_cap_for_policy(failure_policy, limits);
    let scope = policy_scope_hash(spec, &input_hash, failure_policy, candidate_setup_cap)?;
    let mut cap_groups = BTreeMap::new();
    let mut wire = if let Some(resume) = resume {
        let wire = resume.wire;
        if wire.study_hash != scope
            || wire.input_hash != input_hash
            || wire.failure_policy != failure_policy
            || wire.candidate_setup_cap != candidate_setup_cap
        {
            return Err(ResistanceStudyError::InvalidCheckpoint(
                "native frozen spec/input/profile/deadline differs",
            ));
        }
        cap_groups = verify_resume(spec, &scope, &wire, &mut scheduler, limits)?;
        wire
    } else {
        Wire {
            version: RESISTANCE_STUDY_VERSION,
            study_hash: scope.clone(),
            input_hash: input_hash.clone(),
            ledger: Vec::new(),
            baseline: None,
            winner: None,
            progress: ResistanceNativeStudyProgress::default(),
            failure_policy,
            candidate_setup_cap,
            baseline_infeasible: false,
            baseline_setup_cap: None,
        }
    };
    let wall_elapsed = wall.saturating_sub(spec.started_at_unix_ms).max(0) as u64;
    let prior_elapsed = wire.progress.elapsed_ms.max(wall_elapsed);
    let total_budget = (spec.deadline_unix_ms - spec.started_at_unix_ms) as u64;
    let remaining = (spec.deadline_unix_ms.saturating_sub(wall).max(0) as u64)
        .min(total_budget.saturating_sub(prior_elapsed));
    let control = ResistanceStudyEvaluationControl {
        cancel,
        local: CancelToken::new(),
        clock: &clock,
        wall_deadline: spec.deadline_unix_ms,
        monotonic_deadline: start + Duration::from_millis(remaining),
        detector_work: std::cell::Cell::new(None),
        frozen_scope: compact::Scope {
            input,
            hash: &scope,
            options: &spec.options,
        },
    };
    let elapsed = || {
        prior_elapsed
            .saturating_add(start.elapsed().as_millis().min(u64::MAX as u128) as u64)
            .max(clock().saturating_sub(spec.started_at_unix_ms).max(0) as u64)
    };
    let mut new_packets = 0;
    let reason = loop {
        if control.stopped() {
            break if cancel.is_cancelled() {
                TerminationReason::Cancelled
            } else {
                TerminationReason::TimeBudget
            };
        }
        if scheduler.committed() >= spec.max_trials {
            break TerminationReason::TrialBudget;
        }
        let packet = scheduler.packet(spec, &scope, || control.stopped())?;
        if control.stopped() {
            break if cancel.is_cancelled() {
                TerminationReason::Cancelled
            } else {
                TerminationReason::TimeBudget
            };
        }
        if packet.is_empty() {
            break TerminationReason::SpaceExhausted;
        }
        let mut evaluated = Vec::with_capacity(packet.len());
        let mut interrupted = false;
        for proposal in &packet {
            if control.stopped() {
                interrupted = true;
                break;
            }
            let group = if failure_policy.is_strict() {
                None
            } else {
                Some(scheduling::raw_group_key(&proposal.trial.params)?)
            };
            if let Some(proof) = group.as_ref().and_then(|key| cap_groups.get(key)) {
                let mut proof: ResistanceSetupCapInfeasibility = proof.clone();
                proof.reused = true;
                proof.work = ResistanceBatchProgress::default();
                evaluated.push(TrialDisposition::Infeasible(proof));
                continue;
            }
            control.detector_work.set(None);
            match evaluator.evaluate(spec, &proposal.trial, &control) {
                Ok(result) => {
                    validate_evaluation(spec, &proposal.trial, &result, limits)?;
                    if control.stopped() {
                        interrupted = true;
                        break;
                    }
                    evaluated.push(TrialDisposition::Evaluated(result));
                }
                Err(ResistanceStudyError::Evaluation(ResistanceEvaluationError::Cancelled {
                    ..
                })) if control.stopped() => {
                    interrupted = true;
                    break;
                }
                Err(error) if !failure_policy.is_strict() && is_setup_cap(&error) => {
                    if control.stopped() {
                        interrupted = true;
                        break;
                    }
                    let proof = classify_setup_cap(
                        &error,
                        group.expect("continuous group"),
                        &control,
                        limits,
                    )?;
                    cap_groups.insert(proof.group_hash.clone(), proof.clone());
                    evaluated.push(TrialDisposition::Infeasible(proof));
                }
                Err(error) => return Err(error),
            }
        }
        if interrupted {
            break if cancel.is_cancelled() {
                TerminationReason::Cancelled
            } else {
                TerminationReason::TimeBudget
            };
        }
        let packet_core = evaluated
            .iter()
            .try_fold(0_u64, |sum, e| sum.checked_add(e.work().0))
            .ok_or_else(|| invalid("native core counter overflow"))?;
        let packet_assessments = evaluated
            .iter()
            .try_fold(0_u64, |sum, e| sum.checked_add(e.work().1))
            .ok_or_else(|| invalid("native assessment counter overflow"))?;
        let core = wire
            .progress
            .committed_core_steps
            .checked_add(packet_core)
            .ok_or_else(|| invalid("native core counter overflow"))?;
        if core > limits.max_committed_core_steps {
            return Err(ResistanceStudyError::ResourceLimit {
                resource: "native_committed_core_steps",
                requested: core as u128,
                limit: limits.max_committed_core_steps as u128,
            });
        }
        let assessments = wire
            .progress
            .committed_assessments
            .checked_add(packet_assessments)
            .ok_or_else(|| invalid("native assessment counter overflow"))?;
        for (proposal, disposition) in packet.into_iter().zip(evaluated) {
            let evaluation = match disposition {
                TrialDisposition::Evaluated(evaluation) => evaluation,
                TrialDisposition::Infeasible(proof) => {
                    wire.progress.infeasible_trials += 1;
                    wire.progress.last_infeasible = Some(ResistanceStudyInfeasibleEvent {
                        trial_index: proposal.trial.trial_index,
                        observed_raw_at_least: proof.observed_raw_at_least,
                        allowed_raw: proof.allowed_raw,
                    });
                    if proposal.trial.trial_index == 0 {
                        wire.baseline_infeasible = true;
                        wire.baseline = None;
                        wire.baseline_setup_cap = Some(proof.clone());
                    }
                    if proposal.trial.trial_index == 0 && proposal.coordinates.is_none() {
                        scheduler.observe_outside_infeasible_baseline();
                        continue;
                    }
                    let record = Record {
                        trial: proposal.trial.trial_index,
                        packet: wire.progress.committed_packets,
                        key: proposal.key.clone(),
                        phase: proposal.trial.phase,
                        coordinates: proposal.coordinates.clone(),
                        score_bits: None,
                        raw: None,
                        clustered: None,
                        eligible: None,
                        core_steps: proof.work.core_steps,
                        assessments: proof.work.assessments,
                        research_hash: None,
                        evaluation_hash: None,
                        infeasible: Some(proof),
                    };
                    scheduler.observe(&proposal, record.clone());
                    wire.ledger.push(record);
                    continue;
                }
            };
            let metric = score(spec, &evaluation);
            let record = Record {
                trial: proposal.trial.trial_index,
                packet: wire.progress.committed_packets,
                key: proposal.key.clone(),
                phase: proposal.trial.phase,
                coordinates: proposal.coordinates.clone(),
                score_bits: metric.map(f64::to_bits),
                raw: Some(evaluation.raw_setup_count),
                clustered: Some(evaluation.cluster_selected_count),
                eligible: Some(evaluation.eligible_setup_count),
                core_steps: evaluation.core_steps,
                assessments: evaluation.assessments,
                research_hash: Some(evaluation.research_hash.clone()),
                evaluation_hash: Some(evaluation_hash(&evaluation)?),
                infeasible: None,
            };
            if record.trial == 0 {
                wire.baseline = Some(ResistanceStudyTrialSummary {
                    trial_index: 0,
                    eligible_setup_count: evaluation.eligible_setup_count,
                    objective_score: metric,
                });
            }
            if let Some(metric) = metric {
                wire.progress.scorable_trials += 1;
                if wire
                    .winner
                    .as_ref()
                    .is_none_or(|old| metric > old.objective_score)
                {
                    wire.winner = Some(winner(spec, proposal.trial.clone(), evaluation, metric)?);
                }
            }
            scheduler.observe(&proposal, record.clone());
            wire.ledger.push(record);
        }
        wire.progress.committed_trials = scheduler.committed();
        wire.progress.committed_packets += 1;
        new_packets += 1;
        wire.progress.attempted_proposals = scheduler.attempts;
        wire.progress.invalid_proposals = scheduler.invalid;
        wire.progress.committed_core_steps = core;
        wire.progress.committed_assessments = assessments;
        wire.progress.best_score = wire.winner.as_ref().map(|winner| winner.objective_score);
        wire.progress.elapsed_ms = elapsed();
        progress(wire.progress);
        if control.stopped() {
            break if cancel.is_cancelled() {
                TerminationReason::Cancelled
            } else {
                TerminationReason::TimeBudget
            };
        }
        if scheduler.committed() < spec.max_trials
            && stop_after_packets.is_some_and(|maximum| new_packets >= maximum)
        {
            return Ok(ResistanceNativeStudyExit::Suspended(
                ResistanceStudyCheckpoint { wire },
            ));
        }
    };
    wire.progress.elapsed_ms = elapsed();
    wire.progress.attempted_proposals = scheduler.attempts;
    wire.progress.invalid_proposals = scheduler.invalid;
    progress(wire.progress);
    Ok(ResistanceNativeStudyExit::Finished(
        ResistanceNativeStudyOutcome {
            study_hash: scope,
            input_hash,
            profile: spec.profile.clone(),
            baseline: wire.baseline,
            best: wire.winner,
            progress: wire.progress,
            reason,
            failure_policy: wire.failure_policy,
            candidate_setup_cap: wire.candidate_setup_cap,
            baseline_infeasible: wire.baseline_infeasible,
        },
    ))
}

#[cfg(test)]
#[path = "resistance_study_tests.rs"]
mod tests;
