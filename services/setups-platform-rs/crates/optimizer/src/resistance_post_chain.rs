//! Inactive frozen winner replay -> analytics seam. The owner persists a
//! completed raw replay before analysis; neither stage starts independent live
//! warmup, reads market data, or inherits the search's elapsed wall deadline.
use super::*;
use serde::{Deserialize, Serialize};
use std::io::Write;

pub const RESISTANCE_POST_CHAIN_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy)]
pub struct ResistancePostChainLimits {
    pub study: ResistanceStudyLimits,
    pub max_replay_bytes: usize,
    pub max_analysis_bytes: usize,
    pub max_working_bytes: usize,
}
impl Default for ResistancePostChainLimits {
    fn default() -> Self {
        Self {
            study: Default::default(),
            max_replay_bytes: 64 * 1024 * 1024,
            max_analysis_bytes: 8 * 1024 * 1024,
            max_working_bytes: 512 * 1024 * 1024,
        }
    }
}

/// Historical provenance, not a live-generation checkpoint/bootstrap promise.
/// The service's owner/study/run/batch IDs remain the persistence owner's fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistancePostChainOrigin {
    pub version: u32,
    pub study_hash: String,
    pub input_hash: String,
    pub candidate_id: String,
    pub research_hash: String,
    pub algorithm_id: String,
    pub algorithm_version: String,
    pub dependency_hash: String,
    pub options: ResistanceBatchOptions,
    pub params: ResistanceShortParams,
    pub research: ResistanceResearchSpec,
    pub objective: ResistanceResearchObjective,
    pub profile: ResistanceAdmittedFrequencyProfile,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReplayWire {
    origin: ResistancePostChainOrigin,
    detector: ResistanceBatchResult,
}

/// Construction is only by genuine native replay or a bounded codec with an
/// externally trusted digest. Display JSON cannot mint this in-memory handle.
#[derive(Debug)]
pub struct ResistanceWinnerReplay {
    wire: ReplayWire,
}
impl ResistanceWinnerReplay {
    pub fn origin(&self) -> &ResistancePostChainOrigin {
        &self.wire.origin
    }
    pub fn instruments(&self) -> &[ResistanceInstrumentResult] {
        &self.wire.detector.candidates[0].instruments
    }
    pub fn raw_setup_count(&self) -> usize {
        self.instruments().iter().map(|r| r.setups.len()).sum()
    }
    pub fn progress(&self) -> ResistanceBatchProgress {
        self.wire.detector.progress
    }
    pub fn encode(
        &self,
        limits: &ResistancePostChainLimits,
        cancel: &CancelToken,
    ) -> StudyResult<(Vec<u8>, String)> {
        encode(
            &self.wire,
            limits.max_replay_bytes,
            limits,
            cancel,
            "post_chain_replay_bytes",
        )
    }
    /// expected_sha256 belongs to the trusted persistence manifest, not an
    /// editable header in these bytes. The exact frozen input is checked again
    /// by analysis; no missing data are fetched or patched on decode.
    pub fn decode(
        bytes: &[u8],
        expected_sha256: &str,
        limits: &ResistancePostChainLimits,
        cancel: &CancelToken,
    ) -> StudyResult<Self> {
        cancelled(cancel, 0)?;
        bounded(
            "post_chain_replay_bytes",
            bytes.len(),
            limits.max_replay_bytes,
        )?;
        bounded(
            "post_chain_codec_working_bytes",
            bytes
                .len()
                .saturating_mul(5)
                .saturating_add(limits.study.research.detector.max_output_bytes),
            limits.max_working_bytes,
        )?;
        if format!("{:x}", Sha256::digest(bytes)) != expected_sha256 {
            return Err(invalid("resistance replay digest mismatch"));
        }
        let value: Value =
            serde_json::from_slice(bytes).map_err(|_| invalid("invalid resistance replay JSON"))?;
        let wire: ReplayWire = serde_json::from_value(value)
            .map_err(|_| invalid("invalid resistance replay schema"))?;
        cancelled(cancel, 0)?;
        if wire.origin.version != RESISTANCE_POST_CHAIN_VERSION
            || wire.detector.candidates.len() != 1
            || wire.detector.candidates[0].instruments.len() > 1000
        {
            return Err(invalid("unsupported resistance replay scope/version"));
        }
        Ok(Self { wire })
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceWinnerAnalysis {
    pub origin: ResistancePostChainOrigin,
    /// All original TP x SL cells, diagnostics and the exact robust provenance.
    pub winner: ResistanceStudyWinner,
    pub gate_passed: bool,
    pub raw_setup_count: usize,
    /// Causal first-in-cluster issuance BEFORE future price/entry eligibility.
    pub effective_setup_count: usize,
    pub eligible_setup_count: usize,
    pub cluster_excluded_count: usize,
    pub materialization_progress: ResistanceBatchProgress,
    /// Analysis itself never executes the detector/core.
    pub analysis_core_steps: u64,
    pub matrix_updates: u64,
    pub outcome_evaluations: u64,
}
impl ResistanceWinnerAnalysis {
    pub fn encode(
        &self,
        limits: &ResistancePostChainLimits,
        cancel: &CancelToken,
    ) -> StudyResult<(Vec<u8>, String)> {
        encode(
            self,
            limits.max_analysis_bytes,
            limits,
            cancel,
            "post_chain_analysis_bytes",
        )
    }
}

/// Operation-owned original sidecar, deliberately NOT a field of the scientific
/// winner/analysis. Only genuine materialized post-chain capture constructs it;
/// storage must bind owner/study/generation and revalidate this typed provenance.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResistanceContinuousOriginal {
    pub version: u16,
    pub kernel: String,
    pub origin: ResistancePostChainOrigin,
    pub snapshot_hash: String,
    pub captured_at: String,
    pub selection: RobustCell,
    pub selected_cell: MatrixCell,
    pub minutes: Vec<ResistanceOriginalMinute>,
    pub model_daily: Vec<setups_domain::expectancy::UtcDailyInput>,
    /// Extra analytics work, never added to saved scientific counters.
    pub capture_matrix_updates: u64,
    pub capture_outcome_evaluations: u64,
}
pub const RESISTANCE_CONTINUOUS_ORIGINAL_VERSION: u16 = 1;
pub const RESISTANCE_CONTINUOUS_ORIGINAL_KERNEL: &str = "original-resistance-continuous-close-1";
pub const RESISTANCE_CONTINUOUS_ORIGINAL_MAX_BYTES: usize = 32 * 1024 * 1024;
impl ResistanceContinuousOriginal {
    pub fn encode(&self, max_bytes: usize, limits: &ResistancePostChainLimits, cancel: &CancelToken)
        -> StudyResult<(Vec<u8>, String)> {
        bounded("post_chain_original_bytes", max_bytes, RESISTANCE_CONTINUOUS_ORIGINAL_MAX_BYTES)?;
        encode(self, max_bytes, limits, cancel, "post_chain_original_bytes")
    }
}

fn origin(
    spec: &ResistanceNativeStudySpec,
    outcome: &ResistanceNativeStudyOutcome,
    selected: &ResistanceStudyWinner,
) -> ResistancePostChainOrigin {
    let mut research = spec.research.clone();
    research.analytics = selected.trial.analytics.clone();
    research.required_setup_count = 0;
    ResistancePostChainOrigin {
        version: RESISTANCE_POST_CHAIN_VERSION,
        study_hash: outcome.study_hash.clone(),
        input_hash: outcome.input_hash.clone(),
        candidate_id: selected.trial.candidate_id.clone(),
        research_hash: selected.research_hash.clone(),
        algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
        algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
        dependency_hash: digest(&RESISTANCE_DEPENDENCIES).expect("fixed dependency versions"),
        options: spec.options.clone(),
        params: selected.trial.params.clone(),
        research,
        objective: spec.objective,
        profile: spec.profile.clone(),
    }
}

fn validate_selection<'a>(
    spec: &ResistanceNativeStudySpec,
    outcome: &'a ResistanceNativeStudyOutcome,
    input: &ResistanceStudyInput,
    limits: &ResistancePostChainLimits,
    cancel: &CancelToken,
) -> StudyResult<&'a ResistanceStudyWinner> {
    cancelled(cancel, 0)?;
    validate(spec, &limits.study)?;
    validate_failure_policy(spec, outcome.failure_policy)?;
    Scheduler::new(spec, &limits.study)?;
    let mut sink = crate::checkpoint::BoundedBytes {
        bytes: Vec::new(),
        limit: 512 * 1024,
    };
    serde_json::to_writer(&mut sink, spec).map_err(|_| ResistanceStudyError::ResourceLimit {
        resource: "native_spec_bytes",
        requested: 512 * 1024 + 1,
        limit: 512 * 1024,
    })?;
    drop(sink);
    let frozen = input_hash(input, &limits.study, cancel)?;
    if outcome.input_hash != frozen
        || outcome.study_hash
            != policy_scope_hash(
                spec,
                &frozen,
                outcome.failure_policy,
                outcome.candidate_setup_cap,
            )?
        || outcome.candidate_setup_cap
            != setup_cap_for_policy(outcome.failure_policy, &limits.study)
        || outcome.profile != spec.profile
        || outcome.reason == TerminationReason::Cancelled
        || !matches!(
            spec.options.bootstrap,
            ResistanceBootstrap::CausalWarmup { .. }
        )
        || spec.objective.observation_cutoff.is_none()
        || input
            .instruments
            .iter()
            .any(|r| Some(r.source.observation_cutoff) != spec.objective.observation_cutoff)
    {
        return Err(invalid(
            "continuous post-chain differs from original frozen scope/cutoff/bootstrap",
        ));
    }
    let selected = outcome
        .best
        .as_ref()
        .ok_or_else(|| invalid("post-chain requires a selected completed winner"))?;
    if selected.trial.trial_index >= outcome.progress.committed_trials {
        return Err(invalid("winner is outside committed frontier"));
    }
    bounded(
        "post_chain_working_bytes",
        limits
            .study
            .research
            .detector
            .max_working_bytes
            .saturating_add(limits.study.research.detector.max_output_bytes)
            .saturating_mul(2),
        limits.max_working_bytes,
    )?;
    Ok(selected)
}

/// Phase 1. Returns only a complete raw native replay. Persist it as completed
/// before calling analysis; later analytics failure must not delete that run.
#[allow(clippy::too_many_arguments)]
pub fn materialize_resistance_winner(
    spec: &ResistanceNativeStudySpec,
    outcome: &ResistanceNativeStudyOutcome,
    input: &ResistanceStudyInput,
    limits: &ResistancePostChainLimits,
    cancel: &CancelToken,
    archives: Option<&mut ResistanceOperationArchives>,
    progress: impl FnMut(ResistanceBatchProgress),
) -> StudyResult<ResistanceWinnerReplay> {
    let selected = validate_selection(spec, outcome, input, limits, cancel)?;
    let candidate = [ResistanceBatchCandidate {
        id: selected.trial.candidate_id.clone(),
        params: selected.trial.params.clone(),
    }];
    let detector = match archives {
        Some(store) => evaluate_resistance_batch_with_archives(
            input,
            &spec.plan,
            &candidate,
            &spec.options,
            &limits.study.research.detector,
            cancel,
            store,
            progress,
        )?,
        None => evaluate_resistance_batch(
            input,
            &spec.plan,
            &candidate,
            &spec.options,
            &limits.study.research.detector,
            cancel,
            progress,
        )?,
    };
    cancelled(cancel, detector.progress.core_steps)?;
    Ok(ResistanceWinnerReplay {
        wire: ReplayWire {
            origin: origin(spec, outcome, selected),
            detector,
        },
    })
}

/// Phase 2 consumes the authenticated raw replay, never replays indicators or
/// fills frozen holes. A parity violation is a technical error, not nonpass.
#[allow(clippy::too_many_arguments)]
pub fn analyze_resistance_winner(
    spec: &ResistanceNativeStudySpec,
    outcome: &ResistanceNativeStudyOutcome,
    input: &ResistanceStudyInput,
    replay: ResistanceWinnerReplay,
    limits: &ResistancePostChainLimits,
    cancel: &CancelToken,
    progress: impl FnMut(ResistanceResearchProgress),
) -> StudyResult<ResistanceWinnerAnalysis> {
    analyze_resistance_winner_inner(spec, outcome, input, replay, limits, cancel, progress, None)
        .map(|(analysis, _)| analysis)
}

/// Opt-in producer boundary: SAME scientific analysis plus one bounded original
/// display pair. No detector/market replay, profile mutation, storage or GET hook.
/// The caller must fence/persist the sidecar before releasing frozen inputs.
#[allow(clippy::too_many_arguments)]
pub fn analyze_resistance_winner_with_original(
    spec: &ResistanceNativeStudySpec,
    outcome: &ResistanceNativeStudyOutcome,
    input: &ResistanceStudyInput,
    replay: ResistanceWinnerReplay,
    limits: &ResistancePostChainLimits,
    cancel: &CancelToken,
    progress: impl FnMut(ResistanceResearchProgress),
    max_original_bytes: usize,
) -> StudyResult<(ResistanceWinnerAnalysis, ResistanceContinuousOriginal)> {
    bounded("post_chain_original_bytes", max_original_bytes, RESISTANCE_CONTINUOUS_ORIGINAL_MAX_BYTES)?;
    bounded("post_chain_original_working_bytes", limits.study.research.detector.max_working_bytes
        .saturating_add(limits.study.research.detector.max_output_bytes).saturating_mul(2)
        .saturating_add(max_original_bytes), limits.max_working_bytes)?;
    let (analysis, original) = analyze_resistance_winner_inner(spec, outcome, input, replay,
        limits, cancel, progress, Some(max_original_bytes))?;
    Ok((analysis, original.ok_or(ResistanceStudyError::EvaluatorContract("native original capture missing"))?))
}

#[allow(clippy::too_many_arguments)]
fn analyze_resistance_winner_inner(
    spec: &ResistanceNativeStudySpec,
    outcome: &ResistanceNativeStudyOutcome,
    input: &ResistanceStudyInput,
    replay: ResistanceWinnerReplay,
    limits: &ResistancePostChainLimits,
    cancel: &CancelToken,
    progress: impl FnMut(ResistanceResearchProgress),
    original_budget: Option<usize>,
) -> StudyResult<(ResistanceWinnerAnalysis, Option<ResistanceContinuousOriginal>)> {
    let selected = validate_selection(spec, outcome, input, limits, cancel)?;
    if replay.wire.origin != origin(spec, outcome, selected) {
        return Err(invalid(
            "materialized replay origin differs from selected winner",
        ));
    }
    let ReplayWire { origin, detector } = replay.wire;
    bounded(
        "post_chain_replay_output_bytes",
        detector.reserved_output_bytes,
        limits.study.research.detector.max_output_bytes,
    )?;
    let plan_hash = digest(&(
        RESISTANCE_SHORT_ALGORITHM_ID,
        RESISTANCE_SHORT_ALGORITHM_VERSION,
        RESISTANCE_DEPENDENCIES,
        &spec.plan,
        &spec.options,
    ))?;
    if detector.plan_hash != plan_hash
        || detector.candidates.len() != 1
        || detector.candidates[0].id != origin.candidate_id
        || detector.candidates[0].params != origin.params
        || detector.candidates[0].instruments.len() != input.instruments.len()
    {
        return Err(invalid("materialized raw replay scope differs"));
    }
    let mut count = 0usize;
    for (report, data) in detector.candidates[0]
        .instruments
        .iter()
        .zip(&input.instruments)
    {
        cancelled(cancel, 0)?;
        if report.source != data.source
            || report
                .previous_raw_close_unix
                .is_some_and(|t| t >= spec.options.from_unix)
        {
            return Err(invalid("materialized raw source/bootstrap differs"));
        }
        let mut previous = report.previous_raw_close_unix;
        for setup in &report.setups {
            cancelled(cancel, 0)?;
            count = count.saturating_add(1);
            bounded(
                "post_chain_setups",
                count,
                limits.study.research.detector.max_setups,
            )?;
            if setup.identity != report.identity
                || setup.params != origin.params
                || setup.algorithm_id != origin.algorithm_id
                || setup.algorithm_version != origin.algorithm_version
                || setup.open_time_unix.checked_add(60) != Some(setup.close_time_unix)
                || setup.close_time_unix < spec.options.from_unix
                || setup.close_time_unix >= spec.options.to_unix
                || setup.close_time_unix
                    > origin
                        .objective
                        .observation_cutoff
                        .expect("validated cutoff")
                || previous.is_some_and(|t| t >= setup.close_time_unix)
            {
                return Err(invalid("invalid materialized native raw setup"));
            }
            previous = Some(setup.close_time_unix);
        }
    }
    let materialization_progress = detector.progress;
    let candidates = [ResistanceBatchCandidate {
        id: origin.candidate_id.clone(),
        params: origin.params.clone(),
    }];
    let research = research::analyze_materialized_resistance(
        input,
        &spec.plan,
        &candidates,
        &spec.options,
        &origin.research,
        &origin.objective,
        &limits.study.research,
        cancel,
        detector,
        progress,
    )?;
    let work = research.progress;
    let (evaluation, original_research) = if original_budget.is_some() {
        // Retain genuine materialized rows only for this opt-in capture. Clone
        // bounded scalar matrix/diagnostics, never the detector/setup graph.
        let score = research.scores.first().ok_or(ResistanceStudyError::EvaluatorContract("missing native score"))?;
        let evaluation = ResistanceStudyTrialEvaluation {
            original: None,
            candidate_id: score.candidate_id.clone(), research_hash: research.research_hash.clone(),
            matrix: score.matrix.clone(), diagnostics: score.diagnostics.clone(),
            raw_setup_count: score.raw_setup_count, cluster_selected_count: score.cluster_selected_count,
            eligible_setup_count: score.eligible_setup_count, core_steps: research.progress.detector.core_steps,
            assessments: research.progress.detector.assessments,
        };
        (evaluation, Some(research))
    } else {
        (native_trial_result(research)?, None)
    };
    validate_evaluation(spec, &selected.trial, &evaluation, &limits.study)?;
    let raw_setup_count = evaluation.raw_setup_count;
    let effective_setup_count = evaluation.cluster_selected_count;
    let eligible_setup_count = evaluation.eligible_setup_count;
    let metric = score(spec, &evaluation).ok_or(ResistanceStudyError::EvaluatorContract(
        "post-chain winner is no longer scorable",
    ))?;
    let actual = winner(spec, selected.trial.clone(), evaluation, metric)?;
    if actual != *selected {
        return Err(ResistanceStudyError::EvaluatorContract(
            "post-chain matrix/recommendation/winner parity mismatch",
        ));
    }
    let original = match (original_budget, original_research) {
        (Some(max_bytes), Some(research)) => {
            // Same robust selector as winner(), WITHOUT the live threshold.
            // A scorable nonpass retains its display cell, not a recommendation.
            let pair = crate::select_robust_cell_for_mode(&actual.matrix,
                &origin.research.tp_levels, &origin.research.sl_levels,
                origin.research.min_closed_per_cell, origin.objective.trend_mode)
                .map_err(|error| invalid(error.to_string()))?
                .ok_or(ResistanceStudyError::EvaluatorContract("scorable native winner has no display cell"))?;
            if actual.recommendation.is_some_and(|saved| saved != pair) {
                return Err(ResistanceStudyError::EvaluatorContract("native original selected pair differs"));
            }
            let selected_cell = actual.matrix.iter().find(|cell|
                cell.tp_pct == pair.tp_pct && cell.sl_pct == pair.sl_pct)
                .ok_or(ResistanceStudyError::EvaluatorContract("native original cell missing"))?.clone();
            // Reserve metadata before allocating any ledger. Final wire encoding
            // below enforces the exact aggregate byte cap as well.
            let metadata_bytes = encode(&origin, 512 * 1024, limits, cancel,
                "post_chain_original_metadata_bytes")?.0.len().saturating_add(4096);
            bounded("post_chain_original_bytes", metadata_bytes, max_bytes)?;
            let (captured, capture_work) = research::capture_resistance_original_with_budget(input,
                &spec.plan, &spec.options, &origin.research, &origin.objective,
                &limits.study.research, cancel, research, pair, max_bytes - metadata_bytes,
                super::SetupReservation::Standard, None)?;
            // Full-cell equality is checked inside the shared CLOSE capture,
            // after the full winning-matrix equality above. No science changes.
            let original = ResistanceContinuousOriginal {
                version: RESISTANCE_CONTINUOUS_ORIGINAL_VERSION,
                kernel: RESISTANCE_CONTINUOUS_ORIGINAL_KERNEL.into(), origin: origin.clone(),
                snapshot_hash: captured.snapshot_hash, captured_at: captured.captured_at,
                selection: pair, selected_cell, minutes: captured.minutes, model_daily: captured.model_daily,
                capture_matrix_updates: capture_work.matrix_updates,
                capture_outcome_evaluations: capture_work.outcome_evaluations,
            };
            // Operation-owned verification buffer is dropped before returning;
            // sidecar carries no candles, raw setups, trials or global cache.
            let _ = original.encode(max_bytes, limits, cancel)?;
            Some(original)
        }
        (None, None) => None,
        _ => return Err(ResistanceStudyError::EvaluatorContract("native original capture state differs")),
    };
    cancelled(cancel, 0)?;
    Ok((ResistanceWinnerAnalysis {
        origin,
        gate_passed: actual.recommendation.is_some(),
        winner: actual,
        raw_setup_count,
        effective_setup_count,
        eligible_setup_count,
        cluster_excluded_count: raw_setup_count - effective_setup_count,
        materialization_progress,
        analysis_core_steps: 0,
        matrix_updates: work.matrix_updates,
        outcome_evaluations: work.outcome_evaluations,
    }, original))
}

fn encode(
    value: &impl Serialize,
    maximum: usize,
    limits: &ResistancePostChainLimits,
    cancel: &CancelToken,
    resource: &'static str,
) -> StudyResult<(Vec<u8>, String)> {
    cancelled(cancel, 0)?;
    bounded(
        "post_chain_codec_working_bytes",
        maximum
            .saturating_mul(2)
            .saturating_add(limits.study.research.detector.max_output_bytes),
        limits.max_working_bytes,
    )?;
    struct Sink<'a> {
        bytes: crate::checkpoint::BoundedBytes,
        cancel: &'a CancelToken,
    }
    impl Write for Sink<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.cancel.is_cancelled() {
                // write_all retries Interrupted; cancellation must terminate it.
                return Err(std::io::Error::other("post-chain cancelled"));
            }
            self.bytes.write(bytes)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Sink {
        bytes: crate::checkpoint::BoundedBytes {
            bytes: Vec::new(),
            limit: maximum,
        },
        cancel,
    };
    if serde_json::to_writer(&mut sink, value).is_err() {
        cancelled(cancel, 0)?;
        return Err(ResistanceStudyError::ResourceLimit {
            resource,
            requested: maximum.saturating_add(1) as u128,
            limit: maximum as u128,
        });
    }
    cancelled(cancel, 0)?;
    let bytes = sink.bytes.bytes;
    let sha = format!("{:x}", Sha256::digest(&bytes));
    Ok((bytes, sha))
}
