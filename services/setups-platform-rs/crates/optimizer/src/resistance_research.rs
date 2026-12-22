//! Bounded SHORT research over native resistance output. No fake
//! StudyRequest/AlgorithmParams, persisted search state or production routing.
use super::*;
use crate::{
    AnalyticsParams, ContinuousCellDiagnostics, ForecastRecipe, MatrixCell, RobustCell,
    TrendBendDays, TrendBlendLambda, TrendMode,
};
use setups_analytics::{
    CausalCluster, EvaluateLimitOptions, LimitStatus, MAX_HORIZON_MINUTES, TradeDirection,
    evaluate_limit,
    passes_price_change, select_by_maturity,
};

#[path = "resistance_forecast.rs"]
mod forecast;
use forecast::NativeForecastMatrix;

#[path = "resistance_manual_original.rs"]
mod original;
pub(super) use original::capture_resistance_original_with_budget;
pub use original::*;

/// Fixed per research, never a searched coordinate. None retains legacy trend
/// in forward modes; explicit recipes are validated by the shared study schema.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ResistanceResearchObjective {
    pub trend_mode: TrendMode,
    pub forecast: Option<ForecastRecipe>,
    pub trend_bend_days: TrendBendDays,
    pub trend_blend_lambda: TrendBlendLambda,
    pub min_mean_expectancy: f64,
    pub min_forecast_expectancy: f64,
    /// Required for forward modes/explicit recipes; must match frozen sources.
    /// None preserves the published mean-only outcome policy and hash.
    pub observation_cutoff: Option<i64>,
}
impl Default for ResistanceResearchObjective {
    fn default() -> Self {
        Self {
            trend_mode: TrendMode::Mean,
            forecast: None,
            trend_bend_days: TrendBendDays::Linear,
            trend_blend_lambda: TrendBlendLambda::default(),
            min_mean_expectancy: 0.15,
            min_forecast_expectancy: 0.0,
            observation_cutoff: None,
        }
    }
}
impl ResistanceResearchObjective {
    fn validate(
        &self,
        input: &ResistanceStudyInput,
        options: &ResistanceBatchOptions,
    ) -> Result<()> {
        if !self.min_mean_expectancy.is_finite()
            || !self.min_forecast_expectancy.is_finite()
            || !(0.0..=100.0).contains(&self.min_forecast_expectancy)
        {
            return Err(request("invalid mean/forecast admission threshold"));
        }
        if let Some(recipe) = self.forecast {
            recipe
                .validate_for_study()
                .map_err(|e| request(e.to_string()))?;
        }
        if (!self.trend_mode.is_mean() || self.forecast.is_some())
            && self.observation_cutoff.is_none()
        {
            return Err(request(
                "forward objective/explicit recipe requires a frozen observation cutoff",
            ));
        }
        if let Some(cutoff) = self.observation_cutoff {
            let last_close = (options.to_unix - 1).div_euclid(60) * 60;
            if cutoff < 0
                || cutoff % 60 != 0
                || input.instruments.iter().any(|data| {
                    data.source.observation_cutoff != cutoff
                        || (data.source.canonical_start_unix < last_close && cutoff < last_close)
                })
            {
                return Err(request(
                    "objective cutoff differs from closed frozen source scope",
                ));
            }
        }
        Ok(())
    }
    fn passes(&self, score: f64) -> bool {
        score.is_finite()
            && if self.trend_mode.is_mean() {
                score >= self.min_mean_expectancy
            } else {
                score > self.min_forecast_expectancy
            }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ResistanceResearchRecommendation {
    pub candidate_index: usize,
    pub selected_cell: RobustCell,
    /// A singleton has no neighboring cells, not demonstrated robustness.
    pub has_neighbors: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResistanceResearchSpec {
    pub analytics: AnalyticsParams,
    pub setup_maturity: f64,
    pub tp_levels: Vec<f64>,
    pub sl_levels: Vec<f64>,
    pub horizon_minutes: i64,
    pub min_closed_per_cell: usize,
    /// Exact fixed-scope requirement, derived by the admitting controller.
    /// Never derive admission from the displayed floating average here.
    pub required_setup_count: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct ResistanceResearchLimits {
    pub detector: ResistanceBatchLimits,
    pub max_matrix_updates: u64,
    /// Manual counts shared scan visits; other paths reserve the full horizon.
    pub max_reserved_candle_visits: u64,
    /// Calendar-cell reservations for trend, accumulator cells for probability.
    /// Not a measured solver instruction counter.
    pub max_forecast_work: u64,
}
impl Default for ResistanceResearchLimits {
    fn default() -> Self {
        Self {
            detector: ResistanceBatchLimits::default(),
            max_matrix_updates: 1_000_000,
            max_reserved_candle_visits: 50_000_000,
            max_forecast_work: 50_000_000,
        }
    }
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ResistanceResearchProgress {
    pub detector: ResistanceBatchProgress,
    pub matrix_updates: u64,
    pub outcome_evaluations: u64,
    pub reserved_candle_visits: u64,
    pub reserved_forecast_work: u64,
    pub forecast_cells: u64,
}
#[derive(Debug)]
pub struct ResistanceResearchScore {
    pub candidate_id: String,
    pub raw_setup_count: usize,
    pub cluster_selected_count: usize,
    pub eligible_setup_count: usize,
    pub required_setup_count: usize,
    pub avg_setups_per_day: f64,
    pub matrix: Vec<MatrixCell>,
    pub mean_score: Option<f64>,
    pub objective_score: Option<f64>,
    pub forecast_score: Option<f64>,
    /// Populated only by an explicitly cutoff-bound observation policy.
    pub diagnostics: Vec<ContinuousCellDiagnostics>,
}
#[derive(Debug)]
pub struct ResistanceResearchResult {
    pub detector: ResistanceBatchResult,
    pub research_hash: String,
    pub objective: ResistanceResearchObjective,
    pub scores: Vec<ResistanceResearchScore>,
    /// Stable first-in-batch objective tie handling. Population/power-qualified
    /// winner; the separate recommendation must also pass its mode's gate.
    pub best_candidate_index: Option<usize>,
    pub recommendation: Option<ResistanceResearchRecommendation>,
    pub progress: ResistanceResearchProgress,
    pub reserved_output_bytes: usize,
    pub peak_working_bytes: usize,
}

fn validate(spec: &ResistanceResearchSpec, options: &ResistanceBatchOptions) -> Result<()> {
    crate::validation::validate_analytics(&spec.analytics).map_err(|e| request(e.to_string()))?;
    if !(1..=MAX_HORIZON_MINUTES).contains(&spec.horizon_minutes)
        || spec.min_closed_per_cell == 0
        || !spec.setup_maturity.is_finite()
        || !(0.0..=1.0).contains(&spec.setup_maturity)
        || (spec.setup_maturity * 10.0 - (spec.setup_maturity * 10.0).round()).abs() > 1e-9
        || (matches!(options.bootstrap, ResistanceBootstrap::CausalWarmup { .. })
            && spec.setup_maturity != 0.0)
    {
        return Err(request(
            "invalid research horizon/maturity/minimum; causal research requires maturity zero",
        ));
    }
    for axis in [&spec.tp_levels, &spec.sl_levels] {
        if axis.is_empty()
            || axis.len() > 64
            || axis
                .iter()
                .enumerate()
                .any(|(i, x)| !x.is_finite() || *x <= 0.0 || *x > 100.0 || axis[..i].contains(x))
        {
            return Err(request(
                "TP/SL axes require 1..64 unique finite values in (0,100]",
            ));
        }
    }
    Ok(())
}
fn empty_matrix(spec: &ResistanceResearchSpec) -> Vec<MatrixCell> {
    spec.tp_levels
        .iter()
        .flat_map(|&tp| {
            spec.sl_levels.iter().map(move |&sl| MatrixCell {
                tp_pct: tp,
                sl_pct: sl,
                risk_expectancy: None,
                avg_move_pct: None,
                closed_count: 0,
                tp_count: 0,
                sl_count: 0,
                unclosed_count: 0,
                no_data_count: 0,
                price_change_filtered_count: 0,
                mean_risk_expectancy: None,
                forecast_risk_expectancy: None,
            })
        })
        .collect()
}

struct ObservedPrefix {
    end_index: usize,
    gap: bool,
    expired: bool,
}

struct ShortTouches {
    start_index: usize,
    tp: Vec<(f64, Option<i64>)>,
    sl: Vec<(f64, Option<i64>)>,
}

impl ShortTouches {
    fn new(entry: f64, spec: &ResistanceResearchSpec) -> Self {
        use setups_analytics::trade_levels;
        Self {
            start_index: 0,
            tp: spec
                .tp_levels
                .iter()
                .map(|&x| (trade_levels(entry, x, 0., TradeDirection::Short).0, None))
                .collect(),
            sl: spec
                .sl_levels
                .iter()
                .map(|&x| (trade_levels(entry, 0., x, TradeDirection::Short).1, None))
                .collect(),
        }
    }

    fn observe(&mut self, bar: &setups_analytics::OhlcCandle) -> bool {
        for (price, time) in &mut self.tp {
            if bar.low <= *price {
                time.get_or_insert(bar.open_time_unix);
            }
        }
        for (price, time) in &mut self.sl {
            if bar.high >= *price {
                time.get_or_insert(bar.open_time_unix);
            }
        }
        // Only after both sides: simultaneous hits must resolve to SL.
        self.tp.iter().all(|x| x.1.is_some()) || self.sl.iter().all(|x| x.1.is_some())
    }

    fn outcome(&self, index: usize) -> (LimitStatus, Option<i64>) {
        match (
            self.tp[index / self.sl.len()].1,
            self.sl[index % self.sl.len()].1,
        ) {
            (None, None) => (LimitStatus::Unclosed, None),
            (Some(t), Some(s)) if s <= t => (LimitStatus::Sl, Some(s)),
            (Some(t), _) => (LimitStatus::Tp, Some(t)),
            (None, Some(s)) => (LimitStatus::Sl, Some(s)),
        }
    }
}

// Entries are resolved and filtered before scanning. Keep completed rows in setup
// order, but only update windows still waiting for a touch or expiry.
#[allow(clippy::too_many_arguments)]
fn sweep_short(
    candles: &[setups_analytics::OhlcCandle],
    entries: &[usize],
    spec: &ResistanceResearchSpec,
    cutoff: i64,
    cancel: &CancelToken,
    steps: u64,
    used: &mut u64,
    limit: u64,
    failure: &mut (usize, u64),
) -> Result<Vec<(ShortTouches, ObservedPrefix)>> {
    let mut rows = Vec::with_capacity(entries.len());
    let mut active = Vec::with_capacity(entries.len());
    let mut next = entries.iter().copied().peekable();
    let mut i = 0;
    while !active.is_empty() || next.peek().is_some() {
        cancelled(cancel, steps)?;
        if active.is_empty() {
            i = *next.peek().unwrap() + 1;
        }
        while next.peek().is_some_and(|&entry| entry + 1 == i) {
            let entry = &candles[next.next().unwrap()];
            let mut hits = ShortTouches::new(entry.close, spec);
            hits.start_index = i;
            let start = entry.open_time_unix + 60;
            active.push((rows.len(), start, start + spec.horizon_minutes * 60));
            rows.push((
                hits,
                ObservedPrefix {
                    end_index: i,
                    gap: false,
                    expired: false,
                },
            ));
        }
        if i == candles.len() {
            for (row, expected, _) in active {
                rows[row].1.gap = expected + 60 <= cutoff;
            }
            break;
        }
        if let Err(error) = cap("reserved_candle_visits", *used as u128 + 1, limit as u128) {
            // Report the oldest window still needing this unpaid candle.
            *failure = (rows.len(), (i - rows[active[0].0].0.start_index) as u64);
            return Err(error);
        }
        *used += 1;
        let bar = &candles[i];
        active.retain_mut(|(row, expected, end)| {
            let (hits, prefix) = &mut rows[*row];
            if bar.open_time_unix != *expected {
                prefix.gap = true;
                return false;
            }
            *expected += 60;
            prefix.end_index = i + 1;
            prefix.expired = *expected >= *end;
            !hits.observe(bar) && !prefix.expired
        });
        i += 1;
    }
    Ok(rows)
}

#[allow(clippy::too_many_arguments)]
fn observed_prefix(
    candles: &[setups_analytics::OhlcCandle],
    entry_open: i64,
    horizon: i64,
    cutoff: i64,
    cancel: &CancelToken,
    steps: u64,
    mut shared: Option<(&mut ShortTouches, &mut u64, u64)>,
) -> Result<ObservedPrefix> {
    let mut expected = entry_open + 60;
    let end = expected + horizon * 60;
    let mut index = candles.partition_point(|bar| bar.open_time_unix < expected);
    if let Some((hits, _, _)) = &mut shared {
        hits.start_index = index;
    }
    let mut gap = false;
    while index < candles.len() && expected < end {
        if index % 128 == 0 || expected == entry_open + 60 {
            cancelled(cancel, steps)?;
        }
        if let Some((_, used, limit)) = &mut shared {
            cap("reserved_candle_visits", **used as u128 + 1, *limit as u128)?;
            **used += 1;
        }
        if candles[index].open_time_unix != expected {
            gap = true;
            break;
        }
        expected += 60;
        index += 1;
        if let Some((hits, _, _)) = &mut shared {
            if hits.observe(&candles[index - 1]) {
                return Ok(ObservedPrefix {
                    end_index: index,
                    gap: false,
                    expired: expected >= end,
                });
            }
        }
    }
    if expected < end && expected + 60 <= cutoff {
        gap = true;
    }
    Ok(ObservedPrefix {
        end_index: index,
        gap,
        expired: expected >= end,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_resistance_research_batch(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    progress: impl FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    evaluate_resistance_research_batch_with_objective(
        input,
        plan,
        candidates,
        options,
        spec,
        &ResistanceResearchObjective::default(),
        limits,
        cancel,
        progress,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_resistance_research_batch_with_objective(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    mut progress: impl FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    evaluate_research_impl(
        input,
        plan,
        candidates,
        options,
        spec,
        objective,
        limits,
        cancel,
        None,
        None,
        None,
        &mut progress,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_resistance_research_batch_with_archives(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    archives: &mut ResistanceOperationArchives,
    mut progress: impl FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    evaluate_research_impl(
        input,
        plan,
        candidates,
        options,
        spec,
        objective,
        limits,
        cancel,
        Some(ResistanceBatchStorage::Archived(archives)),
        None,
        None,
        &mut progress,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn evaluate_resistance_research_batch_with_compact(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    store: &mut ResistanceCompactStudyStore,
    scope: compact::Scope<'_>,
    mut progress: impl FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    evaluate_research_impl(
        input,
        plan,
        candidates,
        options,
        spec,
        objective,
        limits,
        cancel,
        Some(ResistanceBatchStorage::Compact(store, scope)),
        None,
        None,
        &mut progress,
    )
}

/// Only the post-chain adapter supplies an authenticated, already materialized
/// native batch. Analytics never reruns a detector or changes its bootstrap.
#[allow(clippy::too_many_arguments)]
pub(super) fn analyze_materialized_resistance(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    detector: ResistanceBatchResult,
    mut progress: impl FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    evaluate_research_impl(
        input,
        plan,
        candidates,
        options,
        spec,
        objective,
        limits,
        cancel,
        None,
        Some(detector),
        None,
        &mut progress,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_research_impl(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    storage: Option<ResistanceBatchStorage<'_>>,
    materialized: Option<ResistanceBatchResult>,
    original: Option<&mut original::Capture>,
    progress: &mut dyn FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    evaluate_research_with_output_budget_impl(
        input,
        plan,
        candidates,
        options,
        spec,
        objective,
        limits,
        cancel,
        storage,
        materialized,
        original,
        SetupReservation::Standard,
        None,
        progress,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn evaluate_resistance_research_archived_with_output_budget(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    archives: &mut ResistanceOperationArchives,
    reservation: SetupReservation,
    accounting: Option<&mut OutputBudgetAccounting>,
    mut progress: impl FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    evaluate_research_with_output_budget_impl(
        input,
        plan,
        candidates,
        options,
        spec,
        objective,
        limits,
        cancel,
        Some(ResistanceBatchStorage::Archived(archives)),
        None,
        None,
        reservation,
        accounting,
        &mut progress,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_research_with_output_budget_impl(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    mut storage: Option<ResistanceBatchStorage<'_>>,
    materialized: Option<ResistanceBatchResult>,
    mut original: Option<&mut original::Capture>,
    reservation: SetupReservation,
    mut accounting: Option<&mut OutputBudgetAccounting>,
    progress: &mut dyn FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    validate(spec, options)?;
    if options.from_unix < 0
        || options.to_unix <= options.from_unix
        || options.to_unix > 253_402_300_800
    {
        return Err(request("invalid native research signal bounds"));
    }
    objective.validate(input, options)?;
    let forecast_bytes = NativeForecastMatrix::working_bytes(spec, options, objective)?;
    let forecast_base = forecast_bytes.saturating_add(64 * 1024).saturating_add(
        spec.tp_levels.len()
            * spec.sl_levels.len()
            * (size_of::<MatrixCell>() + size_of::<ContinuousCellDiagnostics>()),
    );
    cap(
        "forecast_working_bytes",
        forecast_base as u128,
        limits.detector.max_working_bytes as u128,
    )?;
    cancelled(cancel, 0)?;
    let (input_bytes, candle_hash) = match storage.as_mut() {
        Some(ResistanceBatchStorage::Compact(store, scope)) => {
            store.sources(input, *scope, &limits.detector, cancel)?;
            store.research_binding()
        }
        storage => {
            let proof = match storage {
                Some(ResistanceBatchStorage::Archived(store)) =>
                    store.verified.as_mut().filter(|proof| proof.matches(input)),
                _ => None,
            };
            let cached = proof.as_ref().and_then(|proof| proof.research.clone());
            let bytes = cached.as_ref().map_or_else(|| resistance_snapshot_bytes(input), |v| v.0);
            cap(
                "snapshot_bytes",
                bytes as u128,
                limits.detector.max_input_bytes as u128,
            )?;
            if let Some(binding) = cached {
                binding
            } else {
                let binding = (bytes, candle_hash(input, cancel)?);
                if let Some(proof) = proof {
                    proof.research = Some(binding.clone());
                }
                binding
            }
        }
    };
    cap(
        "snapshot_bytes",
        input_bytes as u128,
        limits.detector.max_input_bytes as u128,
    )?;
    let detector = if let Some(detector) = materialized {
        detector
    } else {
        evaluate_resistance_batch_with_output_budget_impl(
            input,
            plan,
            candidates,
            options,
            &limits.detector,
            cancel,
            storage.as_mut().map(|storage| match storage {
                ResistanceBatchStorage::Archived(store) => ResistanceBatchStorage::Archived(store),
                ResistanceBatchStorage::ColdParallel(n) => ResistanceBatchStorage::ColdParallel(*n),
                ResistanceBatchStorage::Compact(store, scope) => {
                    ResistanceBatchStorage::Compact(store, *scope)
                }
            }),
            reservation,
            accounting.as_deref_mut(),
            &mut |detector| {
                progress(ResistanceResearchProgress {
                    detector,
                    ..Default::default()
                })
            },
        )?
    };
    let mut state = ResistanceResearchProgress {
        detector: detector.progress,
        ..Default::default()
    };
    let bindings = detector.candidates[0]
        .instruments
        .iter()
        .map(|r| &r.identity.source)
        .collect::<Vec<_>>();
    let mean_hash = digest(&(&detector.plan_hash, spec, bindings, candle_hash))?;
    let research_hash = if *objective == ResistanceResearchObjective::default() {
        mean_hash
    } else {
        digest(&(&mean_hash, objective))?
    };
    let cells = spec.tp_levels.len() * spec.sl_levels.len();
    let output_bytes = detector
        .reserved_output_bytes
        .saturating_add(4096)
        .saturating_add(candidates.len().saturating_mul(
            size_of::<ResistanceResearchScore>()
                + 256
                + cells * (size_of::<MatrixCell>() + size_of::<ContinuousCellDiagnostics>()),
        ));
    if let Some(accounting) = accounting.as_deref_mut() {
        accounting.check(
            "research_output_bytes",
            "research_output_bytes",
            output_bytes,
            limits.detector.max_output_bytes,
        );
    }
    cap(
        "research_output_bytes",
        output_bytes as u128,
        limits.detector.max_output_bytes as u128,
    )?;
    let mut scores = Vec::<ResistanceResearchScore>::with_capacity(candidates.len());
    let mut best = None;
    let retained_archive = storage.as_ref().map_or(0, |storage| match storage {
        ResistanceBatchStorage::Archived(store) => store.metadata_bytes().saturating_add(store.binding_bytes()),
        ResistanceBatchStorage::Compact(store, _) => store.stats().retained_bytes,
        ResistanceBatchStorage::ColdParallel(_) => 0,
    });
    let mut peak = detector
        .peak_working_bytes
        .max(forecast_base.saturating_add(retained_archive));
    for candidate in &detector.candidates {
        cancelled(cancel, state.detector.core_steps)?;
        let mut matrix = empty_matrix(spec);
        let work = NativeForecastMatrix::work(spec, options, objective)?;
        state.reserved_forecast_work = state
            .reserved_forecast_work
            .checked_add(work)
            .ok_or_else(|| request("forecast work overflow"))?;
        cap(
            "forecast_work",
            state.reserved_forecast_work as u128,
            limits.max_forecast_work as u128,
        )?;
        let mut daily = NativeForecastMatrix::new(spec, options, objective)?;
        let mut diagnostics = if objective.observation_cutoff.is_some() {
            matrix
                .iter()
                .map(|cell| ContinuousCellDiagnostics {
                    tp_pct: cell.tp_pct,
                    sl_pct: cell.sl_pct,
                    future_entry_count: 0,
                    missing_entry_count: 0,
                    right_censored_count: 0,
                    observation_gap_count: 0,
                    horizon_expired_count: 0,
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let mut raw_count = 0;
        let mut cluster_count = 0;
        let mut eligible = 0;
        for (index, report) in candidate.instruments.iter().enumerate() {
            let count = match reservation {
                SetupReservation::Bitmap(signals) => signals.indices(index).count(),
                _ => report.setups.len(),
            };
            // Independent bitmap replay moves a single pre-sized vector into
            // analytics. Allow 64 bytes for Fixed text and 64 per string for
            // allocation overhead. Scan buffers are charged separately below.
            let row_bytes = if matches!(reservation, SetupReservation::Bitmap(_))
                && matches!(options.bootstrap, ResistanceBootstrap::IndependentReplay { .. })
                && !spec.analytics.cluster_enabled
            {
                let instrument = &report.source.instrument;
                size_of::<AnalyticsSetup>() + instrument.exchange.len() + instrument.category.len()
                    + instrument.symbol.len() + 64 + 4 * 64
            } else {
                // Maturity selection can transiently own several copies.
                8192
            };
            let working = count
                .saturating_mul(row_bytes)
                .saturating_add(cells * size_of::<MatrixCell>())
                .saturating_add(forecast_bytes)
                .saturating_add(cells * size_of::<ContinuousCellDiagnostics>())
                .saturating_add(retained_archive)
                .saturating_add(64 * 1024);
            cap(
                "analytics_working_bytes",
                working as u128,
                limits.detector.max_working_bytes as u128,
            )?;
            peak = peak.max(working);
            raw_count += count;
            let data = input
                .instruments
                .iter()
                .find(|data| data.source == report.source)
                .ok_or_else(|| {
                    ResistanceEvaluationError::InvalidInput(
                        "research frozen source mismatch".into(),
                    )
                })?;
            let raw = if let SetupReservation::Bitmap(signals) = reservation {
                if data.source != input.instruments[index].source {
                    return Err(request("manual signal instrument order mismatch"));
                }
                let mut rows = Vec::with_capacity(count);
                for i in signals.indices(index) {
                    let bar = &data.bars[i];
                    rows.push(AnalyticsSetup {
                        exchange_code: data.source.instrument.exchange.clone(),
                        category: data.source.instrument.category.clone(),
                        symbol: data.source.instrument.symbol.clone(),
                        open_time_unix: bar.open_time_unix,
                        close_time_unix: bar.open_time_unix + 60,
                        close_price: fixed(&bar.close)?.to_string(),
                    });
                }
                rows
            } else {
                report.analytics_setups().collect::<Vec<_>>()
            };
            let rows = if matches!(options.bootstrap, ResistanceBootstrap::CausalWarmup { .. }) {
                let mut cluster = CausalCluster::new(
                    spec.analytics.cluster_gap_minutes * 60,
                    report.previous_raw_close_unix,
                )
                .map_err(|e| request(e.to_string()))?;
                let mut rows = Vec::new();
                for setup in raw {
                    cancelled(cancel, state.detector.core_steps)?;
                    let first = cluster
                        .observe_raw(setup.close_time_unix)
                        .map_err(|e| request(e.to_string()))?;
                    if !spec.analytics.cluster_enabled || first {
                        rows.push(setup);
                    }
                }
                rows
            } else if spec.analytics.cluster_enabled {
                select_by_maturity(
                    &raw,
                    spec.setup_maturity,
                    spec.analytics.cluster_gap_minutes * 60,
                )
                .rows
            } else {
                raw
            };
            cluster_count += rows.len();
            enum Entry {
                Missing,
                Filtered,
                Ready(usize),
            }
            let resolve = |setup: &setups_analytics::AnalyticsSetup| -> Result<Entry> {
                let at = setup.open_time_unix + spec.analytics.time_shift_minutes * 60;
                let Ok(idx) = data
                    .candles
                    .binary_search_by_key(&at, |bar| bar.open_time_unix)
                else {
                    return Ok(Entry::Missing);
                };
                let setup_price = setup
                    .close_price
                    .parse::<f64>()
                    .map_err(|_| request("invalid exact setup close for analytics"))?;
                if spec.analytics.price_change_pct.is_some_and(|pct| {
                    !passes_price_change(
                        setup_price,
                        data.candles[idx].close,
                        TradeDirection::Short,
                        pct,
                    )
                }) {
                    return Ok(Entry::Filtered);
                }
                Ok(Entry::Ready(idx))
            };
            let manual_cutoff = objective
                .observation_cutoff
                .filter(|_| !matches!(reservation, SetupReservation::Standard));
            let mut prepared = Vec::new();
            let mut scanned = Vec::new().into_iter();
            if let Some(cutoff) = manual_cutoff {
                // One instrument only. Reserve both axes and scan bookkeeping in
                // addition to the existing maturity-selection workspace.
                let per_row = size_of::<(ShortTouches, ObservedPrefix)>()
                    + size_of::<(usize, i64, i64)>()
                    + size_of::<Entry>()
                    + size_of::<usize>()
                    + (spec.tp_levels.len() + spec.sl_levels.len())
                        * size_of::<(f64, Option<i64>)>();
                let scan_bytes = working.saturating_add(rows.len().saturating_mul(per_row));
                cap(
                    "analytics_working_bytes",
                    scan_bytes as u128,
                    limits.detector.max_working_bytes as u128,
                )?;
                peak = peak.max(scan_bytes);
                cap(
                    "matrix_updates",
                    state.matrix_updates as u128 + rows.len() as u128 * cells as u128,
                    limits.max_matrix_updates as u128,
                )?;
                prepared.reserve_exact(rows.len());
                let mut entries = Vec::with_capacity(rows.len());
                for setup in &rows {
                    cancelled(cancel, state.detector.core_steps)?;
                    let entry = resolve(setup)?;
                    if let Entry::Ready(idx) = entry {
                        if entries.last().is_some_and(|&prev| prev > idx) {
                            return Err(request("manual SHORT entries not chronological"));
                        }
                        entries.push(idx);
                    }
                    prepared.push(entry);
                }
                let before = state.reserved_candle_visits;
                let mut failure = (0, 0);
                let result = sweep_short(
                    &data.candles,
                    &entries,
                    spec,
                    cutoff,
                    cancel,
                    state.detector.core_steps,
                    &mut state.reserved_candle_visits,
                    limits.max_reserved_candle_visits,
                    &mut failure,
                );
                if let Some(a) = accounting.as_deref_mut() {
                    let v = &mut a.visits;
                    let pass = if original.is_some() {
                        &mut v.original
                    } else {
                        &mut v.matrix
                    };
                    pass.paid = state.reserved_candle_visits;
                    pass.distinct += state.reserved_candle_visits - before;
                    if matches!(
                        result,
                        Err(ResistanceEvaluationError::ResourceLimit {
                            resource: "reserved_candle_visits",
                            ..
                        })
                    ) {
                        // Only the prefix through the last activated entry has started.
                        let (started, paid) = failure;
                        let (last, _) = prepared
                            .iter()
                            .enumerate()
                            .filter(|(_, row)| matches!(row, Entry::Ready(_)))
                            .nth(started - 1)
                            .expect("budget failure requires an active window");
                        pass.rows_started += last as u64 + 1;
                        a.visit_failed = true;
                        v.in_original = original.is_some();
                        v.failed_window_paid = paid;
                    } else {
                        pass.rows_started += rows.len() as u64;
                    }
                }
                scanned = result?.into_iter();
            }
            let mut prepared = prepared.into_iter();
            for setup in &rows {
                cancelled(cancel, state.detector.core_steps)?;
                let next = state
                    .matrix_updates
                    .checked_add(cells as u64)
                    .ok_or_else(|| request("matrix counter overflow"))?;
                cap(
                    "matrix_updates",
                    next as u128,
                    limits.max_matrix_updates as u128,
                )?;
                state.matrix_updates = next;
                let entry = match prepared.next() {
                    Some(entry) => entry,
                    None => resolve(setup)?,
                };
                let idx = match entry {
                    Entry::Ready(idx) => idx,
                    Entry::Missing => {
                        daily.record_setup(setup.close_time_unix)?;
                        if let Some(capture) = original.as_deref_mut() {
                            capture.row(setup.close_time_unix)?;
                        }
                        for cell in &mut matrix {
                            cell.no_data_count += 1;
                        }
                        for diagnostic in &mut diagnostics {
                            if setup.open_time_unix + spec.analytics.time_shift_minutes * 60 + 60
                                > objective.observation_cutoff.expect("diagnostic cutoff")
                            {
                                diagnostic.future_entry_count += 1;
                            } else {
                                diagnostic.missing_entry_count += 1;
                            }
                        }
                        progress(state);
                        continue;
                    }
                    Entry::Filtered => {
                        for cell in &mut matrix {
                            cell.price_change_filtered_count += 1;
                        }
                        progress(state);
                        continue;
                    }
                };
                eligible += 1;
                let day = daily.record_setup(setup.close_time_unix)?;
                if let Some(capture) = original.as_deref_mut() {
                    capture.row(setup.close_time_unix)?;
                }
                let (hits, observation) = if manual_cutoff.is_some() {
                    let (hits, prefix) = scanned
                        .next()
                        .ok_or_else(|| request("missing manual SHORT window"))?;
                    (Some(hits), Some(prefix))
                } else {
                    let visits = (data.candles.len() as u64)
                        .min(spec.horizon_minutes as u64)
                        .checked_mul(
                            cells as u64 + u64::from(objective.observation_cutoff.is_some()),
                        )
                        .ok_or_else(|| request("scanner budget overflow"))?;
                    let reserved = state
                        .reserved_candle_visits
                        .checked_add(visits)
                        .ok_or_else(|| request("scanner counter overflow"))?;
                    cap(
                        "reserved_candle_visits",
                        reserved as u128,
                        limits.max_reserved_candle_visits as u128,
                    )?;
                    state.reserved_candle_visits = reserved;
                    let observation = objective
                        .observation_cutoff
                        .map(|cutoff| {
                            observed_prefix(
                                &data.candles,
                                data.candles[idx].open_time_unix,
                                spec.horizon_minutes,
                                cutoff,
                                cancel,
                                state.detector.core_steps,
                                None,
                            )
                        })
                        .transpose()?;
                    (None, observation)
                };
                let candles = observation
                    .as_ref()
                    .map_or(data.candles.as_slice(), |value| {
                        &data.candles[..value.end_index]
                    });
                for (index, cell) in matrix.iter_mut().enumerate() {
                    cancelled(cancel, state.detector.core_steps)?;
                    let (status, close_time) = if let Some(hits) = &hits {
                        hits.outcome(index)
                    } else {
                        let outcome = evaluate_limit(EvaluateLimitOptions {
                            candles,
                            setup,
                            direction: TradeDirection::Short,
                            tp_pct: cell.tp_pct,
                            sl_pct: cell.sl_pct,
                            time_shift_minutes: spec.analytics.time_shift_minutes,
                            horizon_minutes: spec.horizon_minutes,
                        });
                        (outcome.status, outcome.close_time_unix)
                    };
                    state.outcome_evaluations += 1;
                    match status {
                        LimitStatus::Tp => cell.tp_count += 1,
                        LimitStatus::Sl => cell.sl_count += 1,
                        LimitStatus::Unclosed => {
                            if let Some(observation) = &observation {
                                let diagnostic = &mut diagnostics[index];
                                if observation.expired {
                                    cell.unclosed_count += 1;
                                    diagnostic.horizon_expired_count += 1;
                                } else if observation.gap {
                                    diagnostic.observation_gap_count += 1;
                                } else {
                                    diagnostic.right_censored_count += 1;
                                }
                            } else {
                                cell.unclosed_count += 1;
                            }
                        }
                        LimitStatus::NoData => cell.no_data_count += 1,
                        LimitStatus::PriceChangeFiltered => cell.price_change_filtered_count += 1,
                    }
                    if matches!(status, LimitStatus::Tp | LimitStatus::Sl) {
                        if let Some(capture) = original.as_deref_mut() {
                            capture.closed(setup.close_time_unix, status)?;
                        }
                        let available_at = close_time
                            .and_then(|at| at.checked_add(60))
                            .ok_or_else(|| {
                                request("closed outcome lacks candle availability time")
                            })?;
                        daily.record_outcome(
                            index,
                            day,
                            setup.close_time_unix,
                            available_at,
                            status,
                            cell.tp_pct / cell.sl_pct,
                        )?;
                    }
                }
                progress(state);
                cancelled(cancel, state.detector.core_steps)?;
            }
        }
        for cell in &mut matrix {
            crate::evaluation::finalize_mean_cell(cell, |_, index| {
                if index % 256 == 0 {
                    cancelled(cancel, state.detector.core_steps)?;
                }
                Ok(())
            })?;
        }
        let mean_score = if eligible >= spec.required_setup_count {
            crate::score_matrix(&matrix, spec.min_closed_per_cell)
        } else {
            None
        };
        let core_steps = state.detector.core_steps;
        daily.apply(objective, &mut matrix, cancel, core_steps, || {
            state.forecast_cells += 1;
            progress(state);
        })?;
        let objective_score = if eligible >= spec.required_setup_count {
            crate::score_matrix(&matrix, spec.min_closed_per_cell)
        } else {
            None
        };
        let forecast_score = if objective.trend_mode.is_mean() {
            None
        } else {
            matrix
                .iter()
                .try_fold(0.0, |sum, cell| {
                    if cell.closed_count < spec.min_closed_per_cell {
                        return None;
                    }
                    Some(
                        sum + cell
                            .forecast_risk_expectancy
                            .filter(|value| value.is_finite())?,
                    )
                })
                .map(|sum| sum / matrix.len() as f64)
                .filter(|value| value.is_finite())
        };
        let score = ResistanceResearchScore {
            candidate_id: candidate.id.clone(),
            raw_setup_count: raw_count,
            cluster_selected_count: cluster_count,
            eligible_setup_count: eligible,
            required_setup_count: spec.required_setup_count,
            avg_setups_per_day: eligible as f64 * 86400.0
                / (options.to_unix - options.from_unix) as f64,
            matrix,
            mean_score,
            objective_score,
            forecast_score,
            diagnostics,
        };
        if let Some(value) = objective_score {
            if best.is_none_or(|index: usize| {
                scores[index].objective_score.is_some_and(|old| value > old)
            }) {
                best = Some(scores.len());
            }
        }
        scores.push(score);
    }
    cancelled(cancel, state.detector.core_steps)?;
    let recommendation = match best {
        Some(index) => recommended_cell(spec, objective, &scores[index])?.map(|selected_cell| {
            ResistanceResearchRecommendation {
                candidate_index: index,
                selected_cell,
                has_neighbors: cells > 1,
            }
        }),
        _ => None,
    };
    cancelled(cancel, state.detector.core_steps)?;
    Ok(ResistanceResearchResult {
        detector,
        research_hash,
        objective: *objective,
        scores,
        best_candidate_index: best,
        recommendation,
        progress: state,
        reserved_output_bytes: output_bytes,
        peak_working_bytes: peak,
    })
}

// Analytics-only admission/hash; never rebuild indicator HLC from candles.
pub(super) fn candle_hash(input: &ResistanceStudyInput, cancel: &CancelToken) -> Result<String> {
    let mut hash = Sha256::new();
    for data in &input.instruments {
        hash.update(data.source.instrument_id.to_le_bytes());
        hash.update((data.candles.len() as u64).to_le_bytes());
        for candle in &data.candles {
            cancelled(cancel, 0)?;
            if [candle.open, candle.high, candle.low, candle.close]
                .iter()
                .any(|v| !v.is_finite() || *v <= 0.0 || *v > 1e38)
                || candle.low > candle.open.min(candle.close)
                || candle.high < candle.open.max(candle.close)
                || candle.low > candle.high
            {
                return Err(ResistanceEvaluationError::InvalidInput(
                    "invalid research OHLC geometry".into(),
                ));
            }
            hash.update(candle.open_time_unix.to_le_bytes());
            for value in [candle.open, candle.high, candle.low, candle.close] {
                hash.update(value.to_bits().to_le_bytes());
            }
        }
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn recommended_cell(
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    score: &ResistanceResearchScore,
) -> Result<Option<RobustCell>> {
    if score.eligible_setup_count < spec.required_setup_count {
        return Ok(None);
    }
    let Some(metric) = crate::score_matrix(&score.matrix, spec.min_closed_per_cell) else {
        return Ok(None);
    };
    if !objective.passes(metric) {
        return Ok(None);
    }
    crate::select_robust_cell_for_mode(
        &score.matrix,
        &spec.tp_levels,
        &spec.sl_levels,
        spec.min_closed_per_cell,
        objective.trend_mode,
    )
    .map_err(ResistanceEvaluationError::FrozenInput)
}

#[cfg(test)]
#[path = "resistance_research_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "resistance_objective_tests.rs"]
mod objective_tests;
