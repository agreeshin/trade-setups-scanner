//! Bounded mean-only SHORT research over native resistance output. No fake
//! StudyRequest/AlgorithmParams, persisted search state or production routing.
use super::*;
use crate::{AnalyticsParams, MatrixCell};
use setups_analytics::{
    CausalCluster, EvaluateLimitOptions, LimitStatus, TradeDirection, evaluate_limit,
    passes_price_change, resolve_entry, select_by_maturity,
};

#[derive(Debug, Clone, Serialize)]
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
    /// Conservative scanner reservation, not a measured visit counter.
    pub max_reserved_candle_visits: u64,
}
impl Default for ResistanceResearchLimits {
    fn default() -> Self {
        Self {
            detector: ResistanceBatchLimits::default(),
            max_matrix_updates: 1_000_000,
            max_reserved_candle_visits: 50_000_000,
        }
    }
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ResistanceResearchProgress {
    pub detector: ResistanceBatchProgress,
    pub matrix_updates: u64,
    pub outcome_evaluations: u64,
    pub reserved_candle_visits: u64,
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
}
#[derive(Debug)]
pub struct ResistanceResearchResult {
    pub detector: ResistanceBatchResult,
    pub research_hash: String,
    pub scores: Vec<ResistanceResearchScore>,
    /// Stable first-in-batch tie handling; None means no admitted full matrix.
    pub best_candidate_index: Option<usize>,
    pub progress: ResistanceResearchProgress,
    pub reserved_output_bytes: usize,
    pub peak_working_bytes: usize,
}

fn validate(spec: &ResistanceResearchSpec, options: &ResistanceBatchOptions) -> Result<()> {
    crate::validation::validate_analytics(&spec.analytics).map_err(|e| request(e.to_string()))?;
    if !(1..=43_200).contains(&spec.horizon_minutes)
        || spec.min_closed_per_cell == 0
        || !spec.setup_maturity.is_finite()
        || !(0.0..=1.0).contains(&spec.setup_maturity)
        || (spec.setup_maturity * 10.0 - (spec.setup_maturity * 10.0).round()).abs() > 1e-9
        || (matches!(options.bootstrap, ResistanceBootstrap::CausalWarmup { .. })
            && spec.setup_maturity != 0.0)
    {
        return Err(request(
            "invalid mean research horizon/maturity/minimum; causal research requires maturity zero",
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

#[allow(clippy::too_many_arguments)]
pub fn evaluate_resistance_research_batch(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    mut progress: impl FnMut(ResistanceResearchProgress),
) -> Result<ResistanceResearchResult> {
    validate(spec, options)?;
    cancelled(cancel, 0)?;
    cap(
        "snapshot_bytes",
        resistance_snapshot_bytes(input) as u128,
        limits.detector.max_input_bytes as u128,
    )?;
    // Same physical OHLC admission as the existing optimizer. These candles
    // remain analytics-only; they never reconstruct indicator HLC.
    let mut candle_hash = Sha256::new();
    for data in &input.instruments {
        candle_hash.update(data.source.instrument_id.to_le_bytes());
        candle_hash.update((data.candles.len() as u64).to_le_bytes());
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
            candle_hash.update(candle.open_time_unix.to_le_bytes());
            for value in [candle.open, candle.high, candle.low, candle.close] {
                candle_hash.update(value.to_bits().to_le_bytes());
            }
        }
    }
    let detector = evaluate_resistance_batch(
        input,
        plan,
        candidates,
        options,
        &limits.detector,
        cancel,
        |detector| {
            progress(ResistanceResearchProgress {
                detector,
                ..Default::default()
            })
        },
    )?;
    let mut state = ResistanceResearchProgress {
        detector: detector.progress,
        ..Default::default()
    };
    let bindings = detector.candidates[0]
        .instruments
        .iter()
        .map(|r| &r.identity.source)
        .collect::<Vec<_>>();
    let research_hash = digest(&(
        &detector.plan_hash,
        spec,
        bindings,
        format!("{:x}", candle_hash.finalize()),
    ))?;
    let cells = spec.tp_levels.len() * spec.sl_levels.len();
    let output_bytes = detector
        .reserved_output_bytes
        .saturating_add(4096)
        .saturating_add(candidates.len().saturating_mul(
            size_of::<ResistanceResearchScore>() + 256 + cells * size_of::<MatrixCell>(),
        ));
    cap(
        "research_output_bytes",
        output_bytes as u128,
        limits.detector.max_output_bytes as u128,
    )?;
    let mut scores = Vec::<ResistanceResearchScore>::with_capacity(candidates.len());
    let mut best = None;
    let mut peak = detector.peak_working_bytes;
    for candidate in &detector.candidates {
        cancelled(cancel, state.detector.core_steps)?;
        let mut matrix = empty_matrix(spec);
        let mut raw_count = 0;
        let mut cluster_count = 0;
        let mut eligible = 0;
        for report in &candidate.instruments {
            // Native maturity selection can transiently own several copies of
            // one instrument's rows. This conservative reservation includes them.
            let working = report
                .setups
                .len()
                .saturating_mul(8192)
                .saturating_add(cells * size_of::<MatrixCell>())
                .saturating_add(64 * 1024);
            cap(
                "analytics_working_bytes",
                working as u128,
                limits.detector.max_working_bytes as u128,
            )?;
            peak = peak.max(working);
            raw_count += report.setups.len();
            let data = input
                .instruments
                .iter()
                .find(|data| data.source == report.source)
                .ok_or_else(|| {
                    ResistanceEvaluationError::InvalidInput(
                        "research frozen source mismatch".into(),
                    )
                })?;
            let raw = report.analytics_setups().collect::<Vec<_>>();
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
                let Some((entry, _)) =
                    resolve_entry(&data.candles, setup, spec.analytics.time_shift_minutes)
                else {
                    for cell in &mut matrix {
                        cell.no_data_count += 1;
                    }
                    progress(state);
                    continue;
                };
                let setup_price = setup
                    .close_price
                    .parse::<f64>()
                    .map_err(|_| request("invalid exact setup close for analytics"))?;
                if spec.analytics.price_change_pct.is_some_and(|pct| {
                    !passes_price_change(setup_price, entry, TradeDirection::Short, pct)
                }) {
                    for cell in &mut matrix {
                        cell.price_change_filtered_count += 1;
                    }
                    progress(state);
                    continue;
                }
                eligible += 1;
                let visits = (data.candles.len() as u64)
                    .min(spec.horizon_minutes as u64)
                    .checked_mul(cells as u64)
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
                for cell in &mut matrix {
                    cancelled(cancel, state.detector.core_steps)?;
                    let outcome = evaluate_limit(EvaluateLimitOptions {
                        candles: &data.candles,
                        setup,
                        direction: TradeDirection::Short,
                        tp_pct: cell.tp_pct,
                        sl_pct: cell.sl_pct,
                        time_shift_minutes: spec.analytics.time_shift_minutes,
                        horizon_minutes: spec.horizon_minutes,
                    });
                    state.outcome_evaluations += 1;
                    match outcome.status {
                        LimitStatus::Tp => cell.tp_count += 1,
                        LimitStatus::Sl => cell.sl_count += 1,
                        LimitStatus::Unclosed => cell.unclosed_count += 1,
                        LimitStatus::NoData => cell.no_data_count += 1,
                        LimitStatus::PriceChangeFiltered => cell.price_change_filtered_count += 1,
                    }
                }
                progress(state);
                cancelled(cancel, state.detector.core_steps)?;
            }
        }
        for cell in &mut matrix {
            cell.closed_count = cell.tp_count + cell.sl_count;
            if cell.closed_count > 0 {
                // Preserve the established TP-then-SL floating summation order.
                let mut sum = 0.0;
                for i in 0..cell.closed_count {
                    if i % 256 == 0 {
                        cancelled(cancel, state.detector.core_steps)?;
                    }
                    sum += if i < cell.tp_count {
                        cell.tp_pct
                    } else {
                        -cell.sl_pct
                    };
                }
                let average = sum / cell.closed_count as f64;
                cell.avg_move_pct = Some(average);
                cell.risk_expectancy = Some(average / cell.sl_pct);
            }
        }
        let mean_score = if eligible >= spec.required_setup_count {
            crate::score_matrix(&matrix, spec.min_closed_per_cell)
        } else {
            None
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
        };
        if let Some(value) = mean_score {
            if best
                .is_none_or(|index: usize| scores[index].mean_score.is_some_and(|old| value > old))
            {
                best = Some(scores.len());
            }
        }
        scores.push(score);
    }
    cancelled(cancel, state.detector.core_steps)?;
    Ok(ResistanceResearchResult {
        detector,
        research_hash,
        scores,
        best_candidate_index: best,
        progress: state,
        reserved_output_bytes: output_bytes,
        peak_working_bytes: peak,
    })
}

#[cfg(test)]
#[path = "resistance_research_tests.rs"]
mod tests;
