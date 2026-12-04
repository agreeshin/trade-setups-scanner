//! Evaluation-owned forecast scratch for native events. Formulae and fitting
//! stay in domain kernels; no legacy requests, history frames or global cache.
use super::*;
use setups_domain::forecast::{ClosedOutcome, ForecastMethod, ProbabilityAccumulator, decision_r};
use setups_domain::trend::{MAX_TREND_DAYS, TrendDesign, TrendInput};
use std::collections::BTreeMap;

fn execution(error: impl std::fmt::Display) -> ResistanceEvaluationError {
    ResistanceEvaluationError::FrozenInput(crate::StudyError::Execution(error.to_string()))
}
#[derive(Clone, Copy, Default)]
pub(super) struct DailyCell {
    sum_r: f64,
    closed: u32,
}
pub(super) enum NativeForecastMatrix {
    Disabled,
    Probability(Vec<ProbabilityAccumulator>),
    Trend {
        origin: i64,
        days: usize,
        rows: Vec<u32>,
        cells: Vec<DailyCell>,
    },
}
impl NativeForecastMatrix {
    fn days(options: &ResistanceBatchOptions) -> Result<usize> {
        let days =
            (options.to_unix - 1).div_euclid(86400) - options.from_unix.div_euclid(86400) + 1;
        if !(1..=MAX_TREND_DAYS as i64).contains(&days) {
            return Err(request("forecast period exceeds 3661 UTC days"));
        }
        Ok(days as usize)
    }
    pub(super) fn work(
        spec: &ResistanceResearchSpec,
        options: &ResistanceBatchOptions,
        objective: &ResistanceResearchObjective,
    ) -> Result<u64> {
        if objective.trend_mode.is_mean() {
            return Ok(0);
        }
        let days = Self::days(options)?;
        let cells = spec.tp_levels.len() * spec.sl_levels.len();
        Ok((cells
            * if objective
                .forecast
                .is_some_and(|r| r.method() == ForecastMethod::DecayedProbability)
            {
                1
            } else {
                days
            }) as u64)
    }
    pub(super) fn working_bytes(
        spec: &ResistanceResearchSpec,
        options: &ResistanceBatchOptions,
        objective: &ResistanceResearchObjective,
    ) -> Result<usize> {
        if objective.trend_mode.is_mean() {
            return Ok(0);
        }
        let days = Self::days(options)?;
        let cells = spec.tp_levels.len() * spec.sl_levels.len();
        if objective
            .forecast
            .is_some_and(|r| r.method() == ForecastMethod::DecayedProbability)
        {
            Ok(cells
                .saturating_mul(size_of::<ProbabilityAccumulator>())
                .saturating_add(size_of::<Self>()))
        } else {
            Ok(days
                .saturating_mul(cells)
                .saturating_mul(size_of::<DailyCell>())
                .saturating_add(days * (size_of::<u32>() + size_of::<TrendInput>()))
                .saturating_add(cells * 128)
                .saturating_add(1024 * 1024))
        }
    }
    pub(super) fn new(
        spec: &ResistanceResearchSpec,
        options: &ResistanceBatchOptions,
        objective: &ResistanceResearchObjective,
    ) -> Result<Self> {
        if objective.trend_mode.is_mean() {
            return Ok(Self::Disabled);
        }
        let days = Self::days(options)?;
        if let Some(recipe) = objective
            .forecast
            .filter(|r| r.method() == ForecastMethod::DecayedProbability)
        {
            let cutoff = objective
                .observation_cutoff
                .ok_or_else(|| request("probability requires frozen cutoff"))?;
            let mut cells = Vec::with_capacity(spec.tp_levels.len() * spec.sl_levels.len());
            for tp in &spec.tp_levels {
                for sl in &spec.sl_levels {
                    cells.push(
                        ProbabilityAccumulator::new(recipe, tp / sl, cutoff).map_err(execution)?,
                    );
                }
            }
            Ok(Self::Probability(cells))
        } else {
            Ok(Self::Trend {
                origin: options.from_unix.div_euclid(86400),
                days,
                rows: vec![0; days],
                cells: vec![
                    DailyCell::default();
                    days * spec.tp_levels.len() * spec.sl_levels.len()
                ],
            })
        }
    }
    pub(super) fn record_setup(&mut self, signal_at: i64) -> Result<usize> {
        match self {
            Self::Trend {
                origin, days, rows, ..
            } => {
                let day = signal_at.div_euclid(86400) - *origin;
                if day < 0 || day >= *days as i64 {
                    return Err(execution("signal outside native forecast calendar"));
                }
                let row = &mut rows[day as usize];
                *row = row
                    .checked_add(1)
                    .ok_or_else(|| execution("forecast row count overflow"))?;
                Ok(day as usize)
            }
            _ => Ok(0),
        }
    }
    pub(super) fn record_outcome(
        &mut self,
        index: usize,
        day: usize,
        signal_at: i64,
        available_at: i64,
        status: LimitStatus,
        q: f64,
    ) -> Result<()> {
        let outcome = match status {
            LimitStatus::Tp => ClosedOutcome::TakeProfit,
            LimitStatus::Sl => ClosedOutcome::StopLoss,
            _ => return Err(execution("non-closed native forecast label")),
        };
        match self {
            Self::Disabled => Ok(()),
            Self::Probability(cells) => {
                let cell = cells
                    .get_mut(index)
                    .ok_or_else(|| execution("forecast cell outside original axes"))?;
                if !cell
                    .add_outcome(signal_at, available_at, outcome)
                    .map_err(execution)?
                {
                    return Err(execution(
                        "closed matrix label not observable at forecast cutoff",
                    ));
                }
                Ok(())
            }
            Self::Trend { days, cells, .. } => {
                if day >= *days {
                    return Err(execution("forecast day outside calendar"));
                }
                let cell = cells
                    .get_mut(index * *days + day)
                    .ok_or_else(|| execution("forecast cell outside original axes"))?;
                cell.closed = cell
                    .closed
                    .checked_add(1)
                    .ok_or_else(|| execution("forecast closed count overflow"))?;
                cell.sum_r += if outcome == ClosedOutcome::TakeProfit {
                    q
                } else {
                    -1.0
                };
                if !cell.sum_r.is_finite() {
                    return Err(execution("non-finite forecast daily sum"));
                }
                Ok(())
            }
        }
    }

    pub(super) fn apply(
        &self,
        objective: &ResistanceResearchObjective,
        matrix: &mut [MatrixCell],
        cancel: &CancelToken,
        steps: u64,
        mut progress: impl FnMut(),
    ) -> Result<()> {
        match self {
            Self::Disabled => {}
            Self::Probability(accumulators) => {
                if matrix.len() != accumulators.len() {
                    return Err(execution("forecast matrix differs from original axes"));
                }
                for (cell, accumulator) in matrix.iter_mut().zip(accumulators) {
                    cancelled(cancel, steps)?;
                    if cell.risk_expectancy.is_some_and(|value| !value.is_finite()) {
                        return Err(execution(
                            "non-finite period mean in native forecast matrix",
                        ));
                    }
                    let estimate = accumulator.finish().map_err(execution)?;
                    if let Some(value) = estimate.as_ref() {
                        if value.tp_count != cell.tp_count as u64
                            || value.sl_count != cell.sl_count as u64
                        {
                            return Err(execution(
                                "native forecast population differs from closed matrix",
                            ));
                        }
                    }
                    cell.mean_risk_expectancy = cell.risk_expectancy;
                    cell.forecast_risk_expectancy = estimate.as_ref().map(|value| value.forecast_r);
                    cell.risk_expectancy = decision_r(
                        objective.trend_mode,
                        cell.mean_risk_expectancy,
                        cell.forecast_risk_expectancy,
                        objective.trend_blend_lambda,
                    )
                    .map_err(execution)?;
                    progress();
                }
            }
            Self::Trend {
                origin,
                days,
                rows,
                cells,
            } => {
                if cells.len() != matrix.len() * days {
                    return Err(execution("trend matrix differs from original axes"));
                }
                let mut groups = BTreeMap::<(usize, usize), Vec<usize>>::new();
                for (index, cell) in matrix.iter_mut().enumerate() {
                    cancelled(cancel, steps)?;
                    if cell.risk_expectancy.is_some_and(|value| !value.is_finite()) {
                        return Err(execution("non-finite period mean in native trend matrix"));
                    }
                    cell.mean_risk_expectancy = cell.risk_expectancy;
                    cell.risk_expectancy = None;
                    let buckets = &cells[index * days..(index + 1) * days];
                    if let (Some(first), Some(last)) = (
                        buckets.iter().position(|b| b.closed > 0),
                        buckets.iter().rposition(|b| b.closed > 0),
                    ) {
                        if first != last {
                            groups.entry((first, last)).or_default().push(index);
                        }
                    }
                }
                let bend = match objective.forecast {
                    Some(ForecastRecipe::Trend { bend_days, .. }) => bend_days,
                    None => objective.trend_bend_days,
                    _ => return Err(execution("unsupported native trend recipe")),
                };
                for ((first, last), indices) in groups {
                    cancelled(cancel, steps)?;
                    let design = TrendDesign::new(
                        (*origin + first as i64) as f64,
                        (*origin + last as i64) as f64,
                        bend,
                    )
                    .map_err(execution)?;
                    let mut inputs = Vec::with_capacity(last - first + 1);
                    for index in indices {
                        cancelled(cancel, steps)?;
                        inputs.clear();
                        for day in first..=last {
                            if day % 128 == 0 {
                                cancelled(cancel, steps)?;
                            }
                            let bucket = cells[index * days + day];
                            inputs.push(TrendInput {
                                day: (*origin + day as i64) as f64,
                                value: (bucket.closed > 0)
                                    .then(|| bucket.sum_r / f64::from(bucket.closed)),
                                weight: rows[day],
                            });
                        }
                        let forecast = design.endpoint(&inputs).map_err(execution)?;
                        let cell = &mut matrix[index];
                        cell.forecast_risk_expectancy = forecast;
                        cell.risk_expectancy = decision_r(
                            objective.trend_mode,
                            cell.mean_risk_expectancy,
                            forecast,
                            objective.trend_blend_lambda,
                        )
                        .map_err(execution)?;
                    }
                }
                for _ in matrix.iter() {
                    cancelled(cancel, steps)?;
                    progress();
                }
            }
        }
        cancelled(cancel, steps)
    }
}
