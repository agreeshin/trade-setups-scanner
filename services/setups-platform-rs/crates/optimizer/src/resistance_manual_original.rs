//! Native manual CLOSE-kernel ledger, captured from materialized native setups
//! by the SAME analytics implementation. No detector replay or legacy request.
use super::*;
use setups_domain::expectancy::UtcDailyInput;
use std::collections::BTreeMap;

pub const RESISTANCE_MANUAL_ORIGINAL_KERNEL: &str = "original-resistance-manual-close-1";
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceOriginalMinute {
    pub signal_close_unix: i64,
    pub sum_r: f64,
    pub closed_count: u64,
    pub tp_count: u64,
    pub sl_count: u64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceManualOriginal {
    pub version: u16,
    pub kernel: String,
    pub snapshot_hash: String,
    pub captured_at: String,
    pub observation_cutoff: i64,
    pub from_unix: i64,
    pub to_unix: i64,
    pub tp_pct: f64,
    pub sl_pct: f64,
    pub minutes: Vec<ResistanceOriginalMinute>,
    pub model_daily: Vec<UtcDailyInput>,
}
impl ResistanceManualOriginal {
    pub fn retained_bytes(&self) -> usize {
        self.minutes
            .len()
            .saturating_mul(256)
            .saturating_add(self.model_daily.len().saturating_mul(256))
            .saturating_add(4096)
    }
    pub fn validate(&self, cell: &MatrixCell, max_bytes: usize) -> Result<()> {
        cap(
            "native_original_bytes",
            self.retained_bytes() as u128,
            max_bytes as u128,
        )?;
        if self.version != 1
            || self.kernel != RESISTANCE_MANUAL_ORIGINAL_KERNEL
            || self.snapshot_hash.is_empty()
            || self.snapshot_hash.len() > 256
            || self
                .captured_at
                .parse::<chrono::DateTime<chrono::Utc>>()
                .is_err()
            || self.from_unix < 0
            || self.from_unix >= self.to_unix
            || self.observation_cutoff < 0
            || self.observation_cutoff % 60 != 0
            || self.tp_pct != cell.tp_pct
            || self.sl_pct != cell.sl_pct
            || self.minutes.len() > 100_000
            || self.model_daily.len() > setups_domain::expectancy::EXPECTANCY_MAX_POINTS
        {
            return Err(request("invalid native manual original identity/limits"));
        }
        let (mut tp, mut sl, mut last) = (0u64, 0u64, None);
        for p in &self.minutes {
            let expected = p.tp_count as f64 * (self.tp_pct / self.sl_pct) - p.sl_count as f64;
            if p.signal_close_unix % 60 != 0
                || p.signal_close_unix < self.from_unix
                || p.signal_close_unix >= self.to_unix
                || p.signal_close_unix > self.observation_cutoff
                || last.is_some_and(|at| at >= p.signal_close_unix)
                || p.closed_count == 0
                || p.tp_count.checked_add(p.sl_count) != Some(p.closed_count)
                || !p.sum_r.is_finite()
                || (p.sum_r - expected).abs()
                    > 1e-10 * (expected.abs() + 2.0 * p.sl_count as f64).max(1.0)
            {
                return Err(request("native original minute conservation/scope"));
            }
            tp = tp
                .checked_add(p.tp_count)
                .ok_or_else(|| request("native original count overflow"))?;
            sl = sl
                .checked_add(p.sl_count)
                .ok_or_else(|| request("native original count overflow"))?;
            last = Some(p.signal_close_unix);
        }
        if tp != cell.tp_count as u64
            || sl != cell.sl_count as u64
            || tp.checked_add(sl) != Some(cell.closed_count as u64)
        {
            return Err(request("native original differs from winning cell"));
        }
        let mut counted = BTreeMap::<i64, (u64, u64)>::new();
        for p in &self.minutes {
            let day = counted
                .entry(p.signal_close_unix.div_euclid(86400) * 86400)
                .or_default();
            day.0 += p.tp_count;
            day.1 += p.sl_count;
        }
        let mut previous = None;
        for d in &self.model_daily {
            let (tp, sl) = counted.remove(&d.day_start_unix).unwrap_or_default();
            let expected = (tp + sl > 0)
                .then(|| (tp as f64 * (self.tp_pct / self.sl_pct) - sl as f64) / (tp + sl) as f64);
            if d.day_start_unix % 86400 != 0
                || previous.is_some_and(|at| at >= d.day_start_unix)
                || d.day_start_unix < self.from_unix.div_euclid(86400) * 86400
                || d.day_start_unix >= self.to_unix
                || d.row_count < tp + sl
                || d.row_count == 0
                || (d.tp_count, d.sl_count) != (tp, sl)
                || d.mean_r.is_some() != expected.is_some()
                || d.mean_r.zip(expected).is_some_and(|(a, b)| {
                    !a.is_finite() || (a - b).abs() > 1e-10 * b.abs().max(1.0)
                })
            {
                return Err(request("native original daily conservation/weights"));
            }
            previous = Some(d.day_start_unix);
        }
        if !counted.is_empty() {
            return Err(request("native original daily coverage missing"));
        }
        Ok(())
    }
}

pub(super) struct Capture {
    ledger: ResistanceManualOriginal,
    minutes: BTreeMap<i64, ResistanceOriginalMinute>,
    days: BTreeMap<i64, (UtcDailyInput, f64)>,
    capacity: usize,
    max_bytes: usize,
}
impl Capture {
    fn budget(&self, extra: usize) -> Result<()> {
        cap(
            "native_original_working_bytes",
            ((self.minutes.len() + self.days.len() + extra)
                .saturating_mul(512)
                .saturating_add(4096)) as u128,
            self.max_bytes as u128,
        )
    }
    pub(super) fn row(&mut self, signal: i64) -> Result<()> {
        let day = signal.div_euclid(86400) * 86400;
        if !self.days.contains_key(&day) {
            self.budget(1)?;
            cap(
                "native_original_days",
                (self.days.len() + 1) as u128,
                setups_domain::expectancy::EXPECTANCY_MAX_POINTS as u128,
            )?;
        }
        let d = &mut self
            .days
            .entry(day)
            .or_insert((
                UtcDailyInput {
                    day_start_unix: day,
                    row_count: 0,
                    tp_count: 0,
                    sl_count: 0,
                    mean_r: None,
                },
                0.0,
            ))
            .0;
        d.row_count = d
            .row_count
            .checked_add(1)
            .ok_or_else(|| request("native original row overflow"))?;
        Ok(())
    }
    pub(super) fn closed(&mut self, signal: i64, status: LimitStatus) -> Result<()> {
        if !self.minutes.contains_key(&signal) {
            self.budget(1)?;
            cap(
                "native_original_minutes",
                (self.minutes.len() + 1) as u128,
                self.capacity as u128,
            )?;
        }
        let p = self
            .minutes
            .entry(signal)
            .or_insert(ResistanceOriginalMinute {
                signal_close_unix: signal,
                sum_r: 0.0,
                closed_count: 0,
                tp_count: 0,
                sl_count: 0,
            });
        if status == LimitStatus::Tp {
            p.tp_count += 1;
        } else {
            p.sl_count += 1;
        }
        p.closed_count = p.tp_count + p.sl_count;
        p.sum_r += if status == LimitStatus::Tp {
            self.ledger.tp_pct / self.ledger.sl_pct
        } else {
            -1.0
        };
        let (d, sum) = self
            .days
            .get_mut(&(signal.div_euclid(86400) * 86400))
            .ok_or_else(|| request("native original outcome without row"))?;
        if status == LimitStatus::Tp {
            d.tp_count += 1;
        } else {
            d.sl_count += 1;
        }
        *sum += if status == LimitStatus::Tp {
            self.ledger.tp_pct / self.ledger.sl_pct
        } else {
            -1.0
        };
        d.mean_r = Some(*sum / (d.tp_count + d.sl_count) as f64);
        Ok(())
    }
}

/// Capture exactly one pair from a genuine already-materialized one-trial
/// result. The second single-cell analytics pass shares the original kernel;
/// its full cell must equal the original matrix before any ledger is returned.
#[allow(clippy::too_many_arguments)]
pub fn capture_resistance_manual_original(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    result: ResistanceResearchResult,
    pair: RobustCell,
) -> Result<ResistanceManualOriginal> {
    capture_resistance_original_with_budget(input, plan, options, spec, objective, limits,
        cancel, result, pair, limits.detector.max_output_bytes.min(limits.detector.max_working_bytes),
        SetupReservation::Manual, None)
        .map(|(original, _)| original)
}

// The common CLOSE kernel stays unchanged; Continuous supplies its own bounded
// sidecar/provenance, never inserts this internal Manual carrier into its winner.
#[allow(clippy::too_many_arguments)]
pub(in super::super) fn capture_resistance_original_with_budget(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    options: &ResistanceBatchOptions,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
    limits: &ResistanceResearchLimits,
    cancel: &CancelToken,
    result: ResistanceResearchResult,
    pair: RobustCell,
    max_bytes: usize,
    reservation: SetupReservation,
    accounting: Option<&mut OutputBudgetAccounting>,
) -> Result<(ResistanceManualOriginal, ResistanceResearchProgress)> {
    if result.scores.len() != 1 || result.detector.candidates.len() != 1 {
        return Err(request(
            "manual original capture requires one native candidate",
        ));
    }
    let expected = result.scores[0]
        .matrix
        .iter()
        .find(|c| c.tp_pct == pair.tp_pct && c.sl_pct == pair.sl_pct)
        .ok_or_else(|| request("native original pair outside matrix"))?
        .clone();
    let mut capture = Capture {
        ledger: ResistanceManualOriginal {
            version: 1,
            kernel: RESISTANCE_MANUAL_ORIGINAL_KERNEL.into(),
            snapshot_hash: input.snapshot_hash.clone(),
            captured_at: input.captured_at.clone(),
            observation_cutoff: objective
                .observation_cutoff
                .ok_or_else(|| request("manual original cutoff required"))?,
            from_unix: options.from_unix,
            to_unix: options.to_unix,
            tp_pct: pair.tp_pct,
            sl_pct: pair.sl_pct,
            minutes: Vec::new(),
            model_daily: Vec::new(),
        },
        minutes: BTreeMap::new(),
        days: BTreeMap::new(),
        capacity: limits.detector.max_setups.min(100_000),
        max_bytes: max_bytes.min(limits.detector.max_output_bytes)
            .min(limits.detector.max_working_bytes),
    };
    let candidate = &result.detector.candidates[0];
    let candidates = [ResistanceBatchCandidate {
        id: candidate.id.clone(),
        params: candidate.params.clone(),
    }];
    let mut selected = spec.clone();
    selected.tp_levels = vec![pair.tp_pct];
    selected.sl_levels = vec![pair.sl_pct];
    let mut remaining = *limits;
    remaining.max_matrix_updates = remaining
        .max_matrix_updates
        .saturating_sub(result.progress.matrix_updates);
    remaining.max_reserved_candle_visits = remaining
        .max_reserved_candle_visits
        .saturating_sub(result.progress.reserved_candle_visits);
    remaining.max_forecast_work = remaining
        .max_forecast_work
        .saturating_sub(result.progress.reserved_forecast_work);
    remaining.detector.max_working_bytes = remaining
        .detector
        .max_working_bytes
        .saturating_sub(capture.max_bytes);
    let repeated = evaluate_research_with_output_budget_impl(
        input,
        plan,
        &candidates,
        options,
        &selected,
        objective,
        &remaining,
        cancel,
        None,
        Some(result.detector),
        Some(&mut capture),
        reservation,
        accounting,
        &mut |_| {},
    )?;
    if repeated.scores[0].matrix[0] != expected {
        return Err(request(
            "native original capture changed winning kernel result",
        ));
    }
    capture.ledger.minutes = capture.minutes.into_values().collect();
    capture.ledger.model_daily = capture.days.into_values().map(|(day, _)| day).collect();
    capture.ledger.validate(&expected, capture.max_bytes)?;
    Ok((capture.ledger, repeated.progress))
}
