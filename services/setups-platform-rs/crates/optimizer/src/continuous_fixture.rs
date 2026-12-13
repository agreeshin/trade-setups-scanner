//! Replay and optimizer tests for the bounded close/turnover fixture. No HTTP
//! or live authority, and no use of the legacy Spike wire decoder.
use super::*;
use serde_json::{Value, json};
use setups_detector::replay_test_support::{CONTINUOUS_FIXTURE, replay_module};

const EVENT_BYTES: usize = 4096;

/// Explicit test-fixture search; not reachable from the scheduler or HTTP.
pub fn search_resumable(
    spec: &StudyRequest,
    input: &StudyInput,
    context: ContinuousContext,
    limits: &StudyLimits,
    control: ContinuousSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
) -> Result<ContinuousSearchExit, StudyError> {
    crate::search::search_fixture_resumable(spec, input, context, limits, control, progress, checkpoint)
}

fn validate_identity(spec: &StudyRequest) -> Result<(), StudyError> {
    replay_module(&spec.algorithm_id, &spec.algorithm_version)
        .filter(|module| std::ptr::eq(*module, &CONTINUOUS_FIXTURE))
        .ok_or_else(|| invalid("continuous fixture version unavailable"))?;
    Ok(())
}

pub(crate) fn candidate_warmup(params: &Value) -> Result<i64, StudyError> {
    (CONTINUOUS_FIXTURE.warmup_minutes)(params).map_err(invalid)
}

fn fixture_start(spec: &StudyRequest, analytics: &AnalyticsParams, warmup: i64) -> i64 {
    // This detector has no cooldown; cluster prehistory is a platform concern.
    let prehistory = if analytics.cluster_enabled { analytics.cluster_gap_minutes } else { 0 };
    first_signal_open(spec) - (warmup + prehistory) * 60
}

pub struct SavedFixture<'a> {
    spec: &'a StudyRequest,
    winner: &'a StudyBest,
    candidate: StudyCandidate,
    context: ContinuousContext,
    params: Value,
    warmup: u64,
    start: i64,
    end: i64,
}

impl<'a> SavedFixture<'a> {
    pub fn prepare(spec: &'a StudyRequest, winner: &'a StudyBest, context: ContinuousContext) -> Result<Self, StudyError> {
        validate_identity(spec)?;
        crate::validation::validate_study_coordinates(spec, true)?;
        validate_continuous_context(spec, context)?;
        if !spec.analytics_search.is_empty()
            || winner.analytics.horizon_minutes != spec.horizon_minutes
            || winner.analytics.setup_maturity != spec.analytics_params.cluster_enabled.then_some(spec.setup_maturity)
            || winner.analytics.cluster_gap_minutes != spec.analytics_params.cluster_enabled.then_some(spec.analytics_params.cluster_gap_minutes)
            || winner.forecast != spec.forecast
            || winner.trend_mode != spec.trend_mode
            || winner.observation_cutoff.is_some_and(|close| close != context.observation_cutoff)
            || (spec.forecast.is_some() && winner.observation_cutoff.is_none())
        {
            return Err(invalid("fixture requires fixed saved study coordinates"));
        }
        let analytics = AnalyticsParams {
            cluster_enabled: winner.analytics.cluster_enabled,
            cluster_gap_minutes: winner.analytics.cluster_gap_minutes.unwrap_or(spec.analytics_params.cluster_gap_minutes),
            time_shift_minutes: winner.analytics.time_shift_minutes,
            price_change_pct: winner.analytics.price_change_pct,
        };
        validate_analytics(&analytics)?;
        if analytics != spec.analytics_params {
            return Err(invalid("fixture winner analytics mismatch"));
        }
        let params = json!(winner.params);
        let warmup = candidate_warmup(&params)? as u64;
        if !spec.algorithm_search.is_empty() {
            let domain = history_domain(spec)?;
            let mut candidate = spec.algorithm_params.clone();
            let mut allowed = candidate == winner.params;
            for history in domain {
                candidate.insert("history".into(), history.clone());
                allowed |= candidate == winner.params;
            }
            if !allowed {
                return Err(invalid("fixture winner outside search domain"));
            }
        }
        let start = fixture_start(spec, &analytics, warmup as i64);
        let end = detector_export_to_open(spec, context);
        if start < 0 || start >= end {
            return Err(invalid("fixture frozen prefix is empty or out of range"));
        }
        Ok(Self { spec, winner, context, params, warmup, start, end,
            candidate: StudyCandidate { params: winner.params.clone(), analytics } })
    }

    pub fn params(&self) -> &Value { &self.params }

    /// Evaluate only the numerical gate for the already checked replay result.
    pub fn evaluate_gate(&self, result: &ContinuousEvaluation, minimum_mean_r: f64) -> Result<Option<RobustCell>, StudyError> {
        super::evaluate_gate(self.spec, result, minimum_mean_r)
    }

    pub fn recommend(
        &self,
        result: &ContinuousEvaluation,
        minimum_mean_r: f64,
    ) -> Result<Option<AdaptiveRecommendationSnapshot>, StudyError> {
        if result.evaluation.matrix != self.winner.matrix || result.evaluation.summary != self.winner.support {
            return Err(StudyError::InvalidInput("fixture evaluation differs from saved winner".into()));
        }
        Ok(self.evaluate_gate(result, minimum_mean_r)?.map(|cell| {
            super::recommendation_snapshot(self.spec, &self.candidate.analytics, cell, &self.winner.provenance, self.context)
        }))
    }

    fn validate_frozen(&self, input: &StudyInput, limits: &StudyLimits, cancel: &CancelToken) -> Result<bool, StudyError> {
        let provenance = &self.winner.provenance;
        if provenance.snapshot_hash != input.snapshot_hash || provenance.captured_at != input.captured_at
            || provenance.seed != self.spec.seed || provenance.optimizer_version != CONTINUOUS_OPTIMIZER_VERSION {
            return Err(invalid("fixture winner differs from frozen provenance"));
        }
        Ok(validate_input(self.spec, input, limits, cancel)?.is_some()
            && validate_frozen_cutoff(input, self.context, cancel)?)
    }

    pub fn prefix(&self, input: &StudyInput, cancel: &CancelToken) -> Result<Option<ContinuousFrozenPrefix>, StudyError> {
        let mut instruments = Vec::with_capacity(self.spec.instruments.len());
        for id in &self.spec.instruments {
            if cancel.is_cancelled() { return Ok(None); }
            let data = input.instruments.iter().find(|raw| &raw.instrument == id)
                .ok_or_else(|| invalid("fixture prefix scope mismatch"))?;
            let digest = detector_prefix_fingerprint(&data.detector_bars, self.start, self.end)?;
            if digest.bar_count < self.warmup {
                return Err(invalid("fixture frozen prefix shorter than warmup"));
            }
            instruments.push(ContinuousInstrumentPrefix { instrument: id.clone(), bar_count: digest.bar_count, sha256: digest.sha256 });
        }
        Ok(Some(ContinuousFrozenPrefix { version: 1, from_open_unix: self.start, to_open_unix: self.end, instruments }))
    }

    pub fn materialize(&self, input: &StudyInput, limits: &StudyLimits, cancel: &CancelToken, deadline: Instant) -> Result<Option<ContinuousReplay<Value>>, StudyError> {
        let passes = AtomicUsize::new(0);
        let control = Control { cancel, deadline, detector_passes: &passes };
        if control.stopped() || !self.validate_frozen(input, limits, cancel)? { return Ok(None); }
        materialize(self.spec, input, &self.candidate, self.context, limits, &control, &self.params, self.start)
    }

    pub fn evaluate(&self, input: &StudyInput, replay: &ContinuousReplay<Value>, limits: &StudyLimits,
        cancel: &CancelToken, deadline: Instant, capture: Option<ContinuousCaptureCell>,
    ) -> Result<Option<CapturedContinuousAnalysis>, StudyError> {
        let passes = AtomicUsize::new(0);
        let control = Control { cancel, deadline, detector_passes: &passes };
        if control.stopped() || !self.validate_frozen(input, limits, cancel)? { return Ok(None); }
        if replay.from_unix != self.spec.from_unix || replay.to_unix != self.spec.to_unix
            || replay.context != self.context || replay.params != self.candidate.params
            || replay.provenance != self.winner.provenance
            || replay.instruments.len() != self.spec.instruments.len() {
            return Err(invalid("fixture replay differs from saved winner"));
        }
        let mut total = 0usize;
        for (raw, expected) in replay.instruments.iter().zip(&self.spec.instruments) {
            if raw.instrument != *expected || raw.previous_raw_close_unix.is_some_and(|close|
                close <= self.start || close >= self.spec.from_unix || close % 60 != 0) {
                return Err(invalid("invalid fixture replay scope or causal seed"));
            }
            total = total.saturating_add(raw.setups.len());
            limit("setups_per_candidate", total, limits.max_setups_per_candidate)?;
            let mut last = raw.previous_raw_close_unix;
            for event in &raw.setups {
                if control.stopped() { return Ok(None); }
                let close = event_close(self.spec, &self.params, event)?;
                if close < replay.from_unix || close >= replay.to_unix || close > self.context.observation_cutoff
                    || last.is_some_and(|previous| close <= previous) {
                    return Err(invalid("invalid fixture replay event order or window"));
                }
                last = Some(close);
            }
            if last != raw.last_raw_close_unix { return Err(invalid("fixture replay last raw seed mismatch")); }
        }
        analyze_with_capture(self.spec, input, replay, &self.candidate, limits, &control, capture)
    }
}

fn event_close(spec: &StudyRequest, params: &Value, event: &Value) -> Result<i64, StudyError> {
        let close = event["closeTimeUnix"].as_i64().ok_or_else(|| invalid("missing fixture event close"))?;
        if event.as_object().is_none_or(|obj| obj.len() != 7)
            || event["algorithmId"] != spec.algorithm_id || event["algorithmVersion"] != spec.algorithm_version
            || event["eventKind"] != "fixture_threshold" || &event["params"] != params
            || event["closePrice"] != params["trigger"]["close"]
            || close % 60 != 0 || event["openTimeUnix"].as_i64().and_then(|open| open.checked_add(60)) != Some(close) {
            return Err(invalid("invalid fixture event identity, JSON or time"));
        }
        Ok(close)
}

#[allow(clippy::too_many_arguments)]
fn materialize(
    spec: &StudyRequest, input: &StudyInput, candidate: &StudyCandidate, context: ContinuousContext,
    limits: &StudyLimits, control: &Control<'_>, params: &Value, start: i64,
) -> Result<Option<ContinuousReplay<Value>>, StudyError> {
    let (factory, _) = CONTINUOUS_FIXTURE.prepare(params).map_err(invalid)?;
    let result = materialize_detector_pass(spec, input, candidate, context, limits, control,
        start, EVENT_BYTES, EVENT_BYTES,
        || {
            let mut detector = factory();
            Ok(move |bar: &DetectorBar| {
                let (status, event) = detector(bar);
                if let Some(event) = &event
                    && Some(event_close(spec, params, event)?) != bar.open_time_unix.checked_add(60) {
                    return Err(invalid("fixture event differs from consumed minute"));
                }
                Ok((status, event))
            })
        }, |event| event_close(spec, params, event), None)?;
    if control.stopped() { return Ok(None); }
    Ok(result)
}

pub(crate) fn analyze(
    spec: &StudyRequest, input: &StudyInput, replay: &ContinuousReplay<Value>, candidate: &StudyCandidate,
    limits: &StudyLimits, control: &Control<'_>,
) -> Result<Option<ContinuousEvaluation>, StudyError> {
    Ok(analyze_with_capture(spec, input, replay, candidate, limits, control, None)?
        .map(|captured| captured.evaluation))
}

fn analyze_with_capture(
    spec: &StudyRequest, input: &StudyInput, replay: &ContinuousReplay<Value>, candidate: &StudyCandidate,
    limits: &StudyLimits, control: &Control<'_>, capture: Option<ContinuousCaptureCell>,
) -> Result<Option<CapturedContinuousAnalysis>, StudyError> {
    analyze_projected(spec, input, replay, candidate, limits, control, capture, EVENT_BYTES,
        |id, event| Ok(AnalyticsSetup {
            exchange_code: id.exchange.clone(), category: id.category.clone(), symbol: id.symbol.clone(),
            open_time_unix: event["openTimeUnix"].as_i64().expect("validated fixture event"),
            close_time_unix: event["closeTimeUnix"].as_i64().expect("validated fixture event"),
            close_price: event["closePrice"].as_str().expect("validated fixture event").into(),
        }))
}

fn history_domain(spec: &StudyRequest) -> Result<&[Value], StudyError> {
    spec.algorithm_search.get("history")
        .filter(|domain| (1..=16).contains(&domain.len()) && spec.algorithm_search.len() == 1)
        .map(Vec::as_slice)
        .ok_or_else(|| invalid("fixture requires a bounded history domain"))
}

pub(crate) fn validate_search(spec: &StudyRequest, context: ContinuousContext, input: &StudyInput) -> Result<(), StudyError> {
    validate_identity(spec)?;
    crate::validation::validate_study_coordinates(spec, true)?;
    validate_continuous_context(spec, context)?;
    let domain = history_domain(spec)?;
    if !spec.analytics_search.is_empty() {
        return Err(invalid("fixture search requires fixed analytics"));
    }
    let mut params = json!(spec.algorithm_params);
    let mut max_warmup = candidate_warmup(&params)?;
    for history in domain {
        params["history"] = history.clone();
        max_warmup = max_warmup.max(candidate_warmup(&params)?);
    }
    let start = fixture_start(spec, &spec.analytics_params, max_warmup);
    if start < 0 || start >= detector_export_to_open(spec, context)
        || input.instruments.iter().any(|raw| raw.detector_bars.first().is_none_or(|bar| bar.open_time_unix > start)) {
        return Err(invalid("fixture snapshot does not contain the search envelope"));
    }
    Ok(())
}

pub(crate) fn search_materialize(
    spec: &StudyRequest, input: &StudyInput, candidate: &StudyCandidate, context: ContinuousContext,
    limits: &StudyLimits, control: &Control<'_>,
) -> Result<Option<ContinuousReplay<Value>>, StudyError> {
    let params = json!(candidate.params);
    let start = fixture_start(spec, &spec.analytics_params, candidate_warmup(&params)?);
    materialize(spec, input, candidate, context, limits, control, &params, start)
}
