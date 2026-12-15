use super::*;
use setups_analytics::OhlcCandle;
use setups_detector::triangles::TriangleDetector;
use setups_domain::{
    RecommendationDirection,
    triangles::{TRIANGLES_IDENTITY, TrianglesParams},
};
use setups_indicators::{Fixed, TriangleBar, TriangleTouch};

use std::collections::BTreeMap;

/// A borrowed guarded prefix. Only the outcome window gets an analytics projection.
pub struct TrianglePrefix<I> {
    pub captured_at: String,
    pub epoch: String,
    pub revision: String,
    pub instrument_id: i64,
    pub canonical_start: i64,
    pub cutoff: i64,
    pub retained_bytes: usize,
    pub minutes: I,
}

pub fn evaluate_triangle_candidate<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits,
    cancel: &CancelToken,
) -> Result<Option<CandidateEvaluation>, StudyError> {
    if cancel.is_cancelled() {
        return Ok(None);
    }
    if spec.algorithm_id != TRIANGLES_IDENTITY.algorithm_id
        || spec.algorithm_version != TRIANGLES_IDENTITY.version
        || !spec.algorithm_search.is_empty()
        || !spec.analytics_search.is_empty()
    {
        return Err(invalid("expected one fixed triangles@1 candidate"));
    }
    validation::validate_study_coordinates(spec, false)?;
    let passes = std::sync::atomic::AtomicUsize::new(0);
    let control = Control {
        cancel,
        deadline: Instant::now() + std::time::Duration::from_secs(spec.max_seconds),
        detector_passes: &passes,
    };
    let candidate = StudyCandidate {
        params: spec.algorithm_params.clone(),
        analytics: spec.analytics_params.clone(),
    };
    with_input(
        spec,
        catalog,
        prefixes,
        limits,
        || control.stopped(),
        |input, working, bindings| {
            let mut available = limits.clone();
            available.max_working_bytes -= working;
            Ok(
                evaluate(spec, input, bindings, &[&candidate], &available, &control, None)?
                    .pop()
                    .flatten(),
            )
        },
    )
}

pub(crate) type ExactGroup<'a> = dyn Fn(
        &[&StudyCandidate],
        &StudyLimits,
        &Control<'_>,
        Option<&mut crate::continuous::SelectedMinuteCapture>,
    ) -> Result<Vec<Option<CandidateEvaluation>>, StudyError>
    + Sync
    + 'a;

pub fn search_triangles<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits,
    cancel: &CancelToken,
    progress: impl FnMut(StudyUpdate),
) -> Result<Option<StudyOutcome>, StudyError> {
    let pause = CancelToken::new();
    let control = ManualSearchControl { cancel, pause: &pause, remaining_budget: std::time::Duration::from_secs(spec.max_seconds), resume_checkpoint: None, max_checkpoint_bytes: 0 };
    match search_inner(spec,catalog,prefixes,limits,control,progress,None,None)? {
        Some(ManualSearchExit::Completed { outcome, .. }) => Ok(Some(outcome)),
        Some(ManualSearchExit::Suspended(_)) => Err(StudyError::Execution("unexpected triangle suspension".into())),
        None => Ok(None),
    }
}

pub fn search_triangles_resumable<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, control: ManualSearchControl<'_>, progress: impl FnMut(StudyUpdate),
    mut checkpoint: impl FnMut(&ManualCheckpointInfo,&[u8])->Result<CheckpointAction,StudyError>,
) -> Result<Option<ManualSearchExit>, StudyError> {
    search_inner(spec,catalog,prefixes,limits,control,progress,Some(&mut checkpoint),None)
}

pub fn search_triangles_budgeted<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, control: ManualSearchControl<'_>, progress: impl FnMut(StudyUpdate),
    mut checkpoint: impl FnMut(&ManualCheckpointInfo,&[u8])->Result<CheckpointAction,StudyError>,
    packet: &crate::search::PacketAdmission<'_>,
) -> Result<Option<ManualSearchExit>, StudyError> {
    search_inner(spec,catalog,prefixes,limits,control,progress,Some(&mut checkpoint),Some(packet))
}

fn search_inner<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, manual: ManualSearchControl<'_>, progress: impl FnMut(StudyUpdate),
    checkpoint: Option<&mut crate::search::CheckpointCallback<'_>>,
    packet: Option<&crate::search::PacketAdmission<'_>>,
) -> Result<Option<ManualSearchExit>, StudyError> {
    let start = Instant::now();
    validation::validate_study_coordinates(spec, false)?;
    if manual.remaining_budget > std::time::Duration::from_secs(spec.max_seconds) {return Err(invalid("invalid remaining budget"));}
    for (key, values) in &spec.analytics_search {
        if values.is_empty() || values.len() > 4096 {
            return Err(invalid("invalid analytics domain size"));
        }
        for value in values {
            validation::analytics_with_value(&mut spec.analytics_params.clone(), key, value)?;
        }
    }
    let passes = std::sync::atomic::AtomicUsize::new(0);
    let control = Control {
        cancel:manual.cancel,
        deadline: start + manual.remaining_budget,
        detector_passes: &passes,
    };
    with_input(
        spec,
        catalog,
        prefixes,
        limits,
        || control.stopped(),
        |input, working, bindings| {
            let mut available = limits.clone();
            available.max_working_bytes -= working;
            crate::search::run_triangles(
                spec,
                input,
                &available,
                manual,
                checkpoint,
                packet,
                progress,
                start,
                &|group, limits, control, minutes| evaluate(spec, input, bindings, group, limits, control, minutes),
            )
            .map(Some)
        },
    )
}

/// Stop validates the same frozen projection and effective memory limit as resume.
/// This is settlement, not another timed search or detector pass.
pub fn export_triangle_partial<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, checkpoint: &[u8], max_bytes: usize, shutdown: impl Fn() -> bool,
) -> Result<Option<ManualSearchExit>, StudyError> {
    validation::validate_study_coordinates(spec, false)?;
    with_input(spec, catalog, prefixes, limits, shutdown, |input, working, _| {
        let mut available = limits.clone();
        available.max_working_bytes -= working;
        crate::search::triangle_partial(spec, input, &available, checkpoint, max_bytes).map(Some)
    })
}

type Bindings<'a, I> = BTreeMap<(&'a str, &'a str, &'a str), Option<&'a TrianglePrefix<I>>>;

fn key(i: &StudyInstrument) -> (&str, &str, &str) {
    (&i.exchange, &i.category, &i.symbol)
}

fn with_input<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone, R>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits,
    stopped: impl Fn() -> bool,
    run: impl FnOnce(&StudyInput, usize, &Bindings<'_, I>) -> Result<Option<R>, StudyError>,
) -> Result<Option<R>, StudyError> {
    let bounds = validation::input_bounds_with_warmup(spec, 0)?;
    let mismatch =
        || StudyError::InvalidInput("ambiguous or incomplete triangle instrument scope".into());
    if prefixes.len() != spec.instruments.len() {
        return Err(mismatch());
    }
    // Both indexes only cover the requested scope, never the entire market catalog.
    let mut working =
        prefixes.len() * (size_of::<TrianglePrefix<I>>() * 2 + size_of::<InstrumentInput>() + 1024);
    limit("candidate_working_bytes", working, limits.max_working_bytes)?;
    let mut by_id = BTreeMap::new();
    let mut retained = 0usize;
    let mut common_cutoff = None;
    for prefix in prefixes {
        if stopped() {
            return Ok(None);
        }
        retained = retained.saturating_add(prefix.retained_bytes);
        limit("snapshot_bytes", retained, limits.max_snapshot_bytes)?;
        if !(1..=i64::from(i32::MAX)).contains(&prefix.instrument_id)
            || prefix.canonical_start < 0
            || prefix.canonical_start % 60 != 0
            || prefix.cutoff % 60 != 0
            || prefix.canonical_start >= prefix.cutoff
            || prefix.cutoff < bounds.detector_to_unix
            || common_cutoff
                .replace(prefix.cutoff)
                .is_some_and(|old| old != prefix.cutoff)
            || by_id.insert(prefix.instrument_id, prefix).is_some()
        {
            return Err(mismatch());
        }
    }
    let mut bindings = BTreeMap::new();
    for i in &spec.instruments {
        bindings.insert(key(i), None);
    }
    for (id, exchange, category, symbol) in catalog {
        if stopped() {
            return Ok(None);
        }
        let prefix = by_id.get(&id);
        match (bindings.get_mut(&(exchange, category, symbol)), prefix) {
            (Some(slot), Some(prefix)) if slot.is_none() => *slot = Some(prefix),
            (None, None) => (),
            _ => return Err(mismatch()),
        }
    }
    let mut used = BTreeSet::new();
    for binding in bindings.values() {
        if !used.insert(binding.ok_or_else(mismatch)?.instrument_id) {
            return Err(mismatch());
        }
    }
    let mut hash = TriangleInputHash::new(spec)?;
    let captured_at = by_id.values().map(|p|&p.captured_at).max().ok_or_else(mismatch)?.clone();
    let mut instruments = Vec::with_capacity(spec.instruments.len());
    for instrument in &spec.instruments {
        let prefix = bindings[&key(instrument)].ok_or_else(mismatch)?;
        let canonical_start = prefix.canonical_start;
        let cutoff = prefix.cutoff;
        let end = cutoff.min(bounds.candles_to_unix);
        hash.source(prefix);
        let mut candles = Vec::new();
        let mut next = canonical_start;
        for (at, row) in prefix.minutes.clone().take_while(|(at, _)| *at < cutoff) {
            if stopped() {
                return Ok(None);
            }
            if at != next {
                return Err(StudyError::InvalidInput(
                    "noncontiguous exact minutes".into(),
                ));
            }
            next += 60;
            hash.minute(at,row);
            if at < bounds.candles_from_unix || at >= end {
                continue;
            }
            if let Some(row) = row {
                if candles.len() == candles.capacity() {
                    let more = candles.len().max(16).min(((end - at) / 60) as usize);
                    limit(
                        "candidate_working_bytes",
                        working
                            + (candles.capacity() + candles.len() + more) * size_of::<OhlcCandle>(),
                        limits.max_working_bytes,
                    )?;
                    candles.try_reserve_exact(more).map_err(|_| {
                        StudyError::Execution("triangle outcome allocation failed".into())
                    })?;
                }
                // Match the existing decimal-string -> f64 analytics boundary only.
                let price = |v: Fixed| v.to_string().parse::<f64>().expect("fixed decimal");
                candles.push(OhlcCandle {
                    open_time_unix: at,
                    open: price(row.open),
                    high: price(row.high),
                    low: price(row.low),
                    close: price(row.close),
                });
            }
        }
        if next < cutoff {
            return Err(StudyError::InvalidInput("incomplete exact minutes".into()));
        }
        working += candles.capacity() * size_of::<OhlcCandle>();
        instruments.push(InstrumentInput {
            instrument: instrument.clone(),
            detector_bars: vec![],
            candles,
        });
    }
    let input = StudyInput {
        instruments,
        snapshot_hash: hash.finish().0,
        captured_at,
    };
    limit("candidate_working_bytes", working, limits.max_working_bytes)?;
    run(&input, working, &bindings)
}

use sha2::{Digest,Sha256};

pub struct TriangleInputHash {
    hash: Sha256, from:i64, end:i64, observed:Option<i64>, fallback:i64,
}
impl TriangleInputHash {
    pub fn new(spec:&StudyRequest)->Result<Self,StudyError>{
        let bounds=validation::input_bounds_with_warmup(spec,0)?;
        let mut hash=Sha256::new();
        hash.update(b"triangles@1/exact-v2");
        Ok(Self{hash,from:bounds.candles_from_unix,end:bounds.candles_to_unix,observed:None,fallback:spec.to_unix})
    }
    pub fn source<I>(&mut self,prefix:&TrianglePrefix<I>){
        self.hash.update(prefix.instrument_id.to_le_bytes());
        for field in [&prefix.captured_at,&prefix.epoch,&prefix.revision] {
            self.hash.update((field.len() as u64).to_le_bytes());
            self.hash.update(field.as_bytes());
        }
        self.hash.update(prefix.cutoff.to_le_bytes());
        self.hash.update(prefix.canonical_start.to_le_bytes());
        self.hash.update(prefix.cutoff.min(self.end).to_le_bytes());
    }
    pub fn minute(&mut self,at:i64,row:Option<ExactOhlcv>){
        self.hash.update([u8::from(row.is_some())]);
        if let Some(bar)=row {
            self.hash.update(at.to_le_bytes());
            for v in [bar.open,bar.high,bar.low,bar.close,bar.volume] {self.hash.update(v.units().to_le_bytes());}
            if at>=self.from && at<self.end {self.observed=Some(self.observed.map_or(at+60,|v|v.max(at+60)));}
        }
    }
    pub fn finish(self)->(String,i64){(format!("{:x}",self.hash.finalize()),self.observed.unwrap_or(self.fallback).min(self.end))}
}

fn evaluate<I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest,
    input: &StudyInput,
    bindings: &Bindings<'_, I>,
    candidates: &[&StudyCandidate],
    limits: &StudyLimits,
    control: &Control<'_>,
    minutes: Option<&mut crate::continuous::SelectedMinuteCapture>,
) -> Result<Vec<Option<CandidateEvaluation>>, StudyError> {
    let bounds = validation::input_bounds_with_warmup(spec, 0)?;
    let params: TrianglesParams = serde_json::from_value(serde_json::json!(candidates[0].params))
        .map_err(|e| invalid(e.to_string()))?;
    let p = &params.indicator;
    let detector_bytes = p.timeframes.len()
        * (4096
            + 2 * (p.max_bars + p.max_pole_bars) * size_of::<TriangleBar>()
            + (2 * p.max_bars + 4 * 512) * size_of::<TriangleTouch>());
    evaluate_event_group(
        spec,
        input,
        candidates,
        limits,
        control,
        minutes,
        detector_bytes,
        |data, summary, emit| {
            let prefix = bindings[&key(&data.instrument)].expect("validated triangle binding");
            let mut detector = TriangleDetector::new(params.clone(), prefix.canonical_start)
                .map_err(|e| StudyError::Detector(e.to_string()))?;
            for (at, row) in prefix
                .minutes
                .clone()
                .take_while(|(at, _)| *at < bounds.detector_to_unix)
            {
                if control.stopped() {
                    return Ok(false);
                }
                let signals = detector
                    .step(at, row.map(Into::into))
                    .map_err(|e| StudyError::Detector(e.to_string()))?;
                if at < bounds.candles_from_unix {
                    summary.warmup_minutes += 1;
                    continue;
                }
                if row.is_some() {
                    summary.evaluated_minutes += 1;
                }
                for signal in signals {
                    if matches!(
                        (spec.direction, signal.direction),
                        (TradeDirection::Long, RecommendationDirection::Long)
                            | (TradeDirection::Short, RecommendationDirection::Short)
                    ) {
                        emit(DetectorEvent {
                            open_time_unix: signal.open_time_unix,
                            close_time_unix: signal.close_time_unix,
                            close_price: signal.close_price.to_string(),
                        })?;
                    }
                }
            }
            Ok(!control.stopped())
        },
        #[cfg(test)]
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn triangle_candidate_simultaneous_events_use_common_clustering_and_shift() {
        let mut spec: StudyRequest = serde_json::from_value(json!({
            "algorithmId":"triangles","algorithmVersion":"1","algorithmParams":{},
            "analyticsParams":AnalyticsParams::default(),"fromUnix":720,"toUnix":780,
            "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
            "direction":"long","horizonMinutes":1,"tpLevels":[5],"slLevels":[5],
            "minClosedPerCell":1,"minSetupsPerDay":0,"seed":1
        }))
        .unwrap();
        spec.analytics_params.time_shift_minutes = 1;
        spec.analytics_params.price_change_pct = Some(2.);
        let input = StudyInput {
            instruments: vec![InstrumentInput {
                instrument: spec.instruments[0].clone(),
                detector_bars: vec![],
                candles: vec![
                    OhlcCandle {
                        open_time_unix: 720,
                        open: 110.,
                        high: 110.,
                        low: 110.,
                        close: 110.,
                    },
                    OhlcCandle {
                        open_time_unix: 780,
                        open: 110.,
                        high: 120.,
                        low: 110.,
                        close: 110.,
                    },
                ],
            }],
            snapshot_hash: String::new(),
            captured_at: String::new(),
        };
        let token = CancelToken::new();
        let passes = std::sync::atomic::AtomicUsize::new(0);
        let control = Control {
            cancel: &token,
            deadline: Instant::now() + std::time::Duration::from_secs(5),
            detector_passes: &passes,
        };
        for clustered in [false, true] {
            spec.analytics_params.cluster_enabled = clustered;
            let candidate = StudyCandidate {
                params: spec.algorithm_params.clone(),
                analytics: spec.analytics_params.clone(),
            };
            let result = evaluate_event_group(
                &spec,
                &input,
                &[&candidate],
                &StudyLimits::default(),
                &control,
                None,
                0,
                |_, _, emit| {
                    // Distinct prices make the stable first-on-tie choice observable.
                    for price in ["120", "110"] {
                        emit(DetectorEvent {
                            open_time_unix: 660,
                            close_time_unix: 720,
                            close_price: price.into(),
                        })?;
                    }
                    Ok(true)
                },
                None,
            )
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
            assert_eq!(result.summary.setup_count, 2);
            assert_eq!(
                result.matrix[0].price_change_filtered_count,
                usize::from(!clustered)
            );
            assert_eq!(result.matrix[0].tp_count, 1);
            assert_eq!(result.summary.score, Some(1.));
        }
    }
}
