use super::*;
use setups_analytics::OhlcCandle;
use setups_detector::triangles::{GeometryDetector, TriangleDetector, TriangleSetup};
use setups_domain::{
    RecommendationDirection,
    triangles::{DirectionalTrianglesParams, GeometryTrianglesParams, TRIANGLES_IDENTITY, TrianglesParams},
};
use setups_indicators::{Fixed, TriangleBar, TriangleTouch};

use std::collections::BTreeMap;

impl ExactOhlcv {
    /// Keep the decimal-string -> f64 boundary identical for research and actual outcomes.
    pub fn analytics_candle(self, open_time_unix: i64) -> OhlcCandle {
        let price = |v: Fixed| v.to_string().parse::<f64>().expect("fixed decimal");
        OhlcCandle { open_time_unix, open: price(self.open), high: price(self.high),
            low: price(self.low), close: price(self.close) }
    }
}

/// Signal input only. Supply complete groups in parameter order, including warmup
/// and explicit gaps. Outcome prices remain on the separate minute timeline.
pub fn replay_saved_triangle_groups<'a, const B: bool, G>(
    params: &setups_domain::triangles::VersionedTrianglesParams<B>,
    groups: impl IntoIterator<Item = (i64, G)>,
    closes: std::ops::Range<i64>,
    mut stopped: impl FnMut() -> bool,
    mut emit: impl FnMut(TriangleSetup) -> Result<(), StudyError>,
) -> Result<Option<i64>, StudyError>
where
    G: AsRef<[(&'a str, Option<TriangleBar>, Option<(i64, i64)>)]>,
{
    if closes.start < 0 || closes.is_empty() {
        return Err(StudyError::InvalidInput("invalid triangle close window".into()));
    }
    let mut detector = setups_detector::triangles::TriangleFrameDetector::new_versioned(params)
        .map_err(|e| StudyError::Detector(e.to_string()))?;
    let mut last = 0;
    let mut previous = None;
    // Continuous windows retain seconds; only the warmup anchor is minute-aligned.
    let frames = params.indicator_params().warmup_frames(closes.start / 60 * 60)
        .map_err(|e| StudyError::Detector(e.to_string()))?;
    let mut selected = Vec::with_capacity(frames.len());
    let mut seen = vec![false; frames.len()];
    for (close, group) in groups {
        if stopped() { return Err(StudyError::Execution("triangle replay cancelled".into())); }
        if close >= closes.end { break; }
        if close <= last || close % 60 != 0 || group.as_ref().is_empty() {
            return Err(StudyError::InvalidInput("invalid triangle close group".into()));
        }
        last = close;
        selected.clear();
        for (index, frame) in frames.iter().enumerate() {
            // The shared snapshot can start earlier for a longer candidate.
            if close <= frame.start_unix { continue; }
            let mut matching = group.as_ref().iter().filter(|bar| bar.0 == frame.timeframe);
            if let Some(bar) = matching.next() {
                if matching.next().is_some() { return Err(StudyError::InvalidInput("duplicate saved frame".into())); }
                selected.push(*bar);
                seen[index] = true;
            }
        }
        if selected.is_empty() { continue; }
        for signal in detector.step_group(close, &selected).map_err(|e| StudyError::Detector(e.to_string()))? {
            if close < closes.start { previous = Some(signal.close_time_unix); }
            else { emit(signal)?; }
        }
    }
    if seen.contains(&false) { return Err(StudyError::InvalidInput("missing candidate timeframe".into())); }
    Ok(previous)
}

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

#[derive(Debug, Default, PartialEq, Eq)]
pub struct TriangleReplayStats {
    pub warmup_minutes: u64,
    pub evaluated_minutes: u64,
}

/// Replay one guarded instrument. `closes` is a half-open range of signal closes;
/// the prefix's exclusive cutoff is measured in minute opens. Discard partial
/// output on error or cancellation (`Ok(None)`). Gaps must be explicit `None`s.
pub fn replay_triangle_prefix<I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    prefix: &TrianglePrefix<I>,
    params: &TrianglesParams,
    closes: std::ops::Range<i64>,
    stopped: impl FnMut() -> bool,
    emit: impl FnMut(TriangleSetup) -> Result<(), StudyError>,
) -> Result<Option<TriangleReplayStats>, StudyError> {
    replay(prefix, closes, stopped, emit, |start| TriangleDetector::new(params.clone(), start).map(ReplayDetector::V1), |_, _| {}, None)
}

/// Same close window and cancellation contract as `replay_triangle_prefix`.
pub fn replay_directional_triangle_prefix<const B: bool, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    prefix: &TrianglePrefix<I>,
    params: &DirectionalTrianglesParams<B>,
    closes: std::ops::Range<i64>,
    stopped: impl FnMut() -> bool,
    emit: impl FnMut(TriangleSetup) -> Result<(), StudyError>,
) -> Result<Option<TriangleReplayStats>, StudyError> {
    replay_directional_observed(prefix, params, closes, stopped, emit, |_, _| {})
}

pub fn replay_directional_observed<const B: bool, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    prefix: &TrianglePrefix<I>, params: &DirectionalTrianglesParams<B>, closes: std::ops::Range<i64>,
    stopped: impl FnMut() -> bool, emit: impl FnMut(TriangleSetup) -> Result<(), StudyError>,
    assessed: impl FnMut(i64, bool),
) -> Result<Option<TriangleReplayStats>, StudyError> {
    replay(prefix, closes, stopped, emit, |start| TriangleDetector::new_directional(params.clone(), start).map(ReplayDetector::V1), assessed, None)
}

pub enum GeometryReplay<'a> {
    Long(&'a GeometryTrianglesParams<true>),
    Short(&'a GeometryTrianglesParams<false>),
}

pub fn replay_geometry_observed<I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    prefix: &TrianglePrefix<I>, params: GeometryReplay<'_>, closes: std::ops::Range<i64>,
    stopped: impl FnMut() -> bool, emit: impl FnMut(TriangleSetup) -> Result<(), StudyError>,
    assessed: impl FnMut(i64, bool),
) -> Result<Option<TriangleReplayStats>, StudyError> {
    replay(prefix, closes, stopped, emit, |start| match params {
        GeometryReplay::Long(p) => GeometryDetector::new(p, start).map(ReplayDetector::Bull),
        GeometryReplay::Short(p) => GeometryDetector::new(p, start).map(ReplayDetector::Bear),
    }, assessed, None)
}

enum ReplayDetector {
    V1(TriangleDetector),
    Bull(GeometryDetector<true>),
    Bear(GeometryDetector<false>),
}

fn replay<I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    prefix: &TrianglePrefix<I>,
    closes: std::ops::Range<i64>,
    mut stopped: impl FnMut() -> bool,
    mut emit: impl FnMut(TriangleSetup) -> Result<(), StudyError>,
    detector: impl FnOnce(i64) -> Result<ReplayDetector, setups_indicators::Error>,
    mut assessed: impl FnMut(i64, bool),
    mut previous: Option<&mut Option<i64>>,
) -> Result<Option<TriangleReplayStats>, StudyError> {
    if stopped() { return Ok(None); }
    if closes.start < 0 || closes.is_empty() || (previous.is_none() && (closes.start % 60 != 0 || closes.end % 60 != 0))
        || prefix.canonical_start < 0 || prefix.canonical_start % 60 != 0
        || prefix.canonical_start >= prefix.cutoff || prefix.cutoff % 60 != 0
        || prefix.cutoff < closes.end - 60
    {
        return Err(StudyError::InvalidInput("invalid triangle replay bounds".into()));
    }
    let mut detector = detector(prefix.canonical_start)
        .map_err(|e| StudyError::Detector(e.to_string()))?;
    let mut stats = TriangleReplayStats::default();
    let mut minutes = prefix.minutes.clone();
    let mut next = prefix.canonical_start;
    while next < closes.end - 60 {
        if stopped() { return Ok(None); }
        let (at, row) = minutes.next()
            .ok_or_else(|| StudyError::InvalidInput("incomplete exact minutes".into()))?;
        let minute = row.map(Into::into);
        let signals = match &mut detector {
            ReplayDetector::V1(d) => d.step(at, minute),
            ReplayDetector::Bull(d) => d.step(at, minute),
            ReplayDetector::Bear(d) => d.step(at, minute),
        }.map_err(|e| StudyError::Detector(e.to_string()))?;
        next = at + 60;
        if at < closes.start - 60 {
            if let Some(seed) = previous.as_deref_mut() {
                for signal in signals { *seed = Some(signal.close_time_unix); }
            }
            stats.warmup_minutes += 1;
            continue;
        }
        stats.evaluated_minutes += u64::from(row.is_some());
        assessed(at, row.is_some());
        for signal in signals {
            if stopped() { return Ok(None); }
            emit(signal)?;
        }
    }
    Ok((!stopped()).then_some(stats))
}

enum DetectorParams {
    Legacy(TrianglesParams),
    Long(DirectionalTrianglesParams<true>),
    Short(DirectionalTrianglesParams<false>),
    Bull(GeometryTrianglesParams<true>),
    Bear(GeometryTrianglesParams<false>),
}

impl DetectorParams {
    fn start(&self, start: i64) -> Result<ReplayDetector, setups_indicators::Error> {
        match self {
            Self::Legacy(p) => TriangleDetector::new(p.clone(), start).map(ReplayDetector::V1),
            Self::Long(p) => TriangleDetector::new_directional(p.clone(), start).map(ReplayDetector::V1),
            Self::Short(p) => TriangleDetector::new_directional(p.clone(), start).map(ReplayDetector::V1),
            Self::Bull(p) => GeometryDetector::new(p, start).map(ReplayDetector::Bull),
            Self::Bear(p) => GeometryDetector::new(p, start).map(ReplayDetector::Bear),
        }
    }

    fn decode(spec: &StudyRequest, values: &ParamMap) -> Result<Self, StudyError> {
        let matches = |id: setups_domain::parameter_metadata::AlgorithmIdentity| {
            spec.algorithm_id == id.algorithm_id && spec.algorithm_version == id.version
        };
        let params = serde_json::json!(values);
        if matches(TRIANGLES_IDENTITY) {
            serde_json::from_value(params).map(Self::Legacy)
        } else if matches(DirectionalTrianglesParams::<true>::IDENTITY) && spec.direction == TradeDirection::Long {
            serde_json::from_value(params).map(Self::Long)
        } else if matches(DirectionalTrianglesParams::<false>::IDENTITY) && spec.direction == TradeDirection::Short {
            serde_json::from_value(params).map(Self::Short)
        } else if matches(GeometryTrianglesParams::<true>::IDENTITY) && spec.direction == TradeDirection::Long {
            serde_json::from_value(params).map(Self::Bull)
        } else if matches(GeometryTrianglesParams::<false>::IDENTITY) && spec.direction == TradeDirection::Short {
            serde_json::from_value(params).map(Self::Bear)
        } else {
            return Err(invalid("invalid triangle identity or direction"));
        }.map_err(|e| invalid(e.to_string()))
    }
}

pub fn evaluate_triangle_candidate<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits,
    cancel: &CancelToken,
) -> Result<Option<CandidateEvaluation>, StudyError> {
    evaluate_saved_triangle_candidate(spec, catalog, prefixes, limits, cancel, None)
}

/// Validated, caller-owned groups indexed by instrument; include explicit gaps.
pub type SavedTriangleGroups<'a> = BTreeMap<i64, &'a [(i64, &'a [(&'a str, Option<TriangleBar>, Option<(i64, i64)>)])]>;

pub fn evaluate_saved_triangle_candidate<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits,
    cancel: &CancelToken,
    saved: Option<&SavedTriangleGroups<'_>>,
) -> Result<Option<CandidateEvaluation>, StudyError> {
    if cancel.is_cancelled() {
        return Ok(None);
    }
    if !spec.algorithm_search.is_empty() || !spec.analytics_search.is_empty() {
        return Err(invalid("expected one fixed triangle candidate"));
    }
    validation::validate_study_coordinates(spec, false)?;
    let params = DetectorParams::decode(spec, &spec.algorithm_params)?;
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
        true,
        || control.stopped(),
        |input, working, bindings| {
            let mut available = limits.clone();
            available.max_working_bytes -= working;
            Ok(
                evaluate(spec, input, bindings, &[&candidate], &available, &control, None, &params, saved)?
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
    search_saved_triangles(spec, catalog, prefixes, limits, cancel, progress, None)
}

pub fn search_saved_triangles<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits,
    cancel: &CancelToken,
    progress: impl FnMut(StudyUpdate),
    saved: Option<&SavedTriangleGroups<'_>>,
) -> Result<Option<StudyOutcome>, StudyError> {
    let pause = CancelToken::new();
    let control = ManualSearchControl { cancel, pause: &pause, remaining_budget: std::time::Duration::from_secs(spec.max_seconds), resume_checkpoint: None, max_checkpoint_bytes: 0 };
    match search_inner(spec,catalog,prefixes,limits,control,progress,None,None,saved,None)? {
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
    search_inner(spec,catalog,prefixes,limits,control,progress,Some(&mut checkpoint),None,None,None)
}

pub fn search_triangles_budgeted<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, control: ManualSearchControl<'_>, progress: impl FnMut(StudyUpdate),
    mut checkpoint: impl FnMut(&ManualCheckpointInfo,&[u8])->Result<CheckpointAction,StudyError>,
    packet: &crate::search::PacketAdmission<'_>,
) -> Result<Option<ManualSearchExit>, StudyError> {
    search_inner(spec,catalog,prefixes,limits,control,progress,Some(&mut checkpoint),Some(packet),None,None)
}

pub fn search_bound_triangles<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest, catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>, limits: &StudyLimits,
    control: ManualSearchControl<'_>, progress: impl FnMut(StudyUpdate),
    mut checkpoint: impl FnMut(&ManualCheckpointInfo,&[u8])->Result<CheckpointAction,StudyError>,
    packet: &crate::search::PacketAdmission<'_>, bound: Option<(&SavedTriangleGroups<'_>, &str)>,
) -> Result<Option<ManualSearchExit>, StudyError> {
    let (saved, digest) = bound.unzip();
    search_inner(spec,catalog,prefixes,limits,control,progress,Some(&mut checkpoint),Some(packet),saved,digest)
}

fn search_inner<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, manual: ManualSearchControl<'_>, progress: impl FnMut(StudyUpdate),
    checkpoint: Option<&mut crate::search::CheckpointCallback<'_>>,
    packet: Option<&crate::search::PacketAdmission<'_>>,
    saved: Option<&SavedTriangleGroups<'_>>,
    digest: Option<&str>,
) -> Result<Option<ManualSearchExit>, StudyError> {
    let start = Instant::now();
    if spec.algorithm_id == TRIANGLES_IDENTITY.algorithm_id {
        if spec.algorithm_version != TRIANGLES_IDENTITY.version { return Err(invalid("expected triangles@1")); }
        validation::validate_study_coordinates(spec, false)?;
        for (key, values) in &spec.analytics_search {
            if values.is_empty() || values.len() > 4096 {
                return Err(invalid("invalid analytics domain size"));
            }
            for value in values {
                validation::analytics_with_value(&mut spec.analytics_params.clone(), key, value)?;
            }
        }
    } else {
        crate::search::validate_directional_search(spec)?;
    }
    if manual.remaining_budget > std::time::Duration::from_secs(spec.max_seconds) {return Err(invalid("invalid remaining budget"));}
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
        true,
        || control.stopped(),
        |input, working, bindings| {
            let mut available = limits.clone();
            available.max_working_bytes -= working;
            if let Some(hash) = digest { input.snapshot_hash = hash.to_owned(); }
            crate::search::run_triangles(
                spec,
                input,
                &available,
                manual,
                checkpoint,
                packet,
                progress,
                start,
                &|group, limits, control, minutes| {
                    let params = DetectorParams::decode(spec, &group[0].params)?;
                    evaluate(spec, input, bindings, group, limits, control, minutes, &params, saved)
                },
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
    export_bound_partial(spec,catalog,prefixes,limits,checkpoint,max_bytes,shutdown,None)
}

pub fn export_bound_partial<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest, catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, checkpoint: &[u8], max_bytes: usize, shutdown: impl Fn() -> bool, digest: Option<&str>,
) -> Result<Option<ManualSearchExit>, StudyError> {
    if spec.algorithm_id == TRIANGLES_IDENTITY.algorithm_id {
        if spec.algorithm_version != TRIANGLES_IDENTITY.version { return Err(invalid("expected triangles@1")); }
        validation::validate_study_coordinates(spec, false)?;
    } else {
        crate::search::validate_directional_search(spec)?;
    }
    with_input(spec, catalog, prefixes, limits, true, shutdown, |input, working, _| {
        let mut available = limits.clone();
        available.max_working_bytes -= working;
        if let Some(hash) = digest { input.snapshot_hash = hash.to_owned(); }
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
    manual: bool,
    stopped: impl Fn() -> bool,
    run: impl FnOnce(&mut StudyInput, usize, &Bindings<'_, I>) -> Result<Option<R>, StudyError>,
) -> Result<Option<R>, StudyError> {
    let bounds = validation::input_bounds_with_warmup(spec, 0)?;
    let mismatch =
        || StudyError::InvalidInput("ambiguous or incomplete triangle instrument scope".into());
    if prefixes.len() != spec.instruments.len() {
        return Err(mismatch());
    }
    // Both indexes only cover the requested scope, never the entire market catalog.
    let working =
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
            || prefix.canonical_start > prefix.cutoff
            || (prefix.canonical_start == prefix.cutoff
                && (!manual || prefix.cutoff <= 0 || prefix.minutes.clone().next().is_some()))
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
    let mut projection = 0usize;
    let mut shared = false;
    for instrument in &spec.instruments {
        let prefix = bindings[&key(instrument)].ok_or_else(mismatch)?;
        let canonical_start = prefix.canonical_start;
        let cutoff = prefix.cutoff;
        let end = cutoff.min(bounds.candles_to_unix);
        hash.source(prefix);
        let mut candles = Vec::new();
        let mut next = canonical_start;
        let mut minutes = prefix.minutes.clone();
        while next < cutoff {
            if stopped() {
                return Ok(None);
            }
            let (at, row) = minutes.next()
                .ok_or_else(|| StudyError::InvalidInput("incomplete exact minutes".into()))?;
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
                    // Preserve the effective limits pinned by existing checkpoints. Only
                    // a projection that could not previously fit moves to snapshot RAM.
                    let peak = projection.saturating_add((candles.capacity() + candles.len() + more) * size_of::<OhlcCandle>());
                    shared |= manual && working.saturating_add(peak) > limits.max_working_bytes;
                    if shared {
                        limit("snapshot_bytes", retained.saturating_add(peak), limits.max_snapshot_bytes)?;
                    } else {
                        limit("candidate_working_bytes", working.saturating_add(peak), limits.max_working_bytes)?;
                    }
                    candles.try_reserve_exact(more).map_err(|_| {
                        StudyError::Execution("triangle outcome allocation failed".into())
                    })?;
                }
                candles.push(row.analytics_candle(at));
            }
        }
        projection = projection.saturating_add(candles.capacity() * size_of::<OhlcCandle>());
        instruments.push(InstrumentInput {
            instrument: instrument.clone(),
            detector_bars: vec![],
            candles,
        });
    }
    let mut input = StudyInput {
        instruments,
        snapshot_hash: hash.finish().0,
        captured_at,
    };
    if shared {
        limit("snapshot_bytes", retained.saturating_add(projection), limits.max_snapshot_bytes)?;
    }
    let working = if shared { working } else { working.saturating_add(projection) };
    limit("candidate_working_bytes", working, limits.max_working_bytes)?;
    run(&mut input, working, &bindings)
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

#[allow(clippy::too_many_arguments)]
pub fn search_directional_continuous<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest, context: ContinuousContext,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, control: ContinuousSearchControl<'_>, deadline: Instant,
    checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
    packet: &crate::search::PacketAdmission<'_>,
) -> Result<Option<ContinuousSearchExit>, StudyError> {
    search_bound_continuous(spec,context,catalog,prefixes,limits,control,deadline,checkpoint,packet,None)
}

pub fn search_bound_continuous<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync>(
    spec: &StudyRequest, context: ContinuousContext,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, control: ContinuousSearchControl<'_>, deadline: Instant,
    mut checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
    packet: &crate::search::PacketAdmission<'_>,
    bound: Option<(&SavedTriangleGroups<'_>, &str)>,
) -> Result<Option<ContinuousSearchExit>, StudyError> {
    let start = Instant::now();
    let mut normalized = spec.clone();
    normalize_continuous_triangles(&mut normalized, context)?;
    if context.observation_cutoff != spec.to_unix / 60 * 60 {
        return Err(invalid("directional cutoff differs from actual start"));
    }
    // Even after expiry, reconstruct the projection to validate the saved input hash
    // and settle the last joined incumbent. run_engine admits no expired trials.
    let restoring = control.resume_checkpoint.is_some();
    let cancel = control.cancel;
    with_input(spec, catalog, prefixes, limits, false, || cancel.is_cancelled() || (!restoring && Instant::now() >= deadline),
        |input, working, bindings| {
            if bindings.values().any(|v| v.is_none_or(|p| p.cutoff != context.observation_cutoff)) {
                return Err(invalid("directional prefix cutoff mismatch"));
            }
            let mut available = limits.clone();
            available.max_working_bytes -= working;
            if let Some((_,digest)) = bound { input.snapshot_hash = digest.to_owned(); }
            crate::search::run_directional_continuous(spec, input, &available, control, context, start, deadline,
                &mut checkpoint, packet,
                &|group, limits, control, _| {
                    let params = DetectorParams::decode(spec, &group[0].params)?;
                    evaluate_continuous_group(spec, context, input, bindings, group, limits, control, &params, None, bound.map(|b|b.0))
                }).map(Some)
        })
}

pub type DirectionalWinnerReplay = ContinuousReplay<TriangleSetup>;

fn directional_candidate(spec: &StudyRequest, context: ContinuousContext, best: &StudyBest) -> Result<StudyCandidate, StudyError> {
    normalize_continuous_triangles(&mut spec.clone(), context)?;
    let analytics = &best.analytics;
    if best.partial || best.provenance.seed != spec.seed || best.provenance.optimizer_version != CONTINUOUS_OPTIMIZER_VERSION
        || best.trend_mode != spec.trend_mode || best.forecast != spec.forecast
        || best.observation_cutoff != spec.forecast.map(|_| context.observation_cutoff)
        || context.observation_cutoff != spec.to_unix / 60 * 60 || analytics.horizon_minutes != spec.horizon_minutes
        || analytics.setup_maturity != analytics.cluster_enabled.then_some(spec.setup_maturity)
        || analytics.cluster_enabled != analytics.cluster_gap_minutes.is_some() {
        return Err(invalid("incompatible directional winner"));
    }
    Ok(StudyCandidate { params: best.params.clone(), analytics: AnalyticsParams {
        cluster_enabled: analytics.cluster_enabled,
        cluster_gap_minutes: analytics.cluster_gap_minutes.unwrap_or(spec.analytics_params.cluster_gap_minutes),
        time_shift_minutes: analytics.time_shift_minutes, price_change_pct: analytics.price_change_pct,
    }})
}

/// Verify the decision against the winner's saved matrix, without replay or candle access.
pub fn recommend_directional(
    spec: &StudyRequest, context: ContinuousContext, best: &StudyBest,
    analysis: &ContinuousEvaluation, selected: RobustCell, accepted: bool, minimum_mean_r: f64,
) -> Result<Option<setups_domain::AdaptiveRecommendationSnapshot>, StudyError> {
    let candidate = directional_candidate(spec, context, best)?;
    if analysis.evaluation.summary != best.support || analysis.evaluation.summary.score != Some(best.score)
        || analysis.evaluation.matrix != best.matrix
        || continuous::evaluate_gate(spec, analysis, minimum_mean_r)? != accepted.then_some(selected) {
        return Err(invalid("directional decision differs from winner or threshold"));
    }
    Ok(accepted.then(|| continuous::recommendation_snapshot(
        spec, &candidate.analytics, selected, &best.provenance, context,
    )))
}

/// Consume committed signals directly. Only the candle projection is rebuilt.
pub fn analyze_directional_replay<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest, context: ContinuousContext, best: &StudyBest, raw: &DirectionalWinnerReplay,
    minimum_mean_r: f64,
    bundle_digest: Option<&str>,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, cancel: &CancelToken,
) -> Result<Option<(continuous::CapturedContinuousAnalysis, RobustCell, bool)>, StudyError> {
    let candidate = directional_candidate(spec, context, best)?;
    if raw.context != context || raw.from_unix != spec.from_unix || raw.to_unix != spec.to_unix
        || raw.provenance != best.provenance || raw.params != best.params
        || !raw.instruments.iter().map(|row| &row.instrument).eq(&spec.instruments) {
        return Err(invalid("incompatible directional replay"));
    }
    let passes = std::sync::atomic::AtomicUsize::new(0);
    let control = Control { cancel, detector_passes: &passes,
        deadline: Instant::now() + std::time::Duration::from_secs(spec.max_seconds) };
    with_input(spec, catalog, prefixes, limits, false, || control.stopped(), |input, working, bindings| {
        if let Some(digest) = bundle_digest { input.snapshot_hash = digest.to_owned(); }
        if input.snapshot_hash != raw.provenance.snapshot_hash || input.captured_at != raw.provenance.captured_at
            || bindings.values().any(|v| v.is_none_or(|p| p.cutoff != context.observation_cutoff)) {
            return Err(StudyError::InvalidInput("directional analytics snapshot mismatch".into()));
        }
        let mut available = limits.clone();
        let details = raw.instruments.iter().flat_map(|row| &row.setups).map(|s| s.figure.id.capacity()
            + s.figure.timeframe.capacity() + s.figure.touches.capacity() * size_of::<TriangleTouch>()).sum::<usize>();
        available.max_working_bytes = available.max_working_bytes.saturating_sub(working + details);
        let selected = if spec.forecast.is_some() {
            select_robust_cell_for_mode(&best.matrix, &spec.tp_levels, &spec.sl_levels, spec.min_closed_per_cell, spec.trend_mode)
        } else {
            select_robust_cell(&best.matrix, &spec.tp_levels, &spec.sl_levels, spec.min_closed_per_cell)
        }?.ok_or_else(|| invalid("directional winner has no robust cell"))?;
        let capture = continuous::ContinuousCaptureCell { tp_pct: selected.tp_pct, sl_pct: selected.sl_pct };
        let Some(result) = continuous::analyze_projected(spec, input, raw, &candidate, &available, &control,
            Some(capture), size_of::<TriangleSetup>(), |id, event| Ok(AnalyticsSetup {
                exchange_code: id.exchange.clone(), category: id.category.clone(), symbol: id.symbol.clone(),
                open_time_unix: event.open_time_unix, close_time_unix: event.close_time_unix,
                close_price: event.close_price.to_string(),
            }))? else { return Ok(None) };
        let evaluation = &result.evaluation;
        if evaluation.evaluation.summary != best.support || evaluation.evaluation.summary.score != Some(best.score)
            || evaluation.evaluation.matrix != best.matrix {
            return Err(StudyError::InvalidInput("directional analytics differs from winner".into()));
        }
        let accepted = match continuous::evaluate_gate(spec, evaluation, minimum_mean_r)? {
            None => false,
            Some(cell) if cell == selected => true,
            Some(_) => return Err(StudyError::InvalidInput("directional gate selected a different cell".into())),
        };
        Ok(Some((result, selected, accepted)))
    })
}

pub fn replay_directional_winner<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest, context: ContinuousContext, best: &StudyBest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, cancel: &CancelToken,
) -> Result<Option<(DirectionalWinnerReplay, CandidateEvaluation)>, StudyError> {
    replay_bound_winner(spec,context,best,catalog,prefixes,limits,cancel,None)
}

pub fn replay_bound_winner<'a, I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest, context: ContinuousContext, best: &StudyBest,
    catalog: impl Iterator<Item = (i64, &'a str, &'a str, &'a str)>,
    prefixes: impl ExactSizeIterator<Item = TrianglePrefix<I>>,
    limits: &StudyLimits, cancel: &CancelToken,
    bound: Option<(&SavedTriangleGroups<'_>, &str)>,
) -> Result<Option<(DirectionalWinnerReplay, CandidateEvaluation)>, StudyError> {
    let candidate = directional_candidate(spec, context, best)?;
    let params = DetectorParams::decode(spec, &best.params)?;
    let passes = std::sync::atomic::AtomicUsize::new(0);
    let control = Control { cancel, detector_passes: &passes,
        deadline: Instant::now() + std::time::Duration::from_secs(spec.max_seconds) };
    with_input(spec, catalog, prefixes, limits, false, || control.stopped(), |input, working, bindings| {
        if let Some((_,digest)) = bound { input.snapshot_hash = digest.to_owned(); }
        if input.snapshot_hash != best.provenance.snapshot_hash || input.captured_at != best.provenance.captured_at
            || bindings.values().any(|v| v.is_none_or(|p| p.cutoff != context.observation_cutoff)) {
            return Err(StudyError::InvalidInput("directional winner snapshot mismatch".into()));
        }
        let mut available = limits.clone();
        available.max_working_bytes -= working;
        let mut capture = ContinuousReplay { from_unix: spec.from_unix, to_unix: spec.to_unix, context,
            params: best.params.clone(), provenance: best.provenance.clone(), instruments: Vec::with_capacity(spec.instruments.len()) };
        let mut values = evaluate_continuous_group(spec, context, input, bindings, &[&candidate],
            &available, &control, &params, Some(&mut capture), bound.map(|b|b.0))?;
        let Some(value) = values.pop().flatten() else { return Ok(None) };
        if value.summary != best.support || value.summary.score != Some(best.score) || value.matrix != best.matrix {
            return Err(StudyError::InvalidInput("directional winner replay differs from search".into()));
        }
        Ok(Some((capture, value)))
    })
}

fn replay_bound_groups<I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest, prefix: &TrianglePrefix<I>, params: &DetectorParams,
    saved: &SavedTriangleGroups<'_>, control: &Control<'_>,
    forward: impl FnMut(TriangleSetup) -> Result<(), StudyError>,
) -> Result<(TriangleReplayStats, Option<i64>), StudyError> {
    use setups_domain::triangles::VersionedTrianglesParams::{V1, V2};
    let rows = saved.get(&prefix.instrument_id).filter(|g| !g.is_empty())
        .ok_or_else(|| StudyError::InvalidInput("missing saved triangle groups".into()))?.iter().copied();
    let closes = spec.from_unix..spec.to_unix;
    let stopped = || control.stopped();
    let previous = match params {
        DetectorParams::Long(p) => replay_saved_triangle_groups(&V1(p.clone()), rows, closes, stopped, forward),
        DetectorParams::Short(p) => replay_saved_triangle_groups(&V1(p.clone()), rows, closes, stopped, forward),
        DetectorParams::Bull(p) => replay_saved_triangle_groups(&V2(p.clone()), rows, closes, stopped, forward),
        DetectorParams::Bear(p) => replay_saved_triangle_groups(&V2(p.clone()), rows, closes, stopped, forward),
        DetectorParams::Legacy(_) => return Err(StudyError::InvalidInput("legacy triangles require minutes".into())),
    }?;
    let mut stats = TriangleReplayStats { warmup_minutes: 0, evaluated_minutes: 0 };
    for (at, row) in prefix.minutes.clone().take_while(|(at,_)| *at < spec.to_unix - 60) {
        if stopped() { return Err(StudyError::Execution("triangle replay cancelled".into())); }
        if at < spec.from_unix - 60 { stats.warmup_minutes += 1; }
        else { stats.evaluated_minutes += u64::from(row.is_some()); }
    }
    Ok((stats, previous))
}

fn evaluate_continuous_group<I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest, context: ContinuousContext, input: &StudyInput, bindings: &Bindings<'_, I>,
    group: &[&StudyCandidate], limits: &StudyLimits, control: &Control<'_>, params: &DetectorParams,
    mut capture: Option<&mut DirectionalWinnerReplay>,
    saved: Option<&SavedTriangleGroups<'_>>,
) -> Result<Vec<Option<CandidateEvaluation>>, StudyError> {
    let mut raw = ContinuousReplay {
        from_unix: spec.from_unix, to_unix: spec.to_unix, context, params: group[0].params.clone(),
        provenance: Provenance { optimizer_version: CONTINUOUS_OPTIMIZER_VERSION.into(), seed: spec.seed,
            snapshot_hash: input.snapshot_hash.clone(), captured_at: input.captured_at.clone() },
        instruments: Vec::with_capacity(spec.instruments.len()),
    };
    let mut available = limits.clone();
    let matrices = (group.len()-1) * spec.tp_levels.len() * spec.sl_levels.len() * size_of::<MatrixCell>();
    available.max_working_bytes = available.max_working_bytes.saturating_sub(matrices);
    let mut retained = detector_bytes(params) + spec.instruments.len() * (size_of::<ContinuousInstrumentReplay<DetectorEvent>>() + 720) + 4096;
    let mut captured = capture.as_ref().map_or(0, |_| spec.instruments.len() * (size_of::<ContinuousInstrumentReplay<TriangleSetup>>() + 720) + 4096);
    retained += captured;
    limit("continuous_working_bytes", retained, available.max_working_bytes)?;
    let mut count = 0;
    let setup_bytes = size_of::<DetectorEvent>() + 64;
    for instrument in &spec.instruments {
        let prefix = bindings[&key(instrument)].expect("validated triangle binding");
        let mut signals = Vec::new();
        let mut setups = Vec::new();
        let mut previous = None;
        control.detector_passes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let forward = |signal: TriangleSetup| {
            count += 1;
            limit("setups_per_candidate", count, limits.max_setups_per_candidate)?;
            if setups.len() == setups.capacity() {
                let extra = setups.len().max(4);
                retained += extra * setup_bytes;
                limit("continuous_working_bytes", retained, available.max_working_bytes)?;
                setups.reserve_exact(extra);
            }
            setups.push(DetectorEvent { open_time_unix: signal.open_time_unix,
                close_time_unix: signal.close_time_unix, close_price: signal.close_price.to_string() });
            if capture.is_some() {
                let extra = if signals.len() == signals.capacity() { signals.len().max(4) } else { 0 };
                let bytes = extra * size_of::<TriangleSetup>() + signal.figure.id.capacity()
                    + signal.figure.timeframe.capacity() + signal.figure.touches.capacity() * size_of::<TriangleTouch>();
                retained += bytes;
                captured += bytes;
                limit("continuous_working_bytes", retained, available.max_working_bytes)?;
                signals.reserve_exact(extra);
                signals.push(signal);
            }
            Ok(())
        };
        let stats = if let Some(saved) = saved {
            let result = replay_bound_groups(spec, prefix, params, saved, control, forward);
            if control.stopped() { return Ok(vec![None; group.len()]); }
            let (stats, prior) = result?;
            previous = prior;
            Some(stats)
        } else {
            replay(prefix, spec.from_unix..spec.to_unix, || control.stopped(), forward,
                |start| params.start(start), |_, _| {}, Some(&mut previous))?
        };
        let Some(stats) = stats else { return Ok(vec![None; group.len()]); };
        if let Some(output) = capture.as_deref_mut() {
            output.instruments.push(ContinuousInstrumentReplay {
                instrument: instrument.clone(), previous_raw_close_unix: previous,
                last_raw_close_unix: signals.last().map(|s| s.close_time_unix).or(previous), setups: signals,
                evaluated_minutes: stats.evaluated_minutes, warmup_minutes: stats.warmup_minutes,
            });
        }
        raw.instruments.push(ContinuousInstrumentReplay {
            instrument: instrument.clone(), previous_raw_close_unix: previous,
            last_raw_close_unix: setups.last().map(|s| s.close_time_unix).or(previous), setups,
            evaluated_minutes: stats.evaluated_minutes, warmup_minutes: stats.warmup_minutes,
        });
    }
    available.max_working_bytes -= captured;
    group.iter().map(|candidate| {
        Ok(continuous::analyze_projected(spec, input, &raw, candidate, &available, control, None,
            setup_bytes, |id, event| Ok(AnalyticsSetup {
                exchange_code: id.exchange.clone(), category: id.category.clone(), symbol: id.symbol.clone(),
                open_time_unix: event.open_time_unix, close_time_unix: event.close_time_unix,
                close_price: event.close_price.clone(),
            }))?.map(|result| result.evaluation.evaluation))
    }).collect()
}

fn evaluate<I: Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone>(
    spec: &StudyRequest,
    input: &StudyInput,
    bindings: &Bindings<'_, I>,
    candidates: &[&StudyCandidate],
    limits: &StudyLimits,
    control: &Control<'_>,
    minutes: Option<&mut crate::continuous::SelectedMinuteCapture>,
    params: &DetectorParams,
    saved: Option<&SavedTriangleGroups<'_>>,
) -> Result<Vec<Option<CandidateEvaluation>>, StudyError> {
    let detector_bytes = detector_bytes(params);
    evaluate_event_group(
        spec, input, candidates, limits, control, minutes, detector_bytes,
        |data, summary, emit| {
            let prefix = bindings[&key(&data.instrument)].expect("validated triangle binding");
            if prefix.canonical_start == prefix.cutoff { return Ok(!control.stopped()); }
            let closes = spec.from_unix..spec.to_unix;
            let stopped = || control.stopped();
            let mut forward = |signal: TriangleSetup| emit(DetectorEvent {
                open_time_unix: signal.open_time_unix,
                close_time_unix: signal.close_time_unix,
                close_price: signal.close_price.to_string(),
            });
            if let Some(saved) = saved {
                let result = replay_bound_groups(spec, prefix, params, saved, control, forward);
                if stopped() { return Ok(false); }
                let (stats, _) = result?;
                summary.warmup_minutes += stats.warmup_minutes;
                summary.evaluated_minutes += stats.evaluated_minutes;
                return Ok(true);
            }
            let result = match params {
                DetectorParams::Long(_) | DetectorParams::Short(_) | DetectorParams::Bull(_) | DetectorParams::Bear(_) =>
                    replay(prefix, closes, stopped, forward, |start| params.start(start), |_, _| {}, None),
                DetectorParams::Legacy(p) => replay_triangle_prefix(prefix, p, closes, stopped, |signal| {
                    match (spec.direction, signal.direction) {
                        (TradeDirection::Long, RecommendationDirection::Long)
                        | (TradeDirection::Short, RecommendationDirection::Short) => forward(signal),
                        _ => Ok(()),
                    }
                }),
            };
            let Some(stats) = result? else { return Ok(false); };
            summary.warmup_minutes += stats.warmup_minutes;
            summary.evaluated_minutes += stats.evaluated_minutes;
            Ok(true)
        },
        #[cfg(test)]
        None,
    )
}

pub const GEOMETRY_TRACKING_BYTES_PER_FRAME: usize =
    256 * (size_of::<TriangleSetup>() + 256 + 512 * size_of::<TriangleTouch>());

fn detector_bytes(params: &DetectorParams) -> usize {
    let p = match params {
        DetectorParams::Legacy(p) => &p.indicator,
        DetectorParams::Long(p) => p.indicator.params(),
        DetectorParams::Short(p) => p.indicator.params(),
        DetectorParams::Bull(p) => p.indicator.params(),
        DetectorParams::Bear(p) => p.indicator.params(),
    };
    // v2 tracks up to 256 concurrent figures and their selection fingerprints per frame.
    let tracking = if matches!(params, DetectorParams::Bull(_) | DetectorParams::Bear(_)) {
        GEOMETRY_TRACKING_BYTES_PER_FRAME
    } else { 0 };
    p.timeframes.len()
        * (4096 + tracking
            + 2 * (p.max_bars + p.max_pole_bars) * size_of::<TriangleBar>()
            + (2 * p.max_bars + 4 * 512) * size_of::<TriangleTouch>())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use setups_domain::triangles::SignalMode::{Breakout, Recognition, Retest};

    // Same alternating pivots and confirmation closes as detector::triangles.
    fn fixture(bearish: bool) -> (TrianglesParams, Vec<(i64, Option<ExactOhlcv>)>) {
        let params = serde_json::from_value(json!({
            "timeframes":["2m","1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
            "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20
        })).unwrap();
        let fixed = |v| Fixed::from_units(v * Fixed::SCALE + 1).unwrap();
        let rows = (0..18).map(|i| {
            let (h, l, c) = match i {
                0 => (72, 68, 70),
                2 | 6 | 10 => (120, 98, 100),
                4 => (102, 80, 100),
                8 => (102, 88, 100),
                12 => (145, 98, 100),
                13 => (145, 98, 140),
                14 => (145, 139, 140),
                15.. => (145, 90, 135),
                _ => (102, 98, 100),
            };
            let (h, l, c) = if bearish { (200 - l, 200 - h, 200 - c) } else { (h, l, c) };
            (i * 60, Some(ExactOhlcv { open: fixed(c), high: fixed(h), low: fixed(l), close: fixed(c), volume: fixed(1) }))
        }).collect();
        (params, rows)
    }

    fn prefix<I>(minutes: I) -> TrianglePrefix<I> {
        TrianglePrefix { captured_at: "2026-12-15T00:00:00Z".into(), epoch: "fixture".into(), revision: "1".into(),
            instrument_id: 42, canonical_start: 0, cutoff: 1080, retained_bytes: 0, minutes }
    }

    #[test]
    fn triangle_manual_projection_uses_only_spare_snapshot_budget() {
        let (_, rows) = fixture(false);
        let spec: StudyRequest = serde_json::from_value(json!({
            "algorithmId":"triangles_bullish","algorithmVersion":"1","algorithmParams":{},
            "analyticsParams":AnalyticsParams::default(),"fromUnix":60,"toUnix":1080,
            "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
            "direction":"long","horizonMinutes":2,"tpLevels":[5],"slLevels":[5],
            "minClosedPerCell":1,"minSetupsPerDay":0,"seed":1
        })).unwrap();
        let run = |manual, max_working_bytes, max_snapshot_bytes| {
            let mut p = prefix(rows.iter().copied());
            p.retained_bytes = 4096;
            let limits = StudyLimits { max_working_bytes, max_snapshot_bytes, ..Default::default() };
            with_input(&spec, std::iter::once((42,"test","linear","ABC")), std::iter::once(p),
                &limits, manual, ||false, |input, working, _| {
                    let candles = &input.instruments[0].candles;
                    assert_eq!(candles.len(), 18);
                    Ok(Some((working, candles.capacity() * size_of::<OhlcCandle>(), input.snapshot_hash.clone())))
                })
        };
        let old = run(false, 65536, 65536).unwrap().unwrap();
        assert_eq!(run(true,65536,65536).unwrap().unwrap(), old);
        let base = old.0 - old.1;
        let shared = run(true,base,65536).unwrap().unwrap();
        assert_eq!(shared,(base,old.1,old.2));
        assert!(run(false,base,65536).is_err());
        assert!(run(true,base-1,65536).is_err());
        // Even if the final allocation fits, the old vector coexists during growth.
        assert!(run(true,base,4096+old.1).is_err());
    }

    #[test]
    fn saved_pairs_not_flat_outcome_minutes_drive_recognition() {
        check_saved_pairs::<true>();
        check_saved_pairs::<false>();
    }

    fn check_saved_pairs<const B: bool>() {
        use setups_domain::triangles::VersionedTrianglesParams;
        let (_, rows) = fixture(!B);
        let mut p: DirectionalTrianglesParams<B> = serde_json::from_value(json!({
            "timeframes":["2m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
            "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20
        })).unwrap();
        p.signal_mode = Recognition;
        let warmup = i64::from(p.indicator.params().warmup_frames(0).unwrap()[0].bars) + 72;
        let close = warmup*120 + 1440;
        let mut flat = prefix((0..close/60).map(|i| (i*60, rows[1].1)));
        flat.cutoff = close;
        replay_directional_triangle_prefix(&flat, &p, 0..close+60, || false, |_| panic!("flat signal")).unwrap().unwrap();
        let groups = (0..warmup).map(|_| rows[1].1).chain(rows.iter().map(|r| r.1)).enumerate().map(|(i, row)| {
            let at = i as i64 * 60;
            let r = row.unwrap();
            let bar = TriangleBar { open_at: at*2, open:r.open, high:r.high, low:r.low, close:r.close, volume:r.volume };
            (at*2+120, [("2m", Some(bar), Some((at*2, at*2+60)))])
        });
        let params = VersionedTrianglesParams::V1(p);
        let mut signals = Vec::new();
        replay_saved_triangle_groups(&params, groups.clone(), close..close+60, || false, |s| {
            signals.push(s.close_time_unix);
            Ok(())
        }).unwrap();
        assert_eq!(signals, [close]);
        let short = params.indicator_params().warmup_frames(close).unwrap()[0].start_unix;
        let mut longer = params.indicator_params().clone();
        longer.max_bars += 12;
        let long = longer.warmup_frames(close).unwrap()[0].start_unix;
        assert!(long < short);
        let mut separate = Vec::new();
        replay_saved_triangle_groups(&params, groups.clone().filter(|(t,_)| *t > short),
            close..close+60, || false, |s| { separate.push(s.close_time_unix); Ok(()) }).unwrap();
        assert_eq!(signals, separate);
        assert!(matches!(replay_saved_triangle_groups(&params,
            groups.clone().filter(|(t,_)| *t > long && *t <= short), close..close+60, || false, |_| unreachable!()),
            Err(StudyError::InvalidInput(message)) if message == "missing candidate timeframe"));
        let bars: Vec<_> = groups.clone().take((close/120) as usize).collect();
        let frames: Vec<_> = bars.iter().map(|(t,b)| (*t,b.as_slice())).collect();
        let saved = BTreeMap::from([(42, frames.as_slice())]);
        for version in ["1", "2"] {
            let mut fields = json!({"signalMode":Recognition,"timeframes":["2m"],"atrPeriod":2,
                "leftBars":1,"rightBars":1,"minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20});
            if version == "2" {
                fields.as_object_mut().unwrap().extend(json!({"multiScale":true,"useWicks":true,
                    "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0}).as_object().unwrap().clone());
            }
            let spec: StudyRequest = serde_json::from_value(json!({
                "algorithmId":DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id,"algorithmVersion":version,
                "algorithmParams":fields,"analyticsParams":AnalyticsParams::default(),"fromUnix":close,"toUnix":close+60,
                "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],"direction":if B { "long" } else { "short" },
                "horizonMinutes":2,"tpLevels":[5],"slLevels":[5],"minClosedPerCell":1,"minSetupsPerDay":0,"seed":1
            })).unwrap();
            let token = CancelToken::new();
            let run = |outcome| {
                let mut input = prefix(flat.minutes.clone().chain([(close,outcome),(close+60,outcome)]));
                input.cutoff = close+120;
                evaluate_saved_triangle_candidate(&spec,std::iter::once((42,"test","linear","ABC")),
                    std::iter::once(input),&StudyLimits::default(),&token,Some(&saved)).unwrap()
            };
            let win = run(rows[2].1).unwrap();
            let loss = run(rows[4].1).unwrap();
            assert_eq!((win.summary.setup_count,loss.summary.setup_count),(1,1));
            assert_ne!(win.matrix,loss.matrix);
            let mixed: Vec<_> = bars.iter().map(|(t,b)| (*t, [("1m",None,None),b[0]])).collect();
            let union: Vec<_> = mixed.iter().map(|(t,b)| (*t,b.as_slice())).collect();
            let mut search = spec.clone();
            search.algorithm_search.insert("atrPeriod".into(), vec![json!(2),json!(3)]);
            search.max_trials = 2;
            let mut input = prefix(flat.minutes.clone().chain([(close,rows[2].1),(close+60,rows[2].1)]));
            input.cutoff = close+120;
            let result = search_saved_triangles(&search,std::iter::once((42,"test","linear","ABC")),
                std::iter::once(input),&StudyLimits::default(),&token,|_|{},Some(&BTreeMap::from([(42,union.as_slice())]))).unwrap().unwrap();
            assert_eq!(result.progress.evaluated_candidates,2);
            assert_eq!(result.best.unwrap().matrix,win.matrix);
            let context = ContinuousContext { observation_cutoff: close+120 };
            search.to_unix = close+120;
            search.setup_maturity = 0.0;
            normalize_continuous_triangles(&mut search, context).unwrap();
            let catalog = || std::iter::once((42,"test","linear","ABC"));
            let prefixes = || {
                let mut p = prefix(flat.minutes.clone().chain([(close,rows[2].1),(close+60,rows[2].1)]));
                p.cutoff = close+120;
                std::iter::once(p)
            };
            let limits = StudyLimits::default();
            let budget = std::time::Duration::from_secs(30);
            let digest = "a".repeat(64);
            let exit = search_bound_continuous(&search,context,catalog(),prefixes(),&limits,ContinuousSearchControl {
                cancel:&token,pause:&token,remaining_budget:budget,resume_checkpoint:None,max_checkpoint_bytes:4<<20,
            },Instant::now()+budget,|_,_|Ok(CheckpointAction::Continue),&|_,_,_|Some((1,Box::new(()))),
                Some((&saved,&digest))).unwrap();
            let Some(ContinuousSearchExit::Completed(out)) = exit else { panic!("expected winner") };
            let best = out.best.unwrap();
            assert_eq!(best.provenance.snapshot_hash,digest);
            let replay = |hash: &str| replay_bound_winner(&search,context,&best,catalog(),prefixes(),&limits,&token,Some((&saved,hash)));
            let (raw, value) = replay(&digest).unwrap().unwrap();
            assert_eq!(raw.instruments[0].setups[0].close_time_unix,close);
            assert_eq!(value.matrix,best.matrix);
            assert!(replay(&"b".repeat(64)).is_err());
            token.cancel();
            assert!(run(None).is_none());
        }
        let mut steps = 0;
        assert!(matches!(replay_saved_triangle_groups(&params, groups.clone(), 0..close+60,
            || { steps += 1; steps == 3 }, |_| panic!("cancelled")), Err(StudyError::Execution(_))));
        assert_eq!(steps,3);
        for (window, expected, prior) in [
            (close-7..close, vec![], None),
            (close-7..close+1, vec![close], None),
            (close+1..close+59, vec![], Some(close)),
        ] {
            let mut emitted = Vec::new();
            let previous = replay_saved_triangle_groups(&params, groups.clone(), window, || false, |s| {
                emitted.push(s.close_time_unix);
                Ok(())
            }).unwrap();
            assert_eq!((emitted, previous), (expected, prior));
        }
        assert_eq!(replay_saved_triangle_groups(&params, groups, close+60..close+120, || false, |_| panic!("warmup leaked")).unwrap(), Some(close));
    }

    #[test]
    fn directional_triangle_prefix_and_fixed_matrix_match_direct_detector() {
        fn check<const B: bool>() {
            let (legacy, rows) = fixture(!B);
            let mut fields = json!(legacy);
            let defaults = json!(DirectionalTrianglesParams::<B>::default());
            fields.as_object_mut().unwrap().retain(|k, _| defaults.get(k).is_some());
            let mut params: DirectionalTrianglesParams<B> = serde_json::from_value(fields).unwrap();
            let id = DirectionalTrianglesParams::<B>::IDENTITY;
            let catalog = || std::iter::once((42,"test","linear","ABC"));
            let prefixes = || std::iter::once(prefix(rows.iter().copied()));
            let limits = StudyLimits::default();
            let token = CancelToken::new();
            for (mode, close) in [(Recognition,720), (Breakout,840), (Retest,960)] {
                params.signal_mode = mode;
                let mut detector = TriangleDetector::new_directional(params.clone(), 0).unwrap();
                let expected: Vec<_> = rows.iter().flat_map(|&(at,row)| detector.step(at,row.map(Into::into)).unwrap()).collect();
                assert_eq!(expected.len(), 1);
                let signal = &expected[0];
                assert_eq!(signal.close_time_unix, close);
                assert_eq!(signal.direction, if B { RecommendationDirection::Long } else { RecommendationDirection::Short });
                for start in [close-60, close, close+60] {
                    let mut input = prefix(rows.iter().copied().inspect(|(at,_)| assert!(*at < start)));
                    input.cutoff = start;
                    let mut actual = Vec::new();
                    let stats = replay_directional_triangle_prefix(&input,&params,start..start+60,||false,|s| {
                        actual.push(s);
                        Ok(())
                    }).unwrap().unwrap();
                    assert_eq!(actual.as_slice(), if start == close { expected.as_slice() } else { &[] });
                    assert_eq!(stats.warmup_minutes, (start/60 - 1) as u64);
                    assert_eq!(stats.evaluated_minutes, 1);
                    input.cutoff -= 60;
                    assert!(replay_directional_triangle_prefix(&input,&params,start..start+60,||false,|_|Ok(())).is_err());
                }
                let spec: StudyRequest = serde_json::from_value(json!({
                    "algorithmId":id.algorithm_id,"algorithmVersion":id.version,"algorithmParams":params,
                    "analyticsParams":AnalyticsParams::default(),"fromUnix":close,"toUnix":close+60,
                    "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
                    "direction":if B {"long"} else {"short"},"horizonMinutes":2,"tpLevels":[5,10],"slLevels":[5,10],
                    "minClosedPerCell":1,"minSetupsPerDay":0,"seed":1
                })).unwrap();
                let actual = evaluate_triangle_candidate(&spec,catalog(),prefixes(),&limits,&token).unwrap().unwrap();
                assert_eq!(actual.summary.setup_count,1);
                assert_eq!(actual.matrix.len(),4);
                let passes = std::sync::atomic::AtomicUsize::new(0);
                let control = Control { cancel:&token, deadline:Instant::now()+std::time::Duration::from_secs(5), detector_passes:&passes };
                let candidate = StudyCandidate { params:spec.algorithm_params.clone(), analytics:spec.analytics_params.clone() };
                let direct = with_input(&spec,catalog(),prefixes(),&limits,false,||false,|input,_,_| {
                    Ok(evaluate_event_group(&spec,input,&[&candidate],&limits,&control,None,0,|_,summary,emit| {
                        summary.warmup_minutes = (close/60-1) as _;
                        summary.evaluated_minutes = 1;
                        emit(DetectorEvent { open_time_unix:signal.open_time_unix, close_time_unix:signal.close_time_unix,
                            close_price:signal.close_price.to_string() })?;
                        Ok(true)
                    },None)?.pop().flatten())
                }).unwrap().unwrap();
                assert_eq!(actual,direct);
            }
            let cancel = CancelToken::new();
            let input = prefix(rows.iter().copied().inspect(|(at,_)| assert!(*at < 960)));
            assert_eq!(replay_directional_triangle_prefix(&input,&params,0..1080,||cancel.is_cancelled(),|_| {
                cancel.cancel(); Ok(())
            }).unwrap(),None);
        }
        check::<true>();
        check::<false>();
    }

    #[test]
    fn geometry_search_and_fixed_replay_match_direct_signals() {
        fn check<const B: bool>() {
            let (_, rows) = fixture(!B);
            let catalog = || std::iter::once((42,"test","linear","ABC"));
            let prefixes = || std::iter::once(prefix(rows.iter().copied()));
            let limits = StudyLimits::default();
            let token = CancelToken::new();
            let id = GeometryTrianglesParams::<B>::IDENTITY;
            for (mode, close) in [(Recognition,720), (Breakout,840), (Retest,960)] {
                let params: GeometryTrianglesParams<B> = serde_json::from_value(json!({
                    "signalMode":mode,"timeframes":["1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                    "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20,
                    "multiScale":true,"useWicks":true,"minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0
                })).unwrap();
                let mut direct = GeometryDetector::new(&params,0).unwrap();
                let signals: Vec<_> = rows.iter().flat_map(|&(at,row)| direct.step(at,row.map(Into::into)).unwrap()).collect();
                assert_eq!(signals.len(),1);
                assert_eq!(signals[0].close_time_unix,close);
                let quality = signals[0].quality.unwrap();
                assert!(quality < 100);
                let mut spec: StudyRequest = serde_json::from_value(json!({
                    "algorithmId":id.algorithm_id,"algorithmVersion":id.version,"algorithmParams":params,
                    "analyticsParams":AnalyticsParams::default(),"fromUnix":close,"toUnix":close+60,
                    "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
                    "direction":if B {"long"} else {"short"},"horizonMinutes":2,"tpLevels":[5],"slLevels":[5],
                    "minClosedPerCell":1,"minSetupsPerDay":0,"seed":1,"maxTrials":2
                })).unwrap();
                let decoded = DetectorParams::decode(&spec,&spec.algorithm_params).unwrap();
                let mut actual = Vec::new();
                replay(&prefix(rows.iter().copied()),close..close+60,||false,|s| {actual.push(s); Ok(())},
                    |start| decoded.start(start),|_,_|{},None).unwrap().unwrap();
                assert_eq!(actual,signals);
                let fixed = evaluate_triangle_candidate(&spec,catalog(),prefixes(),&limits,&token).unwrap().unwrap();
                assert_eq!(fixed.summary.setup_count,1);
                spec.algorithm_search.insert("minQuality".into(),vec![json!(0),json!(quality+1)]);
                let result = search_triangles(&spec,catalog(),prefixes(),&limits,&token,|_|{}).unwrap().unwrap();
                assert_eq!(result.progress.evaluated_candidates,2);
                assert_eq!(result.progress.scorable_candidates,1);
                assert_eq!(result.best.unwrap().matrix,fixed.matrix);
                spec.algorithm_version = "1".into();
                assert!(DetectorParams::decode(&spec,&spec.algorithm_params).is_err());
                assert!(search_triangles(&spec,catalog(),prefixes(),&limits,&token,|_|{}).is_err());
            }
        }
        check::<true>();
        check::<false>();
    }

    #[test]
    fn directional_triangle_groups_score_their_own_params_and_share_detector_passes() {
        for (bearish, id, direction) in [(false,"triangles_bullish","long"),(true,"triangles_bearish","short")] {
            let (_, rows) = fixture(bearish);
            let catalog = || std::iter::once((42,"test","linear","ABC"));
            let prefixes = || std::iter::once(prefix(rows.iter().copied()));
            let mut spec: StudyRequest = serde_json::from_value(json!({
                "algorithmId":id,"algorithmVersion":"1","direction":direction,
                "algorithmParams":{"signalMode":"breakout","timeframes":["2m","1m"],"atrPeriod":2,
                    "leftBars":1,"rightBars":1,"minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20},
                "algorithmSearch":{"signalMode":["recognition","breakout"],"timeframes":[["1m","2m"],["2m","1m"]]},
                "analyticsParams":AnalyticsParams::default(),"analyticsSearch":{"clusterEnabled":[true,false]},
                "fromUnix":720,"toUnix":780,"instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
                "horizonMinutes":2,"tpLevels":[5],"slLevels":[5],"minClosedPerCell":1,"minSetupsPerDay":0,"seed":1,"maxTrials":8
            })).unwrap();
            let limits = StudyLimits { cpu_threads:2, batch_size:8, ..Default::default() };
            let token = CancelToken::new();
            let outcome = search_triangles(&spec,catalog(),prefixes(),&limits,&token,|_|{}).unwrap().unwrap();
            assert_eq!(outcome.baseline.unwrap().setup_count,0);
            assert_eq!(outcome.progress.evaluated_candidates,8);
            assert_eq!(outcome.progress.scorable_candidates,4);
            assert_eq!(outcome.detector_passes,4);
            let best = outcome.best.unwrap();
            assert_eq!(best.params["signalMode"],"recognition");
            assert_eq!(best.support.setup_count,1);
            assert!(best.params.contains_key(if bearish {"bearishAscending"} else {"bullishAscending"}));
            assert!(!best.params.contains_key(if bearish {"bullishAscending"} else {"bearishAscending"}));
            let cancel = CancelToken::new();
            let cancelled = search_triangles(&spec,catalog(),prefixes(),&limits,&cancel,|_|cancel.cancel()).unwrap().unwrap();
            assert_eq!(cancelled.reason,TerminationReason::Cancelled);
            assert_eq!(cancelled.progress.evaluated_candidates,0);
            spec.algorithm_search.clear();
            spec.analytics_search.clear();
            spec.algorithm_params = best.params;
            spec.analytics_params.cluster_enabled = best.analytics.cluster_enabled;
            let fixed = evaluate_triangle_candidate(&spec,catalog(),prefixes(),&limits,&token).unwrap().unwrap();
            assert_eq!(fixed.matrix,best.matrix);
            assert_eq!(fixed.summary,best.support);
        }
    }

    #[test]
    fn directional_continuous_resume_is_version_bound() {
        use ContinuousSearchExit::{Completed, Suspended};
        let limits = StudyLimits { cpu_threads: 1, batch_size: 1, ..Default::default() };
        let token = CancelToken::new();
        let context = ContinuousContext { observation_cutoff: 1080 };
        for (bearish, id, direction) in [(false,"triangles_bullish","long"),(true,"triangles_bearish","short")] {
            let (_, rows) = fixture(bearish);
            let mut legacy: StudyRequest = serde_json::from_value(json!({
                "algorithmId":id,"algorithmVersion":"1","direction":direction,
                "algorithmParams":{"timeframes":["1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                    "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20},
                "algorithmSearch":{"signalMode":["recognition","breakout","retest"]},
                "analyticsParams":AnalyticsParams::default(),"fromUnix":720,"toUnix":1080,"setupMaturity":0,
                "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
                "horizonMinutes":2,"tpLevels":[5],"slLevels":[5],"minClosedPerCell":1,"minSetupsPerDay":0,
                "seed":1,"maxTrials":3,"maxSeconds":30
            })).unwrap();
            normalize_continuous_triangles(&mut legacy, context).unwrap();
            let mut geometry = legacy.clone();
            geometry.algorithm_version = "2".into();
            geometry.algorithm_params.extend(serde_json::from_value::<ParamMap>(json!({
                "multiScale":true,"useWicks":true,"minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0
            })).unwrap());
            normalize_continuous_triangles(&mut geometry, context).unwrap();
            let deadline = Instant::now() + std::time::Duration::from_secs(30);
            let run = |spec: &StudyRequest, resume: Option<&[u8]>, mut save: Option<&mut Vec<u8>>| {
                search_directional_continuous(spec, context, std::iter::once((42,"test","linear","ABC")),
                    std::iter::once(prefix(rows.iter().copied())), &limits, ContinuousSearchControl {
                        cancel:&token, pause:&token, remaining_budget:deadline.saturating_duration_since(Instant::now()),
                        resume_checkpoint:resume, max_checkpoint_bytes:4*1024*1024,
                    }, deadline, |info, bytes| {
                        if let Some(saved) = save.as_deref_mut() && info.progress.evaluated_candidates == 1 {
                            saved.extend_from_slice(bytes);
                            return Ok(CheckpointAction::Suspend);
                        }
                        Ok(CheckpointAction::Continue)
                    }, &|_,_,_| Some((1,Box::new(()))))
            };
            let complete = |exit| {
                let Some(Completed(mut outcome)) = exit else { panic!("expected completed search") };
                assert_eq!(outcome.progress.evaluated_candidates, 3);
                assert!(outcome.best.is_some());
                outcome.progress.elapsed_seconds = 0.;
                outcome
            };
            for (spec, other) in [(&geometry,&legacy), (&legacy,&geometry)] {
                let reference = complete(run(spec,None,None).unwrap());
                let mut saved = Vec::new();
                let Some(Suspended(info)) = run(spec,None,Some(&mut saved)).unwrap() else { panic!("not suspended") };
                assert_eq!(info.progress.evaluated_candidates,1);
                assert_eq!(crate::search::directional_checkpoint_sequence(&saved).unwrap(),info.sequence);
                assert!(run(other,Some(&saved),None).is_err());
                assert_eq!(complete(run(spec,Some(&saved),None).unwrap()),reference);
            }
        }
    }

    #[test]
    fn directional_triangle_manual_resume_and_partial_preserve_winner_and_original() {
        let limits = StudyLimits { cpu_threads: 1, batch_size: 1, ..Default::default() };
        let token = CancelToken::new();
        let catalog = || std::iter::once((42,"test","linear","ABC"));
        let mut previous = None;
        for (bearish, id, direction) in [(false,"triangles_bullish","long"),(true,"triangles_bearish","short")] {
            let (_, rows) = fixture(bearish);
            let spec: StudyRequest = serde_json::from_value(json!({
                "algorithmId":id,"algorithmVersion":"1","direction":direction,
                "algorithmParams":{"timeframes":["2m","1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                    "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20},
                "algorithmSearch":{"signalMode":["recognition","breakout"],"timeframes":[["1m","2m"],["2m","1m"]]},
                "analyticsParams":AnalyticsParams::default(),"fromUnix":720,"toUnix":780,
                "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
                "horizonMinutes":2,"tpLevels":[5],"slLevels":[5],"minClosedPerCell":1,"minSetupsPerDay":0,
                "seed":1,"maxTrials":4,"maxSeconds":30
            })).unwrap();
            let prefixes = || std::iter::once(prefix(rows.iter().copied()));
            let control = ManualSearchControl { cancel:&token, pause:&token, resume_checkpoint:None,
                remaining_budget:std::time::Duration::from_secs(30), max_checkpoint_bytes:4*1024*1024 };
            let complete = |exit| {
                let Some(ManualSearchExit::Completed { mut outcome, original_archive:Some(archive) }) = exit else { panic!("missing winner archive") };
                assert_eq!(outcome.progress.evaluated_candidates,4);
                assert_eq!(outcome.best.as_ref().unwrap().trial_index,0);
                assert_eq!(archive.minutes.points.len(),1);
                assert_eq!(archive.minutes.points[0].signal_close_unix,720);
                outcome.progress.elapsed_seconds = 0.;
                (outcome,archive)
            };
            let reference = complete(search_triangles_resumable(&spec,catalog(),prefixes(),&limits,
                ManualSearchControl { ..control }, |_|{}, |_,_|Ok(CheckpointAction::Continue)).unwrap());
            let mut initial = Vec::new();
            let mut saved = Vec::new();
            let paused = search_triangles_resumable(&spec,catalog(),prefixes(),&limits,
                ManualSearchControl { ..control }, |_|{}, |info,bytes| {
                    if info.sequence == 0 {
                        initial = bytes.to_vec();
                        return Ok(CheckpointAction::Continue);
                    }
                    assert_eq!(info.sequence,1);
                    assert!(info.progress.best_score.is_some());
                    saved = bytes.to_vec();
                    Ok(CheckpointAction::Suspend)
                }).unwrap();
            assert!(matches!(paused,Some(ManualSearchExit::Suspended(_))));
            assert_eq!(crate::triangle_checkpoint_sequence(&saved).unwrap(),1);
            let partial = |bytes:&[u8]| {
                let Some(ManualSearchExit::Completed { outcome, original_archive }) =
                    export_triangle_partial(&spec,catalog(),prefixes(),&limits,bytes,control.max_checkpoint_bytes,||false).unwrap()
                    else { panic!("expected terminal partial") };
                assert_eq!(outcome.reason,TerminationReason::Cancelled);
                assert_eq!(outcome.progress.phase,StudyPhase::Cleanup);
                (outcome,original_archive)
            };
            let (empty,archive) = partial(&initial);
            assert_eq!((empty.progress.evaluated_candidates,empty.detector_passes),(0,0));
            assert!(empty.best.is_none() && empty.baseline.is_none() && archive.is_none());
            let (stopped,archive) = partial(&saved);
            assert_eq!((stopped.progress.evaluated_candidates,stopped.detector_passes),(1,2));
            assert_eq!(stopped.baseline,reference.0.baseline);
            let best = stopped.best.unwrap();
            assert!(best.partial);
            assert_eq!(best.matrix,reference.0.best.as_ref().unwrap().matrix);
            assert_eq!(archive.as_ref(),Some(&reference.1));
            assert!(export_triangle_partial(&spec,catalog(),prefixes(),&limits,&saved,saved.len()-1,||false).is_err());
            assert!(export_triangle_partial(&spec,catalog(),prefixes(),&limits,&saved,control.max_checkpoint_bytes,||true).unwrap().is_none());
            let grants = std::cell::Cell::new(0);
            let mut sequences = Vec::new();
            let resumed = search_triangles_budgeted(&spec,catalog(),prefixes(),&limits,
                ManualSearchControl { resume_checkpoint:Some(&saved), ..control }, |_|{}, |info,_| {
                    sequences.push(info.sequence);
                    Ok(CheckpointAction::Continue)
                }, &|wanted,bytes,_| {
                    assert_eq!(wanted,1);
                    assert!(bytes > 0 && bytes < limits.max_working_bytes);
                    grants.set(grants.get()+1);
                    Some((1,Box::new(())))
                }).unwrap();
            assert_eq!(complete(resumed),reference);
            assert_eq!(sequences,[2,3,4]);
            assert_eq!(grants.get(),3);

            let reject = |request:&StudyRequest, bytes:&[u8], changed:bool| {
                let mut input = rows.clone();
                if changed { input[0].1.as_mut().unwrap().volume = Fixed::from_units(2).unwrap(); }
                assert!(export_triangle_partial(request,catalog(),std::iter::once(prefix(input.iter().copied())),&limits,
                    bytes,control.max_checkpoint_bytes,||false).is_err());
                assert!(search_triangles_resumable(request,catalog(),std::iter::once(prefix(input.into_iter())),&limits,
                    ManualSearchControl { resume_checkpoint:Some(bytes), ..control }, |_|panic!(), |_,_|panic!()).is_err());
            };
            reject(&spec,&saved,true);
            let frozen_hash = crate::triangle_input_codec::request_hash(&spec).unwrap();
            let mut wrong = spec.clone();
            wrong.algorithm_params.insert("timeframes".into(),json!(["1m","2m"]));
            assert_ne!(crate::triangle_input_codec::request_hash(&wrong).unwrap(),frozen_hash);
            reject(&wrong,&saved,false);
            wrong = spec.clone();
            wrong.direction = if bearish { TradeDirection::Long } else { TradeDirection::Short };
            assert!(crate::triangle_input_codec::request_hash(&wrong).is_err());
            reject(&wrong,&saved,false);
            wrong = spec.clone();
            wrong.algorithm_version = "2".into();
            reject(&wrong,&saved,false);
            wrong = spec.clone();
            wrong.algorithm_id = "triangles".into();
            let legacy_hash: [u8;32] = Sha256::digest(serde_json::to_vec(&wrong).unwrap()).into();
            assert_eq!(crate::triangle_input_codec::request_hash(&wrong).unwrap(),legacy_hash);
            reject(&wrong,&saved,false);
            if let Some(bytes) = previous.as_deref() { reject(&spec,bytes,false); }
            reject(&spec,&saved[..saved.len()-1],false);
            let mut trailing = saved.clone();
            trailing.push(0);
            reject(&spec,&trailing,false);
            previous = Some(saved);
        }
    }

    #[test]
    fn directional_triangle_fixed_admission_precedes_input_and_excludes_search() {
        let (_,rows) = fixture(false);
        let catalog = || std::iter::once((42,"test","linear","ABC"));
        let unread = || std::iter::once(prefix(rows.iter().copied().inspect(|_| panic!("unexpected minute read"))));
        let limits = StudyLimits::default();
        let token = CancelToken::new();
        for (id,side,other,foreign) in [("triangles_bullish","long","short","bearishAscending"),
            ("triangles_bearish","short","long","bullishDescending")] {
            let value = json!({"algorithmId":id,"algorithmVersion":"1","algorithmParams":{},
                "analyticsParams":AnalyticsParams::default(),"fromUnix":720,"toUnix":780,
                "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
                "direction":side,"horizonMinutes":2,"tpLevels":[5],"slLevels":[5],"seed":1});
            let spec: StudyRequest = serde_json::from_value(value.clone()).unwrap();
            let manual = || ManualSearchControl { cancel:&token, pause:&token, remaining_budget:std::time::Duration::from_secs(1),
                resume_checkpoint:None, max_checkpoint_bytes:4096 };
            let mut wrong = spec.clone();
            wrong.algorithm_version = "2".into();
            assert!(search_triangles_resumable(&wrong,catalog(),unread(),&limits,manual(),|_|panic!(),|_,_|panic!()).is_err());
            assert!(search_triangles_budgeted(&wrong,catalog(),unread(),&limits,manual(),|_|panic!(),|_,_|panic!(),&|_,_,_|panic!()).is_err());
            assert!(export_triangle_partial(&wrong,catalog(),unread(),&limits,b"legacy",4096,||false).is_err());
            for (key,bad) in [("algorithmSearch",json!({foreign:[true]})),("algorithmSearch",json!({"direction":[side]})),
                ("algorithmSearch",json!({"timeframes":[["1m","1m"]]})),("analyticsSearch",json!({"clusterEnabled":[2]}))] {
                let mut changed = value.clone();
                changed[key] = bad;
                let bad = serde_json::from_value(changed).unwrap();
                assert!(search_triangles(&bad,catalog(),unread(),&limits,&token,|_|panic!()).is_err());
            }
            for (key,bad) in [("algorithmId",json!("triangles_unknown")),("algorithmVersion",json!("2")),
                ("direction",json!(other)),("algorithmParams",json!({foreign:true})),
                ("algorithmParams",json!({"bullish":true})),("algorithmParams",json!({"timeframes":["1m","1m"]})),
                ("algorithmParams",json!({"minBars":200,"maxBars":100})),("algorithmSearch",json!({"atrPeriod":[5]})),
                ("analyticsSearch",json!({"clusterEnabled":[false]}))] {
                let mut changed = value.clone();
                changed[key] = bad;
                let bad = serde_json::from_value(changed).unwrap();
                assert!(evaluate_triangle_candidate(&bad,catalog(),unread(),&limits,&token).is_err());
                if key != "algorithmSearch" && key != "analyticsSearch" {
                    assert!(search_triangles(&bad,catalog(),unread(),&limits,&token,|_|panic!()).is_err());
                }
            }
            let cancel = CancelToken::new();
            cancel.cancel();
            assert!(search_triangles(&spec,catalog(),unread(),&limits,&cancel,|_|panic!()).unwrap().is_none());
            assert_eq!(evaluate_triangle_candidate(&spec,catalog(),unread(),&limits,&cancel).unwrap(),None);
            assert!(matches!(evaluate_triangle_candidate(&spec,std::iter::empty(),unread(),&limits,&token),Err(StudyError::InvalidInput(_))));
            let tiny = StudyLimits { max_working_bytes:1, ..StudyLimits::default() };
            assert!(matches!(evaluate_triangle_candidate(&spec,catalog(),unread(),&tiny,&token),Err(StudyError::ResourceLimit{..})));
        }
    }

    #[test]
    fn triangle_replay_matches_full_directional_setups_and_never_reads_past_window() {
        for bearish in [false, true] {
            let (mut params, rows) = fixture(bearish);
            for _ in 0..2 {
                for (mode, close) in [(Recognition, 720), (Breakout, 840), (Retest, 960)] {
                    params.signal_mode = mode;
                    let mut detector = TriangleDetector::new(params.clone(), 0).unwrap();
                    let expected: Vec<_> = rows.iter().flat_map(|&(at, row)| detector.step(at, row.map(Into::into)).unwrap()).collect();
                    assert_eq!(expected.len(), 1);
                    assert_eq!(expected[0].close_time_unix, close);
                    assert_eq!(expected[0].direction, if bearish { RecommendationDirection::Short } else { RecommendationDirection::Long });
                    for start in [close - 60, close, close + 60] {
                        let input = prefix(rows.iter().copied().inspect(|(at, _)| assert!(*at < start)));
                        let mut actual = vec![];
                        let stats = replay_triangle_prefix(&input, &params, start..start + 60, || false, |signal| {
                            actual.push(signal);
                            Ok(())
                        }).unwrap().unwrap();
                        assert_eq!(actual.as_slice(), if start == close { expected.as_slice() } else { &[] });
                        assert_eq!(stats.warmup_minutes, (start / 60 - 1) as u64);
                        assert_eq!(stats.evaluated_minutes, 1);
                    }
                }
                params.indicator.timeframes.reverse();
            }
        }
    }

    #[test]
    fn triangle_replay_distinguishes_gaps_truncation_and_late_listing() {
        let (params, mut rows) = fixture(false);
        rows[6].1 = None;
        rows[12].1 = None;
        let mut detector = TriangleDetector::new(params.clone(), 0).unwrap();
        let expected: Vec<_> = rows.iter().flat_map(|&(at, row)| detector.step(at, row.map(Into::into)).unwrap()).collect();
        let mut actual = vec![];
        let stats = replay_triangle_prefix(&prefix(rows.iter().copied()), &params, 720..1140, || false, |signal| {
            actual.push(signal);
            Ok(())
        }).unwrap().unwrap();
        assert_eq!(actual, expected);
        assert_eq!(stats, TriangleReplayStats { warmup_minutes: 11, evaluated_minutes: 6 });
        let run = |input| replay_triangle_prefix(&input, &params, 720..780, || false, |_| Ok(()));
        assert!(matches!(run(prefix(rows[..11].iter().copied())), Err(StudyError::InvalidInput(_))));
        let mut late = prefix(rows[14..].iter().copied());
        late.canonical_start = 840;
        assert_eq!(run(late).unwrap(), Some(TriangleReplayStats::default()));
        let mut broken = rows.clone();
        broken[6].0 += 60;
        assert!(matches!(run(prefix(broken.iter().copied())), Err(StudyError::Detector(_))));
    }

    #[test]
    fn triangle_replay_stops_on_cancel_or_emitter_failure() {
        let (params, rows) = fixture(false);
        let input = prefix(rows.iter().copied().inspect(|(at, _)| assert!(*at < 720)));
        let cancel = CancelToken::new();
        let stopped = replay_triangle_prefix(&input, &params, 0..1080, || cancel.is_cancelled(), |_| {
            cancel.cancel();
            Ok(())
        });
        assert_eq!(stopped.unwrap(), None);
        let failed = replay_triangle_prefix(&input, &params, 0..1080, || false, |_| Err(StudyError::Execution("emit".into())));
        assert!(matches!(failed, Err(StudyError::Execution(message)) if message == "emit"));
    }

    #[test]
    fn triangle_candidate_uses_direction_and_prefix_counts() {
        let (params, rows) = fixture(false);
        for (direction, count) in [("long", 1), ("short", 0)] {
            let spec = serde_json::from_value(json!({
                "algorithmId":"triangles","algorithmVersion":"1","algorithmParams":params,
                "analyticsParams":AnalyticsParams::default(),"fromUnix":720,"toUnix":780,
                "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
                "direction":direction,"horizonMinutes":2,"tpLevels":[5],"slLevels":[5],
                "minClosedPerCell":1,"minSetupsPerDay":0,"seed":1
            })).unwrap();
            let result = evaluate_triangle_candidate(&spec, std::iter::once((42,"test","linear","ABC")),
                std::iter::once(prefix(rows.iter().copied())), &StudyLimits::default(), &CancelToken::new()).unwrap().unwrap();
            assert_eq!(result.summary.setup_count, count);
            assert_eq!((result.summary.warmup_minutes, result.summary.evaluated_minutes), (11, 1));
        }
    }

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
