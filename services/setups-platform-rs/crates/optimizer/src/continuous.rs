//! Additive causal kernels. The caller owns one immutable StudyInput through
//! search, service replay persistence, then analytics. No IO or shared cache.
use crate::evaluation::{
    Control, InputStats, accumulate_setup_with_daily, empty_matrix, limit, numerical_budget, validate_input,
};
use crate::trend::DailyMatrix;
use crate::frequency::FrequencyGate;
use crate::validation::{invalid, parse_params, validate_analytics, validate_request_mode};
use crate::*;
use serde::{Deserialize, Serialize};
use setups_analytics::{AnalyticsSetup, CausalCluster, TradeDirection, find_candle_by_open_time};
use setups_detector::create_numeric_detector;
use setups_domain::{AlgorithmParams, DetectorBar, PushStatus, SpikeSetup};
use setups_domain::expectancy::{
    EXPECTANCY_MAX_PERIOD_DAYS, EXPECTANCY_MAX_POINTS, UTC_DAY_SECONDS, UtcDailyInput,
    utc_midnight_unix,
};
use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub use setups_domain::{
    AdaptiveRecommendationSnapshot, RecommendationDirection, RecommendationProvenance,
};

pub const DEFAULT_CONTINUOUS_MEAN_R: f64 = 0.15;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinuousContext {
    /// Close-time cutoff fixed at actual start (spec.to_unix), shared by every
    /// instrument/stage. Candles closing later are rejected, never trimmed.
    pub observation_cutoff: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousInstrumentReplay<S = SpikeSetup> {
    pub instrument: StudyInstrument,
    /// All raw detector WATCHs in the original period, before analytics gates.
    pub setups: Vec<S>,
    /// Last raw signal before fromUnix; causal clustering MUST start with it.
    /// Explicit null means proven-empty prehistory; a missing field is unknown,
    /// not permission to restart clustering or use the end-of-period raw seed.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub previous_raw_close_unix: Option<i64>,
    pub last_raw_close_unix: Option<i64>,
    pub evaluated_minutes: u64,
    pub warmup_minutes: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousReplay<S = SpikeSetup> {
    pub from_unix: i64,
    pub to_unix: i64,
    pub context: ContinuousContext,
    pub params: ParamMap,
    pub provenance: Provenance,
    pub instruments: Vec<ContinuousInstrumentReplay<S>>,
}

/// Compact generation metadata, O(instruments), with no copied raw setup set.
/// Both raw seeds describe the state immediately BEFORE next_open_unix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinuousInstrumentBootstrap {
    pub instrument: StudyInstrument,
    /// Detector cooldown uses candle OPEN time, not raw CLOSE time.
    pub last_raw_open_unix: Option<i64>,
    /// Causal cluster state, including unpublished/filtered raw signals.
    pub last_raw_cluster_time: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinuousBootstrap {
    /// Actual winning candidate's original detector initialization boundary
    /// on the OPEN axis, NOT the maximum warmup envelope of all search domains.
    /// A cold rebuild from here starts with both raw seeds None.
    pub detector_warmup_from_unix: i64,
    /// Original exact historical CLOSE-time export period [from,to).
    pub export_from_unix: i64,
    pub export_to_unix: i64,
    pub observation_cutoff: i64,
    /// First OPEN minute not processed by the detector materialization. May
    /// precede observationCutoff by one minute when exportToUnix is aligned.
    /// The per-instrument seeds below belong HERE, not at warmup start.
    pub next_open_unix: i64,
    /// Earliest live CLOSE strictly after the frozen observation cutoff.
    /// Rebuilding/catching up must still advance all earlier raw state.
    pub emit_from_close_unix: i64,
    pub provenance: Provenance,
    pub instruments: Vec<ContinuousInstrumentBootstrap>,
    /// Missing only on legacy generations. Never interpret absence as a matching prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen_prefix: Option<ContinuousFrozenPrefix>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinuousFrozenPrefix {
    pub version: u32,
    pub from_open_unix: i64,
    pub to_open_unix: i64,
    pub instruments: Vec<ContinuousInstrumentPrefix>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinuousInstrumentPrefix {
    pub instrument: StudyInstrument,
    pub bar_count: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectorPrefixFingerprint {
    pub bar_count: u64,
    pub sha256: String,
}

/// Canonical v1: domain, signed i64 BE OPEN bounds, u64 BE row count; then each
/// ordered i64 BE timestamp and (i128 BE coefficient, u32 BE scale) for close
/// and turnover. Trailing decimal zeroes are removed; zero has scale zero.
/// Bounds plus timestamps bind gaps. No float conversion or OHLC reconstruction.
pub fn detector_prefix_fingerprint(bars: &[setups_domain::DetectorBar], from_open_unix: i64, to_open_unix: i64) -> Result<DetectorPrefixFingerprint, StudyError> {
    use sha2::{Digest, Sha256};
    use setups_domain::decimal::Decimal;
    if from_open_unix > to_open_unix || from_open_unix%60!=0 || to_open_unix%60!=0 {
        return Err(StudyError::InvalidInput("invalid frozen detector prefix bounds".into()));
    }
    let selected = |bar: &&setups_domain::DetectorBar| bar.open_time_unix>=from_open_unix && bar.open_time_unix<to_open_unix;
    let bar_count = bars.iter().filter(selected).count() as u64;
    let mut hash = Sha256::new();
    hash.update(b"continuous-detector-prefix-v1\0");
    hash.update(from_open_unix.to_be_bytes()); hash.update(to_open_unix.to_be_bytes()); hash.update(bar_count.to_be_bytes());
    let mut previous = None;
    for bar in bars.iter().filter(selected) {
        if bar.open_time_unix%60!=0 || previous.is_some_and(|time| time>=bar.open_time_unix) {
            return Err(StudyError::InvalidInput("frozen detector prefix is not strictly ordered on minute boundaries".into()));
        }
        previous = Some(bar.open_time_unix);
        hash.update(bar.open_time_unix.to_be_bytes());
        for text in [&bar.close,&bar.quote_turnover] {
            let mut number = Decimal::parse(text).map_err(|_|StudyError::InvalidInput("invalid exact decimal in frozen detector prefix".into()))?;
            while number.scale>0 && number.int%10==0 {number.int/=10;number.scale-=1;}
            hash.update(number.int.to_be_bytes()); hash.update(number.scale.to_be_bytes());
        }
    }
    Ok(DetectorPrefixFingerprint {bar_count,sha256:format!("{:x}",hash.finalize())})
}

/// Capture while the one immutable input is still owned by the generation.
pub fn continuous_bootstrap_with_frozen_prefix(spec: &StudyRequest, replay: &ContinuousReplay, input: &StudyInput) -> Result<ContinuousBootstrap, StudyError> {
    let mut bootstrap = continuous_bootstrap(spec,replay)?;
    if input.snapshot_hash!=replay.provenance.snapshot_hash || input.captured_at!=replay.provenance.captured_at
        || input.instruments.len()!=spec.instruments.len() || input.instruments.len()>1000 {
        return Err(StudyError::InvalidInput("frozen prefix input differs from generation provenance/scope".into()));
    }
    let mut instruments = Vec::with_capacity(input.instruments.len());
    for (raw,instrument) in input.instruments.iter().zip(&spec.instruments) {
        if &raw.instrument!=instrument {return Err(StudyError::InvalidInput("frozen prefix instrument order differs from generation".into()));}
        let digest = detector_prefix_fingerprint(&raw.detector_bars,bootstrap.detector_warmup_from_unix,bootstrap.next_open_unix)?;
        instruments.push(ContinuousInstrumentPrefix {instrument:instrument.clone(),bar_count:digest.bar_count,sha256:digest.sha256});
    }
    bootstrap.frozen_prefix = Some(ContinuousFrozenPrefix {version:1,from_open_unix:bootstrap.detector_warmup_from_unix,to_open_unix:bootstrap.next_open_unix,instruments});
    Ok(bootstrap)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousCellDiagnostics {
    pub tp_pct: f64,
    pub sl_pct: f64,
    pub future_entry_count: usize,
    pub missing_entry_count: usize,
    pub right_censored_count: usize,
    pub observation_gap_count: usize,
    pub horizon_expired_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousEvaluation {
    /// In this new path unclosedCount means observed horizon-expired only;
    /// censored/gapped opened entries are reported separately below.
    pub evaluation: CandidateEvaluation,
    pub diagnostics: Vec<ContinuousCellDiagnostics>,
}

/// The caller supplies the already selected FINAL frozen pair. This opt-in
/// capture does not select/rank a cell or change any admission/scientific value.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousCaptureCell {
    pub tp_pct: f64,
    pub sl_pct: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousSelectedDaily {
    pub tp_pct: f64,
    pub sl_pct: f64,
    pub points: Vec<UtcDailyInput>,
}

/// Version 1 denotes the original historical CLOSE-entry classifier: entry at
/// the shifted candle's close, scan from the next minute, original frozen cutoff
/// and causal/gap rules. It must never denote the actual OPEN-entry evaluator.
pub const CONTINUOUS_SELECTED_MINUTES_VERSION: u32 = 1;
pub const CONTINUOUS_SELECTED_MINUTES_EVALUATOR: &str = "original-historical-close-1";
/// Manual clustering/maturity and gap handling remain those of evaluation.rs.
/// Only the scalar minute accumulator is shared with continuous capture.
pub const MANUAL_SELECTED_MINUTES_EVALUATOR: &str = "original-manual-close-1";

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousSelectedMinute {
    /// Original signal close, NOT shifted entry or the trade's exit timestamp.
    pub signal_close_unix: i64,
    pub sum_r: f64,
    pub closed_count: u64,
    pub tp_count: u64,
    pub sl_count: u64,
}

/// Separate display-source ledger, never inserted into a sealed expectancy
/// artifact or scientific evaluation. Some(empty) is a completed capture with
/// no closed outcomes; None means capture was not requested. The selected matrix
/// cell independently proves completeness by exact TP/SL/count conservation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinuousSelectedMinutes {
    pub version: u32,
    pub evaluator: String,
    pub tp_pct: f64,
    pub sl_pct: f64,
    /// Sorted unique signal-close instants, sparse and closed-only. Zero sum R
    /// with positive closed_count is an observed result, never a missing point.
    pub points: Vec<ContinuousSelectedMinute>,
    /// New manual captures retain scientific setup-count weights separately
    /// from the closed-only observed minute ledger. Old checkpoints stay valid.
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub model_daily: Option<Vec<UtcDailyInput>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapturedContinuousAnalysis {
    pub evaluation: ContinuousEvaluation,
    pub selected_daily: Option<ContinuousSelectedDaily>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_minutes: Option<ContinuousSelectedMinutes>,
}

#[derive(Default, Clone, Copy)]
struct DailyCaptureBucket {
    rows: u64,
    tp: u64,
    sl: u64,
    sum_r: f64,
}

/// One analysis owns these dense, bounded counters. They retain neither input
/// candles nor setup references. Missing dates are omitted on finish; a date
/// with rows but no observed closes is retained as mean_r=None (line break).
/// None on all search/trial paths allocates nothing. Drop frees cancellation,
/// deadline and failure state; no global/per-instrument cache survives a call.
struct SelectedDailyCapture {
    pair: ContinuousCaptureCell,
    cell_index: usize,
    origin: i64,
    to_unix: i64,
    days: Vec<DailyCaptureBucket>,
}

impl SelectedDailyCapture {
    fn new(spec: &StudyRequest, pair: ContinuousCaptureCell, working_base: usize, limits: &StudyLimits) -> Result<Self, StudyError> {
        spec.to_unix.checked_sub(spec.from_unix)
            .filter(|duration| *duration > 0 && *duration <= EXPECTANCY_MAX_PERIOD_DAYS * UTC_DAY_SECONDS)
            .ok_or_else(|| invalid("selected daily capture exceeds permitted research period"))?;
        let tp = spec.tp_levels.iter().position(|level| *level == pair.tp_pct);
        let sl = spec.sl_levels.iter().position(|level| *level == pair.sl_pct);
        let (Some(tp), Some(sl)) = (tp, sl) else {
            return Err(invalid("selected daily capture pair is outside original axes"));
        };
        if !(pair.tp_pct / pair.sl_pct).is_finite() {
            return Err(invalid("selected daily capture R must be finite"));
        }
        let origin = utc_midnight_unix(spec.from_unix)
            .map_err(|_| invalid("invalid selected daily capture UTC origin"))?;
        let count = ((spec.to_unix - 1 - origin) / UTC_DAY_SECONDS + 1) as usize;
        limit("selected_daily_points", count, EXPECTANCY_MAX_POINTS)?;
        let capture_bytes = count.saturating_mul(size_of::<DailyCaptureBucket>() + size_of::<UtcDailyInput>())
            .saturating_add(size_of::<Self>() + size_of::<ContinuousSelectedDaily>());
        limit("continuous_working_bytes", working_base.saturating_add(capture_bytes), limits.max_working_bytes)?;
        Ok(Self { pair, cell_index: tp * spec.sl_levels.len() + sl, origin,
            to_unix: spec.to_unix, days: vec![DailyCaptureBucket::default(); count] })
    }

    fn working_bytes(&self) -> usize {
        // Reserve dense scratch AND the maximum compact output simultaneously.
        // Output has exact capacity; neither Vec grows beyond touched days.
        self.days.len().saturating_mul(size_of::<DailyCaptureBucket>() + size_of::<UtcDailyInput>())
            .saturating_add(size_of::<Self>() + size_of::<ContinuousSelectedDaily>())
    }

    fn record(&mut self, signal_close: i64, before: (usize, usize), after: &MatrixCell) -> Result<(), StudyError> {
        let tp = after.tp_count.checked_sub(before.0);
        let sl = after.sl_count.checked_sub(before.1);
        let (Some(tp), Some(sl)) = (tp, sl) else {
            return Err(StudyError::InvalidInput("selected daily counter moved backwards".into()));
        };
        if tp + sl > 1 || signal_close < self.origin || signal_close >= self.to_unix {
            return Err(StudyError::InvalidInput("invalid selected daily outcome delta/time".into()));
        }
        let day = ((signal_close - self.origin) / UTC_DAY_SECONDS) as usize;
        let bucket = &mut self.days[day];
        bucket.rows += 1;
        bucket.tp += tp as u64;
        bucket.sl += sl as u64;
        if tp == 1 { bucket.sum_r += self.pair.tp_pct / self.pair.sl_pct; }
        if sl == 1 { bucket.sum_r -= 1.0; }
        if !bucket.sum_r.is_finite() {
            return Err(StudyError::InvalidInput("nonfinite selected daily outcome sum".into()));
        }
        Ok(())
    }

    fn finish(self, matrix: &[MatrixCell], control: &Control<'_>) -> Result<Option<ContinuousSelectedDaily>, StudyError> {
        let mut points = Vec::with_capacity(self.days.len());
        let (mut tp, mut sl) = (0u64, 0u64);
        for (index, bucket) in self.days.into_iter().enumerate() {
            if index % 128 == 0 && control.stopped() { return Ok(None); }
            tp += bucket.tp; sl += bucket.sl;
            if bucket.rows > 0 {
                let closed = bucket.tp + bucket.sl;
                points.push(UtcDailyInput { day_start_unix: self.origin + index as i64 * UTC_DAY_SECONDS,
                    row_count: bucket.rows, tp_count: bucket.tp, sl_count: bucket.sl,
                    mean_r: (closed > 0).then(|| bucket.sum_r / closed as f64) });
            }
        }
        let cell = &matrix[self.cell_index];
        if (tp, sl) != (cell.tp_count as u64, cell.sl_count as u64) {
            return Err(StudyError::InvalidInput("selected daily capture differs from final cell counts".into()));
        }
        Ok(Some(ContinuousSelectedDaily { tp_pct: self.pair.tp_pct, sl_pct: self.pair.sl_pct, points }))
    }
}

// One analysis owns the preallocated scalar-only vector. Events and unique
// instants are both bounded by the ORIGINAL replay's setup count, admitted under
// max_setups_per_candidate (normally 100k), never an actual-job candle limit.
// Sorting/folding reuse this allocation; no candle/setup references escape. All
// cancellation/error paths drop it, and successful ownership moves to the DTO.
pub(crate) struct SelectedMinuteCapture {
    pair: ContinuousCaptureCell,
    pub(crate) cell_index: usize,
    capacity: usize,
    points: Vec<ContinuousSelectedMinute>,
    evaluator: &'static str,
    model_daily: Option<SelectedDailyCapture>,
}

impl SelectedMinuteCapture {
    // Conservative JSON maximum including field names and worst-case i64/u64/
    // finite-f64 spellings. Reserve serialization output alongside working RAM;
    // there is no unbudgeted second event/output vector during compaction.
    const JSON_POINT_BYTES: usize = 256;
    const JSON_HEADER_BYTES: usize = 256;

    fn new(
        daily: &SelectedDailyCapture,
        capacity: usize,
        working_base: usize,
        limits: &StudyLimits,
    ) -> Result<Self, StudyError> {
        limit("selected_minute_points", capacity, limits.max_setups_per_candidate)?;
        let bytes = Self::budget_bytes(capacity);
        limit(
            "selected_minute_output_bytes",
            Self::output_bytes(capacity),
            limits.max_working_bytes,
        )?;
        limit("continuous_working_bytes", working_base.saturating_add(bytes), limits.max_working_bytes)?;
        Ok(Self {
            pair: daily.pair,
            cell_index: daily.cell_index,
            capacity,
            points: Vec::with_capacity(capacity),
            evaluator: CONTINUOUS_SELECTED_MINUTES_EVALUATOR,
            model_daily: None,
        })
    }

    pub(crate) fn manual(spec:&StudyRequest,pair:ContinuousCaptureCell,capacity:usize,limits:&StudyLimits)->Result<Self,StudyError> {
        let tp=spec.tp_levels.iter().position(|v|*v==pair.tp_pct);
        let sl=spec.sl_levels.iter().position(|v|*v==pair.sl_pct);
        let (Some(tp),Some(sl))=(tp,sl) else {return Err(invalid("manual selected minute pair is outside original axes"));};
        if !(pair.tp_pct/pair.sl_pct).is_finite() {return Err(invalid("manual selected minute R must be finite"));}
        limit("selected_minute_points",capacity,limits.max_setups_per_candidate.min(100_000))?;
        limit("manual_minute_working_bytes",Self::manual_budget_bytes(spec,capacity)?,limits.max_working_bytes)?;
        let model_daily=SelectedDailyCapture::new(spec,pair,Self::budget_bytes(capacity),limits)?;
        Ok(Self{pair,cell_index:tp*spec.sl_levels.len()+sl,capacity,points:Vec::with_capacity(capacity),evaluator:MANUAL_SELECTED_MINUTES_EVALUATOR,model_daily:Some(model_daily)})
    }

    pub(crate) fn working_bytes(&self)->usize {Self::budget_bytes(self.capacity).saturating_add(self.model_daily.as_ref().map_or(0,|daily|
        daily.working_bytes().saturating_add(daily.days.len().saturating_mul(Self::JSON_POINT_BYTES)).saturating_add(Self::JSON_HEADER_BYTES)))}

    /// The retained incumbent and its replacement each own both the original
    /// minutes and scientific daily weights, including serialization scratch.
    pub(crate) fn manual_budget_bytes(spec:&StudyRequest,capacity:usize)->Result<usize,StudyError> {
        let origin=utc_midnight_unix(spec.from_unix).map_err(|_|invalid("invalid manual daily origin"))?;
        let days=spec.to_unix.checked_sub(1).and_then(|last|last.checked_sub(origin))
            .filter(|span|*span>=0).map(|span|(span/UTC_DAY_SECONDS+1) as usize).ok_or_else(||invalid("invalid manual daily period"))?;
        limit("selected_daily_points",days,EXPECTANCY_MAX_POINTS)?;
        Ok(Self::budget_bytes(capacity).saturating_add(days.saturating_mul(size_of::<DailyCaptureBucket>()+size_of::<UtcDailyInput>()+Self::JSON_POINT_BYTES))
            .saturating_add(size_of::<SelectedDailyCapture>()+size_of::<ContinuousSelectedDaily>()+Self::JSON_HEADER_BYTES))
    }

    pub(crate) fn record_model(&mut self,signal:i64,before:(usize,usize),after:&MatrixCell,eligible:bool)->Result<(),StudyError> {
        if eligible && let Some(daily)=&mut self.model_daily {daily.record(signal,before,after)?;}
        Ok(())
    }

    fn output_bytes(capacity: usize) -> usize {
        capacity.saturating_mul(Self::JSON_POINT_BYTES).saturating_add(Self::JSON_HEADER_BYTES)
    }

    pub(crate) fn budget_bytes(capacity: usize) -> usize {
        capacity.saturating_mul(size_of::<ContinuousSelectedMinute>())
            .saturating_add(size_of::<Self>() + size_of::<ContinuousSelectedMinutes>())
            .saturating_add(Self::output_bytes(capacity))
    }

    pub(crate) fn record(&mut self, signal_close: i64, before: (usize, usize), after: &MatrixCell) -> Result<(), StudyError> {
        let tp = after.tp_count.checked_sub(before.0);
        let sl = after.sl_count.checked_sub(before.1);
        let (Some(tp), Some(sl)) = (tp, sl) else {
            return Err(invalid("selected minute counter moved backwards"));
        };
        if tp > 1 || sl > 1 || tp + sl > 1 || signal_close % 60 != 0 {
            return Err(invalid("invalid selected minute outcome delta/time"));
        }
        if tp + sl == 0 { return Ok(()); }
        limit("selected_minute_points", self.points.len().saturating_add(1), self.capacity)?;
        let sum_r = if tp == 1 { self.pair.tp_pct / self.pair.sl_pct } else { -1.0 };
        self.points.push(ContinuousSelectedMinute {
            signal_close_unix: signal_close,
            sum_r,
            closed_count: 1,
            tp_count: tp as u64,
            sl_count: sl as u64,
        });
        Ok(())
    }

    pub(crate) fn finish(mut self, matrix: &[MatrixCell], control: &Control<'_>) -> Result<Option<ContinuousSelectedMinutes>, StudyError> {
        if control.stopped() { return Ok(None); }
        // In-place, allocation-free bounded sort. Cancellation is checked before
        // and after it and every 128 events while folding, never returning a
        // partial ledger. Equal timestamps need no source/instrument tie-break.
        self.points.sort_unstable_by_key(|point| point.signal_close_unix);
        let (mut written, mut tp, mut sl, mut sum_r) = (0usize, 0u64, 0u64, 0.0);
        for index in 0..self.points.len() {
            if index % 128 == 0 && control.stopped() { return Ok(None); }
            let point = self.points[index];
            tp += point.tp_count;
            sl += point.sl_count;
            sum_r += point.sum_r;
            if written > 0 && self.points[written - 1].signal_close_unix == point.signal_close_unix {
                let previous = &mut self.points[written - 1];
                previous.sum_r += point.sum_r;
                previous.closed_count += point.closed_count;
                previous.tp_count += point.tp_count;
                previous.sl_count += point.sl_count;
            } else {
                self.points[written] = point;
                written += 1;
            }
        }
        self.points.truncate(written);
        let cell = &matrix[self.cell_index];
        if (tp, sl, tp + sl) != (cell.tp_count as u64, cell.sl_count as u64, cell.closed_count as u64) {
            return Err(invalid("selected minute capture differs from final cell counts"));
        }
        // Reordering/folding fractional R can change the final few FP bits.
        // Counts are exact; only sum R permits 1e-10 * max(1, total absolute R).
        let positive_r = tp as f64 * (self.pair.tp_pct / self.pair.sl_pct);
        let tolerance = 1e-10 * (positive_r + sl as f64).max(1.0);
        let folded_r: f64 = self.points.iter().map(|point| point.sum_r).sum();
        if !sum_r.is_finite() || !folded_r.is_finite()
            || (sum_r - (positive_r - sl as f64)).abs() > tolerance
            || (folded_r - sum_r).abs() > tolerance
        {
            return Err(invalid("selected minute capture violates R conservation"));
        }
        if control.stopped() { return Ok(None); }
        let model_daily=match self.model_daily.take() {
            Some(daily)=>match daily.finish(matrix,control)? {Some(daily)=>Some(daily.points),None=>return Ok(None)},
            None=>None,
        };
        Ok(Some(ContinuousSelectedMinutes {
            version: CONTINUOUS_SELECTED_MINUTES_VERSION,
            evaluator: self.evaluator.into(),
            tp_pct: self.pair.tp_pct,
            sl_pct: self.pair.sl_pct,
            points: self.points,
            model_daily,
        }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RobustCell {
    pub tp_pct: f64,
    pub sl_pct: f64,
    pub raw_r: f64,
    pub mean_r: f64,
    pub robust_score: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forecast_r: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forecast_matrix_r: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blend_r: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blend_matrix_r: Option<f64>,
}

pub fn validate_continuous_request(
    spec: &StudyRequest,
    context: ContinuousContext,
) -> Result<(), StudyError> {
    validate_request_mode(
        spec,
        &default_parameter_descriptors(&spec.algorithm_id)?,
        true,
    )?;
    validate_continuous_context(spec, context)
}

pub(crate) fn validate_continuous_context(spec: &StudyRequest, context: ContinuousContext) -> Result<(), StudyError> {
    if spec.setup_maturity != 0.0 {
        return Err(invalid("continuous maturity must be locked at zero"));
    }
    if context.observation_cutoff < 0
        || context.observation_cutoff % 60 != 0
        || context.observation_cutoff > spec.to_unix
    {
        return Err(invalid(
            "observationCutoff must be a closed minute <= actual start",
        ));
    }
    Ok(())
}

// A fixed causal prehistory span covers every allowed cluster gap and cooldown.
// Every candidate still has its OWN baseline-length detector warmup before it.
fn bootstrap_minutes(spec: &StudyRequest) -> i64 {
    let enabled = spec.analytics_params.cluster_enabled
        || spec
            .analytics_search
            .get("clusterEnabled")
            .is_some_and(|values| values.iter().any(|value| value.as_bool() == Some(true)));
    let gap = if enabled {
        spec.analytics_search
            .get("clusterGapMinutes")
            .into_iter()
            .flatten()
            .filter_map(|value| value.as_i64())
            .fold(spec.analytics_params.cluster_gap_minutes, i64::max)
    } else {
        0
    };
    let cooldown = spec
        .algorithm_search
        .get("cooldownMinutes")
        .into_iter()
        .flatten()
        .filter_map(|value| value.as_i64())
        .fold(
            spec.algorithm_params["cooldownMinutes"]
                .as_i64()
                .unwrap_or(0),
            i64::max,
        );
    gap + cooldown
}

fn first_signal_open(spec: &StudyRequest) -> i64 {
    ((spec.from_unix + 59) / 60) * 60 - 60
}

fn detector_warmup_from(spec: &StudyRequest, required_minutes: i64) -> i64 {
    first_signal_open(spec) - (required_minutes + bootstrap_minutes(spec)) * 60
}

fn detector_export_to_open(spec: &StudyRequest, context: ContinuousContext) -> i64 {
    ((spec.to_unix - 1) / 60 * 60).min(context.observation_cutoff)
}

/// Extract this once BEFORE dropping the materialized replay; persist it next
/// to the winner, not inside each recommendation or duplicated raw setup JSON.
///
/// Worker mapping: bootstrap_from_unix = detector_warmup_from_unix;
/// initial_state = { next_open_unix, this instrument's two raw seeds };
/// emit_from_close_unix = emit_from_close_unix. Attach generation_id outside
/// this pure layer. Resume rebuilds max(bootstrap_from, next_open-required*60+60)
/// through next_open using the SAME frozen/revalidated prefix, without emitting
/// or advancing raw seeds for that prefix. Then process next_open onwards.
/// These scalar seeds are not a serialized detector window: a changed/repaired
/// prefix cannot silently be called an exact reconstruction of frozen state.
pub fn continuous_bootstrap(
    spec: &StudyRequest,
    replay: &ContinuousReplay,
) -> Result<ContinuousBootstrap, StudyError> {
    validate_continuous_request(spec, replay.context)?;
    let params = parse_params(&spec.algorithm_id, &replay.params)?;
    if replay.from_unix != spec.from_unix
        || replay.to_unix != spec.to_unix
        || replay.provenance.optimizer_version != CONTINUOUS_OPTIMIZER_VERSION
        || replay.provenance.seed != spec.seed
        || replay.provenance.snapshot_hash.is_empty()
        || replay.provenance.snapshot_hash.len() > 256
        || replay.provenance.captured_at.is_empty()
        || replay.provenance.captured_at.len() > 64
        || replay.instruments.len() != spec.instruments.len()
    {
        return Err(StudyError::InvalidInput(
            "bootstrap differs from original continuous scope/provenance".into(),
        ));
    }
    let next_open_unix = detector_export_to_open(spec, replay.context);
    let mut instruments = Vec::with_capacity(spec.instruments.len());
    for (raw, instrument) in replay.instruments.iter().zip(&spec.instruments) {
        let expected_last = raw
            .setups
            .last()
            .map(|setup| setup.close_time_unix)
            .or(raw.previous_raw_close_unix);
        if &raw.instrument != instrument
            || raw
                .previous_raw_close_unix
                .is_some_and(|time| time >= spec.from_unix)
            || raw.last_raw_close_unix != expected_last
            || expected_last.is_some_and(|time| {
                time < 0
                    || time % 60 != 0
                    || time > replay.context.observation_cutoff
                    || time - 60 >= next_open_unix
            })
        {
            return Err(StudyError::InvalidInput(
                "invalid materialized bootstrap raw seed".into(),
            ));
        }
        instruments.push(ContinuousInstrumentBootstrap {
            instrument: instrument.clone(),
            last_raw_open_unix: expected_last.map(|time| time - 60),
            last_raw_cluster_time: expected_last,
        });
    }
    Ok(ContinuousBootstrap {
        detector_warmup_from_unix: detector_warmup_from(
            spec,
            i64::from(params.baseline_long_days()) * 1440,
        ),
        export_from_unix: spec.from_unix,
        export_to_unix: spec.to_unix,
        observation_cutoff: replay.context.observation_cutoff,
        next_open_unix,
        emit_from_close_unix: replay.context.observation_cutoff + 60,
        provenance: replay.provenance.clone(),
        instruments,
        frozen_prefix: None,
    })
}

/// Strict OPEN-time read envelope; unlike one-shot, it never extends beyond
/// observationCutoff. Call before acquiring the one frozen StudyInput.
pub fn required_continuous_input_bounds(
    spec: &StudyRequest,
    context: ContinuousContext,
) -> Result<InputBounds, StudyError> {
    validate_continuous_request(spec, context)?;
    let mut bounds = crate::validation::input_bounds_inner(spec)?;
    bounds.max_warmup_minutes += bootstrap_minutes(spec);
    bounds.candles_from_unix = first_signal_open(spec);
    bounds.detector_from_unix = bounds.candles_from_unix - bounds.max_warmup_minutes * 60;
    bounds.detector_to_unix = detector_export_to_open(spec, context);
    bounds.candles_to_unix = context.observation_cutoff;
    bounds.from_unix = bounds.detector_from_unix;
    bounds.to_unix = context.observation_cutoff;
    Ok(bounds)
}

pub(crate) fn validate_frozen_cutoff(
    input: &StudyInput,
    context: ContinuousContext,
    cancel: &CancelToken,
) -> Result<bool, StudyError> {
    for data in &input.instruments {
        if cancel.is_cancelled() {
            return Ok(false);
        }
        // validate_input establishes ascending order. Last items suffice.
        if data.detector_bars.last().is_some_and(|bar| {
            bar.open_time_unix
                .checked_add(60)
                .is_none_or(|close| close > context.observation_cutoff)
        }) || data.candles.last().is_some_and(|bar| {
            bar.open_time_unix
                .checked_add(60)
                .is_none_or(|close| close > context.observation_cutoff)
        }) {
            return Err(StudyError::InvalidInput(
                "snapshot contains a candle closing after observationCutoff".into(),
            ));
        }
    }
    Ok(true)
}

fn replay_bytes<S>(replay: &ContinuousReplay<S>, setup_bytes: usize) -> usize {
    // Conservatively reserve Vec growth, parameter/detail strings and identity
    // buffers. All source string sizes were bounded by input/module validation.
    replay.instruments.iter().fold(
        4096 + replay.instruments.capacity() * (size_of::<ContinuousInstrumentReplay<S>>() + 720),
        |bytes, data| {
            bytes.saturating_add(
                data.setups
                    .capacity()
                    .saturating_mul(setup_bytes),
            )
        },
    )
}

const SPIKE_SETUP_BYTES: usize = size_of::<SpikeSetup>() * 3 + 4096;

#[cfg(feature = "replay-test-support")]
#[path = "continuous_fixture.rs"]
pub mod fixture;

/// A non-blocking grant for two detector workers, held until both have joined.
pub type PairAdmission<'a> = dyn Fn(usize) -> Option<Box<dyn Send>> + Sync + 'a;

#[allow(clippy::too_many_arguments)]
pub(crate) fn materialize_inner(
    spec: &StudyRequest,
    input: &StudyInput,
    candidate: &StudyCandidate,
    context: ContinuousContext,
    limits: &StudyLimits,
    stats: &InputStats,
    control: &Control<'_>,
    pair: Option<&PairAdmission<'_>>,
) -> Result<Option<ContinuousReplay>, StudyError> {
    materialize_with_factory(spec, input, candidate, context, limits, stats, control, numeric_pass, pair)
}

fn numeric_pass(params: &AlgorithmParams) -> Result<impl FnMut(&DetectorBar) -> Result<(PushStatus, Option<SpikeSetup>), StudyError> + use<>, StudyError> {
    let mut detector = create_numeric_detector(params.clone(), None)
        .map_err(|error| StudyError::Detector(error.to_string()))?;
    Ok(move |bar: &DetectorBar| {
        let pushed = detector.push(bar).map_err(|error| StudyError::Detector(error.to_string()))?;
        Ok((pushed.status, pushed.setup))
    })
}

#[allow(clippy::too_many_arguments)]
fn materialize_with_factory<F, D>(
    spec: &StudyRequest,
    input: &StudyInput,
    candidate: &StudyCandidate,
    context: ContinuousContext,
    limits: &StudyLimits,
    stats: &InputStats,
    control: &Control<'_>,
    factory: F, pair: Option<&PairAdmission<'_>>,
) -> Result<Option<ContinuousReplay>, StudyError>
where
    F: Fn(&AlgorithmParams) -> Result<D, StudyError> + Sync,
    D: FnMut(&DetectorBar) -> Result<(PushStatus, Option<SpikeSetup>), StudyError>,
{
    let params = parse_params(&spec.algorithm_id, &candidate.params)?;
    numerical_budget(&params, stats)?;
    let required = i64::from(params.baseline_long_days()) * 1440;
    let detector_bytes =
        (required as usize + 1) * 128 + (params.window_minutes() as usize + 1) * 128;
    materialize_detector_pass(spec, input, candidate, context, limits, control,
        detector_warmup_from(spec, required), detector_bytes, SPIKE_SETUP_BYTES,
        || factory(&params), |setup| Ok(setup.close_time_unix), pair)
}

#[allow(clippy::too_many_arguments)]
fn materialize_detector_pass<S, D>(
    spec: &StudyRequest, input: &StudyInput, candidate: &StudyCandidate,
    context: ContinuousContext, limits: &StudyLimits, control: &Control<'_>,
    warmup_from: i64, detector_bytes: usize, setup_bytes: usize,
    factory: impl Fn() -> Result<D, StudyError> + Sync, close_time: impl Fn(&S) -> Result<i64, StudyError> + Sync,
    pair: Option<&PairAdmission<'_>>,
) -> Result<Option<ContinuousReplay<S>>, StudyError>
where S: Send, D: FnMut(&DetectorBar) -> Result<(PushStatus, Option<S>), StudyError>,
{
    let matrix_bytes = spec.tp_levels.len() * spec.sl_levels.len() * 256;
    limit(
        "continuous_working_bytes",
        detector_bytes.saturating_add(matrix_bytes).saturating_add(
            spec.instruments.len() * (size_of::<ContinuousInstrumentReplay<S>>() + 720) + 4096,
        ),
        limits.max_working_bytes,
    )?;
    let mut replay = ContinuousReplay {
        from_unix: spec.from_unix,
        to_unix: spec.to_unix,
        context,
        params: candidate.params.clone(),
        provenance: Provenance {
            optimizer_version: CONTINUOUS_OPTIMIZER_VERSION.into(),
            seed: spec.seed,
            snapshot_hash: input.snapshot_hash.clone(),
            captured_at: input.captured_at.clone(),
        },
        instruments: Vec::with_capacity(spec.instruments.len()),
    };
    let first_open = first_signal_open(spec);
    let to_open = detector_export_to_open(spec, context);
    let evaluate = |identity: &StudyInstrument, prior_setups: usize, retained: usize|
        -> Result<Option<ContinuousInstrumentReplay<S>>, StudyError> {
        if control.stopped() {
            return Ok(None);
        }
        let data = input
            .instruments
            .iter()
            .find(|data| &data.instrument == identity)
            .expect("validated scope");
        let mut detector = factory()?;
        let mut result = ContinuousInstrumentReplay {
            instrument: identity.clone(),
            setups: Vec::new(),
            previous_raw_close_unix: None,
            last_raw_close_unix: None,
            evaluated_minutes: 0,
            warmup_minutes: 0,
        };
        let start = data
            .detector_bars
            .partition_point(|bar| bar.open_time_unix < warmup_from);
        for (offset, bar) in data.detector_bars[start..].iter().enumerate() {
            if offset % 64 == 0 && control.stopped() {
                return Ok(None);
            }
            if bar.open_time_unix >= to_open {
                break;
            }
            let (status, setup) = detector(bar)?;
            if status == PushStatus::Warmup {
                result.warmup_minutes += 1;
            }
            if bar.open_time_unix >= first_open && status == PushStatus::Evaluated {
                result.evaluated_minutes += 1;
            }
            if let Some(setup) = setup {
                let close = close_time(&setup)?;
                result.last_raw_close_unix = Some(close);
                if close < spec.from_unix {
                    result.previous_raw_close_unix = Some(close);
                } else {
                    limit(
                        "setups_per_candidate",
                        prior_setups + result.setups.len() + 1,
                        limits.max_setups_per_candidate,
                    )?;
                    let next_capacity = if result.setups.len() == result.setups.capacity() {
                        result.setups.capacity().max(4).saturating_mul(2)
                    } else {
                        result.setups.capacity()
                    };
                    let bytes = retained.saturating_add(
                        next_capacity.saturating_mul(setup_bytes),
                    );
                    limit(
                        "continuous_working_bytes",
                        bytes.saturating_add(detector_bytes + matrix_bytes),
                        limits.max_working_bytes,
                    )?;
                    result.setups.push(setup);
                }
            }
        }
        Ok(Some(result))
    };
    // Completed buffers no longer grow. Account for their capacity once in scope order.
    let mut retained = replay_bytes(&replay, setup_bytes);
    let mut setup_count = 0;
    let mut remaining = spec.instruments.as_slice();
    while let Some((identity, rest)) = remaining.split_first() {
        if control.stopped() { return Ok(None); }
        // Split only unspent scratch. A skewed pair retries in original order
        // without committing speculative rows or changing checkpoint counters.
        let free = limits.max_working_bytes.saturating_sub(retained.saturating_add(matrix_bytes));
        if let Some((second, tail)) = rest.split_first()
            && free / 2 >= detector_bytes
            && let Some(_grant) = pair.and_then(|acquire| acquire(limits.max_working_bytes))
        {
            let reserved = retained + free.div_ceil(2);
            let reserved_setups = setup_count + (limits.max_setups_per_candidate - setup_count).div_ceil(2);
            let results = std::thread::scope(|scope| {
                let worker = std::thread::Builder::new().spawn_scoped(scope, || evaluate(second, reserved_setups, reserved)).ok()?;
                let first = evaluate(identity, reserved_setups, reserved);
                Some((first, worker.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic))))
            });
            match results {
                Some((Ok(Some(left)), Ok(Some(right)))) => {
                    control.detector_passes.fetch_add(2, Ordering::Relaxed);
                    for row in [left, right] {
                        setup_count += row.setups.len();
                        retained = retained.saturating_add(row.setups.capacity().saturating_mul(setup_bytes));
                        replay.instruments.push(row);
                    }
                    remaining = tail;
                    continue;
                }
                None | Some((Err(StudyError::ResourceLimit { .. }), _))
                    | Some((Ok(Some(_)), Err(StudyError::ResourceLimit { .. }))) => {}
                Some((Err(error), _)) | Some((Ok(Some(_)), Err(error))) => return Err(error),
                _ => return Ok(None),
            }
        }
        if control.stopped() { return Ok(None); }
        control.detector_passes.fetch_add(1, Ordering::Relaxed);
        let Some(result) = evaluate(identity, setup_count, retained)? else { return Ok(None) };
        remaining = rest;
        setup_count += result.setups.len();
        retained = retained.saturating_add(result.setups.capacity().saturating_mul(setup_bytes));
        replay.instruments.push(result);
    }
    Ok(Some(replay))
}

/// Materialize actual raw service replay output; caller persists it before
/// calling analyze_continuous. None means cancelled/deadline, NOT a partial set.
pub fn materialize_continuous(
    spec: &StudyRequest,
    input: &StudyInput,
    candidate: &StudyCandidate,
    context: ContinuousContext,
    limits: &StudyLimits,
    cancel: &CancelToken,
) -> Result<Option<ContinuousReplay>, StudyError> {
    materialize_continuous_with_factory(spec, input, candidate, context, limits, cancel, numeric_pass)
}

#[cfg(feature = "replay-test-support")]
pub fn materialize_continuous_fixture<F, D>(
    spec: &StudyRequest, input: &StudyInput, candidate: &StudyCandidate, context: ContinuousContext,
    limits: &StudyLimits, cancel: &CancelToken, identity: (&str, &str), factory: F,
) -> Result<Option<ContinuousReplay>, StudyError>
where
    F: Fn(&AlgorithmParams) -> Result<D, StudyError> + Sync,
    D: FnMut(&DetectorBar) -> Result<(PushStatus, Option<SpikeSetup>), StudyError>,
{
    if identity != (spec.algorithm_id.as_str(), spec.algorithm_version.as_str()) {
        return Err(invalid("fixture detector identity does not match stored winner"));
    }
    materialize_continuous_with_factory(spec, input, candidate, context, limits, cancel, factory)
}

fn materialize_continuous_with_factory<F, D>(
    spec: &StudyRequest, input: &StudyInput, candidate: &StudyCandidate, context: ContinuousContext,
    limits: &StudyLimits, cancel: &CancelToken, factory: F,
) -> Result<Option<ContinuousReplay>, StudyError>
where
    F: Fn(&AlgorithmParams) -> Result<D, StudyError> + Sync,
    D: FnMut(&DetectorBar) -> Result<(PushStatus, Option<SpikeSetup>), StudyError>,
{
    validate_continuous_request(spec, context)?;
    validate_analytics(&candidate.analytics)?;
    let Some(stats) = validate_input(spec, input, limits, cancel)? else {
        return Ok(None);
    };
    if !validate_frozen_cutoff(input, context, cancel)? {
        return Ok(None);
    }
    let passes = AtomicUsize::new(0);
    let control = Control {
        cancel,
        deadline: Instant::now() + Duration::from_secs(spec.max_seconds),
        detector_passes: &passes,
    };
    materialize_with_factory(spec, input, candidate, context, limits, &stats, &control, factory, None)
}

// Contiguous evidence is required up to a touch. A later observed TP must not
// fabricate an outcome over an earlier missing minute that could have hit SL.
// TODO: fuse this cancellable evidence walk into the shared first-hit scan if
// production profiling shows the extra horizon pass dominates trial cost.
#[allow(clippy::too_many_arguments)]
fn accumulate_observed(
    spec: &StudyRequest,
    analytics: &AnalyticsParams,
    data: &InstrumentInput,
    setup: &AnalyticsSetup,
    context: ContinuousContext,
    evaluation: &mut ContinuousEvaluation,
    control: &Control<'_>,
    daily: Option<&mut DailyMatrix>,
) -> bool {
    let entry_open = setup.open_time_unix + analytics.time_shift_minutes * 60;
    let mut end_index = data.candles.len();
    let mut gap = false;
    let mut expired = false;
    let entry = find_candle_by_open_time(&data.candles, entry_open);
    if let Some(entry) = entry {
        let mut expected = entry.open_time_unix + 60;
        let end = expected + spec.horizon_minutes * 60;
        let start = data
            .candles
            .partition_point(|bar| bar.open_time_unix < expected);
        for (index, candle) in data.candles.iter().enumerate().skip(start) {
            if index % 128 == 0 && control.stopped() {
                return false;
            }
            if expected >= end {
                end_index = index;
                break;
            }
            if candle.open_time_unix != expected {
                gap = true;
                end_index = index;
                break;
            }
            expected += 60;
        }
        // A gap before the common cutoff is missing evidence, not merely the
        // expected future beyond it. Candles are already cutoff-validated.
        if expected < end && expected + 60 <= context.observation_cutoff {
            gap = true;
        }
        expired = expected >= end;
    }
    let before: Vec<_> = evaluation
        .evaluation
        .matrix
        .iter()
        .map(|cell| cell.unclosed_count)
        .collect();
    if !accumulate_setup_with_daily(
        spec,
        analytics,
        &data.candles[..end_index],
        setup,
        &mut evaluation.evaluation.matrix,
        &mut evaluation.evaluation.summary.selected_setup_count,
        control,
        daily,
    ) {
        return false;
    }
    for ((cell, diagnostic), before) in evaluation
        .evaluation
        .matrix
        .iter_mut()
        .zip(&mut evaluation.diagnostics)
        .zip(before)
    {
        if entry.is_none() {
            if entry_open + 60 > context.observation_cutoff {
                diagnostic.future_entry_count += 1;
            } else {
                diagnostic.missing_entry_count += 1;
            }
        } else if cell.unclosed_count > before {
            if expired {
                diagnostic.horizon_expired_count += 1;
            } else {
                cell.unclosed_count -= 1;
                if gap {
                    diagnostic.observation_gap_count += 1;
                } else {
                    diagnostic.right_censored_count += 1;
                }
            }
        }
    }
    true
}

pub(crate) fn analyze_inner(
    spec: &StudyRequest,
    input: &StudyInput,
    replay: &ContinuousReplay,
    candidate: &StudyCandidate,
    limits: &StudyLimits,
    control: &Control<'_>,
) -> Result<Option<ContinuousEvaluation>, StudyError> {
    // Mean search paths never allocate daily capture; forecast trials own their
    // bounded all-cell buckets independently of final selected-pair reporting.
    Ok(analyze_inner_with_daily(spec, input, replay, candidate, limits, control, None)?
        .map(|result| result.evaluation))
}

fn analyze_inner_with_daily(
    spec: &StudyRequest,
    input: &StudyInput,
    replay: &ContinuousReplay,
    candidate: &StudyCandidate,
    limits: &StudyLimits,
    control: &Control<'_>,
    capture: Option<ContinuousCaptureCell>,
) -> Result<Option<CapturedContinuousAnalysis>, StudyError> {
    analyze_projected(spec, input, replay, candidate, limits, control, capture, SPIKE_SETUP_BYTES,
        |instrument, setup| Ok(AnalyticsSetup {
            exchange_code: instrument.exchange.clone(), category: instrument.category.clone(),
            symbol: instrument.symbol.clone(), open_time_unix: setup.open_time_unix,
            close_time_unix: setup.close_time_unix, close_price: setup.close_price.clone(),
        }))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn analyze_projected<S>(
    spec: &StudyRequest, input: &StudyInput, replay: &ContinuousReplay<S>, candidate: &StudyCandidate,
    limits: &StudyLimits, control: &Control<'_>, capture: Option<ContinuousCaptureCell>, setup_bytes: usize,
    project: impl Fn(&StudyInstrument, &S) -> Result<AnalyticsSetup, StudyError>,
) -> Result<Option<CapturedContinuousAnalysis>, StudyError> {
    if control.stopped() {
        return Ok(None);
    }
    validate_analytics(&candidate.analytics)?;
    let working_base = replay_bytes(replay, setup_bytes)
        .saturating_add(spec.tp_levels.len() * spec.sl_levels.len() * 256)
        .saturating_add(DailyMatrix::working_bytes(spec)?);
    let mut capture = capture
        .map(|pair| SelectedDailyCapture::new(spec, pair, working_base, limits))
        .transpose()?;
    let mut minutes = capture.as_ref().map(|daily| {
        let capacity = replay.instruments.iter().fold(0usize, |total, raw| total.saturating_add(raw.setups.len()));
        SelectedMinuteCapture::new(daily, capacity, working_base.saturating_add(daily.working_bytes()), limits)
    }).transpose()?;
    limit(
        "continuous_working_bytes",
        working_base.saturating_add(capture.as_ref().map_or(0, SelectedDailyCapture::working_bytes))
            .saturating_add(minutes.as_ref().map_or(0, |minutes| SelectedMinuteCapture::budget_bytes(minutes.capacity))),
        limits.max_working_bytes,
    )?;
    let mut daily = if !spec.trend_mode.is_mean() { Some(DailyMatrix::with_cutoff(spec, limits,replay.context.observation_cutoff)?) } else { None };
    let frequency = FrequencyGate::new(spec)?;
    let matrix = empty_matrix(spec);
    let diagnostics = matrix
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
        .collect();
    let mut result = ContinuousEvaluation {
        evaluation: CandidateEvaluation {
            summary: TrialSummary {
                score: None,
                setup_count: 0,
                selected_setup_count: 0,
                avg_setups_per_day: None,
                required_setup_count: frequency.required_setup_count,
                evaluated_minutes: 0,
                warmup_minutes: 0,
            },
            matrix,
        },
        diagnostics,
    };
    for raw in &replay.instruments {
        let data = input
            .instruments
            .iter()
            .find(|data| data.instrument == raw.instrument)
            .expect("validated scope");
        let mut cluster = CausalCluster::new(
            candidate.analytics.cluster_gap_minutes * 60,
            raw.previous_raw_close_unix,
        )
        .map_err(|error| StudyError::InvalidInput(error.to_string()))?;
        result.evaluation.summary.setup_count += raw.setups.len();
        result.evaluation.summary.evaluated_minutes += raw.evaluated_minutes;
        result.evaluation.summary.warmup_minutes += raw.warmup_minutes;
        for event in &raw.setups {
            if control.stopped() {
                return Ok(None);
            }
            let setup = project(&raw.instrument, event)?;
            let first = cluster
                .observe_raw(setup.close_time_unix)
                .map_err(|error| StudyError::InvalidInput(error.to_string()))?;
            if candidate.analytics.cluster_enabled && !first {
                continue;
            }
            let before = capture.as_ref().map(|capture| {
                let cell = &result.evaluation.matrix[capture.cell_index];
                (cell.tp_count, cell.sl_count, cell.price_change_filtered_count)
            });
            if !accumulate_observed(
                spec,
                &candidate.analytics,
                data,
                &setup,
                replay.context,
                &mut result,
                control,
                daily.as_mut(),
            ) {
                return Ok(None);
            }
            if let Some(capture) = &mut capture {
                let before = before.expect("capture took counters");
                let after = &result.evaluation.matrix[capture.cell_index];
                if (spec.trend_mode.is_mean() && spec.forecast.is_none()) || after.price_change_filtered_count == before.2 {
                    capture.record(setup.close_time_unix, (before.0, before.1), after)?;
                    minutes.as_mut().expect("minute capture shares daily admission")
                        .record(setup.close_time_unix, (before.0, before.1), after)?;
                }
            }
        }
    }
    for cell in &mut result.evaluation.matrix {
        if control.stopped() {
            return Ok(None);
        }
        cell.closed_count = cell.tp_count + cell.sl_count;
        if cell.closed_count > 0 {
            let mut sum = 0.0;
            for index in 0..cell.tp_count {
                if index % 256 == 0 && control.stopped() {
                    return Ok(None);
                }
                sum += cell.tp_pct;
            }
            for index in 0..cell.sl_count {
                if index % 256 == 0 && control.stopped() {
                    return Ok(None);
                }
                sum -= cell.sl_pct;
            }
            let avg = sum / cell.closed_count as f64;
            cell.avg_move_pct = Some(avg);
            cell.risk_expectancy = Some(avg / cell.sl_pct);
        }
    }
    if let Some(daily) = daily
        && !daily.apply(spec, &mut result.evaluation.matrix, control)? { return Ok(None); }
    let summary = &mut result.evaluation.summary;
    let selected = summary.selected_setup_count;
    summary.avg_setups_per_day = Some(frequency.average(selected));
    summary.score = frequency
        .accepts(selected)
        .then(|| score_matrix(&result.evaluation.matrix, spec.min_closed_per_cell))
        .flatten();
    let selected_daily = match capture {
        Some(capture) => {
            let Some(daily) = capture.finish(&result.evaluation.matrix, control)? else { return Ok(None); };
            Some(daily)
        }
        None => None,
    };
    let selected_minutes = match minutes {
        Some(minutes) => {
            let Some(minutes) = minutes.finish(&result.evaluation.matrix, control)? else { return Ok(None); };
            Some(minutes)
        }
        None => None,
    };
    Ok(Some(CapturedContinuousAnalysis { evaluation: result, selected_daily, selected_minutes }))
}

/// Recompute analytics from the materialized raw service replay and ORIGINAL
/// axes/scope. This never reads/copies a StudyBest matrix.
pub fn analyze_continuous(
    spec: &StudyRequest,
    input: &StudyInput,
    replay: &ContinuousReplay,
    candidate: &StudyCandidate,
    limits: &StudyLimits,
    cancel: &CancelToken,
) -> Result<Option<ContinuousEvaluation>, StudyError> {
    Ok(analyze_continuous_with_daily(spec, input, replay, candidate, limits, cancel, None)?
        .map(|result| result.evaluation))
}

/// Same original analysis/classifier and validation, with optional compact
/// daily outcomes and a separate versioned signal-minute ledger for the caller's
/// FINAL selected pair. Neither changes the sealed artifact. Not an ordinary-cache
/// rerun, not used by optimization trials, and not a new selection/gate.
pub fn analyze_continuous_with_daily(
    spec: &StudyRequest,
    input: &StudyInput,
    replay: &ContinuousReplay,
    candidate: &StudyCandidate,
    limits: &StudyLimits,
    cancel: &CancelToken,
    capture: Option<ContinuousCaptureCell>,
) -> Result<Option<CapturedContinuousAnalysis>, StudyError> {
    validate_continuous_request(spec, replay.context)?;
    if validate_input(spec, input, limits, cancel)?.is_none()
        || !validate_frozen_cutoff(input, replay.context, cancel)?
    {
        return Ok(None);
    }
    if replay.from_unix != spec.from_unix
        || replay.to_unix != spec.to_unix
        || replay.params != candidate.params
        || replay.provenance.snapshot_hash != input.snapshot_hash
        || replay.provenance.captured_at != input.captured_at
        || replay.provenance.seed != spec.seed
        || replay.provenance.optimizer_version != CONTINUOUS_OPTIMIZER_VERSION
        || replay.instruments.len() != spec.instruments.len()
        || replay
            .instruments
            .iter()
            .zip(&spec.instruments)
            .any(|(raw, expected)| &raw.instrument != expected)
    {
        return Err(StudyError::InvalidInput(
            "service replay differs from frozen scope/provenance".into(),
        ));
    }
    analyze_validated_continuous_with_daily(spec, input, replay, candidate, limits, cancel, capture)
}

/// Evaluate SAVED raw setups against separately identified available historical
/// candles. This is NOT an original frozen replay or a new detector run. Keep
/// original_replay.provenance immutable as the original raw-set anchor; input
/// carries the actual historical read's own fingerprint and capture time.
///
/// The caller must persist both provenances and compare outcomes/counters with
/// the saved original before publication. Equality of counts is not frozen-input
/// proof. This does not select winners, recommend or admit/revalidate profiles.
/// The inherited summary score is diagnostic, never a publication decision.
///
/// For bounded processing, pass one original instrument at a time in spec,
/// original_replay and input, with empty detector_bars. Drop that instrument's
/// candles after consuming the compact output. Preserve the original period,
/// cutoff, effective analytics, axes and known pre-period raw seed; never use
/// last_raw_close_unix or a live/end-of-period bootstrap as the initial seed.
pub fn analyze_historical_continuous_with_daily(
    spec: &StudyRequest,
    input: &StudyInput,
    original_replay: &ContinuousReplay,
    candidate: &StudyCandidate,
    limits: &StudyLimits,
    cancel: &CancelToken,
    capture: Option<ContinuousCaptureCell>,
) -> Result<Option<CapturedContinuousAnalysis>, StudyError> {
    validate_continuous_request(spec, original_replay.context)?;
    if validate_input(spec, input, limits, cancel)?.is_none()
        || !validate_frozen_cutoff(input, original_replay.context, cancel)?
    {
        return Ok(None);
    }
    if original_replay.from_unix != spec.from_unix
        || original_replay.to_unix != spec.to_unix
        || original_replay.params != candidate.params
        || original_replay.provenance.snapshot_hash.is_empty()
        || original_replay.provenance.snapshot_hash.len() > 256
        || original_replay.provenance.captured_at.is_empty()
        || original_replay.provenance.captured_at.len() > 64
        || original_replay.provenance.seed != spec.seed
        || original_replay.provenance.optimizer_version != CONTINUOUS_OPTIMIZER_VERSION
        || original_replay.instruments.len() != spec.instruments.len()
        || original_replay
            .instruments
            .iter()
            .zip(&spec.instruments)
            .any(|(raw, expected)| &raw.instrument != expected)
    {
        return Err(StudyError::InvalidInput(
            "historical raw replay differs from original scope/provenance".into(),
        ));
    }
    analyze_validated_continuous_with_daily(
        spec, input, original_replay, candidate, limits, cancel, capture,
    )
}

// Both public entries establish their DISTINCT input-provenance contract before
// sharing original raw-set validation, causal selection and outcome arithmetic.
fn analyze_validated_continuous_with_daily(
    spec: &StudyRequest,
    input: &StudyInput,
    replay: &ContinuousReplay,
    candidate: &StudyCandidate,
    limits: &StudyLimits,
    cancel: &CancelToken,
    capture: Option<ContinuousCaptureCell>,
) -> Result<Option<CapturedContinuousAnalysis>, StudyError> {
    let expected_params = parse_params(&spec.algorithm_id, &candidate.params)?;
    let mut total = 0usize;
    for raw in &replay.instruments {
        total = total.saturating_add(raw.setups.len());
        limit(
            "setups_per_candidate",
            total,
            limits.max_setups_per_candidate,
        )?;
        if raw
            .previous_raw_close_unix
            .is_some_and(|time| time >= spec.from_unix)
        {
            return Err(StudyError::InvalidInput(
                "invalid prehistory raw seed".into(),
            ));
        }
        let mut previous = raw.previous_raw_close_unix;
        for setup in &raw.setups {
            if cancel.is_cancelled() {
                return Ok(None);
            }
            if setup.algorithm_id != spec.algorithm_id
                || setup.algorithm_version != spec.algorithm_version
                || setup.close_time_unix < spec.from_unix
                || setup.close_time_unix >= spec.to_unix
                || setup.close_time_unix > replay.context.observation_cutoff
                || setup.open_time_unix.checked_add(60) != Some(setup.close_time_unix)
                || previous.is_some_and(|time| time >= setup.close_time_unix)
                || setup.params != expected_params
                || !setup
                    .close_price
                    .parse::<f64>()
                    .is_ok_and(|price| price.is_finite() && price > 0.0)
            {
                return Err(StudyError::InvalidInput(
                    "invalid materialized raw replay setup".into(),
                ));
            }
            previous = Some(setup.close_time_unix);
        }
    }
    let passes = AtomicUsize::new(0);
    let control = Control {
        cancel,
        deadline: Instant::now() + Duration::from_secs(spec.max_seconds),
        detector_passes: &passes,
    };
    analyze_inner_with_daily(spec, input, replay, candidate, limits, &control, capture)
}

pub fn evaluate_continuous(
    spec: &StudyRequest,
    input: &StudyInput,
    candidate: &StudyCandidate,
    context: ContinuousContext,
    limits: &StudyLimits,
    cancel: &CancelToken,
) -> Result<Option<ContinuousEvaluation>, StudyError> {
    let Some(replay) = materialize_continuous(spec, input, candidate, context, limits, cancel)?
    else {
        return Ok(None);
    };
    analyze_continuous(spec, input, &replay, candidate, limits, cancel)
}

pub fn search_continuous(
    spec: &StudyRequest,
    input: &StudyInput,
    context: ContinuousContext,
    limits: &StudyLimits,
    cancel: &CancelToken,
    progress: impl FnMut(StudyUpdate),
) -> Result<StudyOutcome, StudyError> {
    crate::search::run_study_mode(spec, input, limits, cancel, progress, Some(context))
}

/// None rejects the WHOLE original matrix if any cell is invalid/underpowered.
/// This ranking does not apply the separate mean-R or frequency admission gate.
/// Compatibility entry for legacy field-presence conventions. New explicit
/// recipes must use select_robust_cell_for_mode with their saved mode.
pub fn select_robust_cell(
    matrix: &[MatrixCell],
    tp_levels: &[f64],
    sl_levels: &[f64],
    min_closed_per_cell: usize,
) -> Result<Option<RobustCell>, StudyError> {
    select_robust_cell_inner(matrix,tp_levels,sl_levels,min_closed_per_cell,None)
}

/// New explicit recipes save pure F in forecastRiskExpectancy in BOTH forward
/// modes. Use the immutable mode, not presence of that field, to identify blend.
pub fn select_robust_cell_for_mode(
    matrix:&[MatrixCell],tp_levels:&[f64],sl_levels:&[f64],min_closed_per_cell:usize,mode:TrendMode,
) -> Result<Option<RobustCell>,StudyError> {
    select_robust_cell_inner(matrix,tp_levels,sl_levels,min_closed_per_cell,Some(mode))
}

fn select_robust_cell_inner(
    matrix:&[MatrixCell],tp_levels:&[f64],sl_levels:&[f64],min_closed_per_cell:usize,mode:Option<TrendMode>,
) -> Result<Option<RobustCell>,StudyError> {
    if tp_levels.is_empty() || tp_levels.len() > 64 || sl_levels.is_empty() || sl_levels.len() > 64
    {
        return Err(invalid("invalid robust selection axis"));
    }
    let mut tp = tp_levels.to_vec();
    let mut sl = sl_levels.to_vec();
    for axis in [&mut tp, &mut sl] {
        if axis.is_empty()
            || axis.len() > 64
            || axis
                .iter()
                .any(|level| !level.is_finite() || *level <= 0.0 || *level > 100.0)
        {
            return Err(invalid("invalid robust selection axis"));
        }
        axis.sort_by(f64::total_cmp);
        if axis.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(invalid("duplicate robust selection axis"));
        }
    }
    if matrix.len() != tp.len() * sl.len() {
        return Err(StudyError::InvalidInput(
            "matrix does not cover original axes".into(),
        ));
    }
    let mut ordered = vec![None; matrix.len()];
    for cell in matrix {
        let i = tp.iter().position(|level| *level == cell.tp_pct);
        let j = sl.iter().position(|level| *level == cell.sl_pct);
        let (Some(i), Some(j)) = (i, j) else {
            return Err(StudyError::InvalidInput(
                "matrix cell outside original axes".into(),
            ));
        };
        if ordered[i * sl.len() + j].replace(cell).is_some() {
            return Err(StudyError::InvalidInput("duplicate matrix cell".into()));
        }
    }
    let Some(metric_r) = score_matrix(matrix, min_closed_per_cell) else {
        return Ok(None);
    };
    let mean_r = score_period_mean(matrix, min_closed_per_cell).expect("scorable matrix has period means");
    if matrix.iter().any(|cell| cell.mean_risk_expectancy.is_some())
        && matrix.iter().any(|cell| cell.mean_risk_expectancy.is_none()) {
        return Err(StudyError::InvalidInput("mixed mean/forecast matrix".into()));
    }
    let forecast_matrix_r = matrix.iter().any(|cell| cell.mean_risk_expectancy.is_some()).then(|| {
        matrix.iter().map(|cell| cell.forecast_risk_expectancy.unwrap_or(cell.risk_expectancy.expect("scorable"))).sum::<f64>() / matrix.len() as f64
    });
    let is_blend=mode.map_or_else(||matrix.iter().any(|cell|cell.forecast_risk_expectancy.is_some()),|m|m==TrendMode::Blend);
    let mut best: Option<RobustCell> = None;
    for (i, &tp_pct) in tp.iter().enumerate() {
        for (j, &sl_pct) in sl.iter().enumerate() {
            let mut neighbors = Vec::with_capacity(9);
            for row in i.saturating_sub(1)..=(i + 1).min(tp.len() - 1) {
                for col in j.saturating_sub(1)..=(j + 1).min(sl.len() - 1) {
                    neighbors.push(
                        ordered[row * sl.len() + col]
                            .expect("complete matrix")
                            .risk_expectancy
                            .expect("validated R"),
                    );
                }
            }
            neighbors.sort_by(f64::total_cmp);
            let median = if neighbors.len() % 2 == 1 {
                neighbors[neighbors.len() / 2]
            } else {
                neighbors[neighbors.len() / 2 - 1] / 2.0 + neighbors[neighbors.len() / 2] / 2.0
            };
            let selected = ordered[i * sl.len() + j].expect("complete matrix");
            let metric_cell_r = selected
                .risk_expectancy
                .expect("validated R");
            let next = RobustCell {
                tp_pct,
                sl_pct,
                raw_r: selected.mean_risk_expectancy.unwrap_or(metric_cell_r),
                mean_r,
                robust_score: metric_cell_r.min(median),
                forecast_r: selected.mean_risk_expectancy.map(|_| selected.forecast_risk_expectancy.unwrap_or(metric_cell_r)),
                forecast_matrix_r,
                blend_r: is_blend.then_some(metric_cell_r),
                blend_matrix_r: is_blend.then_some(metric_r),
            };
            if best.is_none_or(|old| {
                next.robust_score > old.robust_score
                    || (next.robust_score == old.robust_score && next.blend_r.or(next.forecast_r).unwrap_or(next.raw_r) > old.blend_r.or(old.forecast_r).unwrap_or(old.raw_r))
            }) {
                best = Some(next);
            }
        }
    }
    Ok(best)
}

pub(crate) fn evaluate_gate(
    spec: &StudyRequest,
    result: &ContinuousEvaluation,
    minimum_mean_r: f64,
) -> Result<Option<RobustCell>, StudyError> {
    if !minimum_mean_r.is_finite() {
        return Err(invalid("mean R threshold must be finite"));
    }
    if !FrequencyGate::new(spec)?.accepts(result.evaluation.summary.selected_setup_count) {
        return Ok(None);
    }
    let Some(cell) = select_robust_cell_for_mode(
        &result.evaluation.matrix,
        &spec.tp_levels,
        &spec.sl_levels,
        spec.min_closed_per_cell,
        spec.trend_mode,
    )?
    else {
        return Ok(None);
    };
    let metric_r = cell.blend_matrix_r.or(cell.forecast_matrix_r).unwrap_or(cell.mean_r);
    if if spec.trend_mode.is_mean() { metric_r < minimum_mean_r } else { metric_r <= spec.min_forecast_expectancy } {
        return Ok(None);
    }
    Ok(Some(cell))
}

pub fn recommend_continuous(
    spec: &StudyRequest,
    candidate: &StudyCandidate,
    result: &ContinuousEvaluation,
    provenance: &Provenance,
    context: ContinuousContext,
    minimum_mean_r: f64,
) -> Result<Option<AdaptiveRecommendationSnapshot>, StudyError> {
    validate_continuous_request(spec, context)?;
    validate_analytics(&candidate.analytics)?;
    let Some(cell) = evaluate_gate(spec, result, minimum_mean_r)? else {
        return Ok(None);
    };
    Ok(Some(recommendation_snapshot(spec, &candidate.analytics, cell, provenance, context)))
}

pub(crate) fn recommendation_snapshot(
    spec: &StudyRequest,
    analytics: &AnalyticsParams,
    cell: RobustCell,
    provenance: &Provenance,
    context: ContinuousContext,
) -> AdaptiveRecommendationSnapshot {
    AdaptiveRecommendationSnapshot {
        forecast: spec.forecast,
        direction: match spec.direction {
            TradeDirection::Short => RecommendationDirection::Short,
            TradeDirection::Long => RecommendationDirection::Long,
        },
        tp_pct: cell.tp_pct,
        sl_pct: cell.sl_pct,
        raw_r: cell.raw_r,
        mean_r: cell.mean_r,
        robust_score: cell.robust_score,
        search_forecast: cell.forecast_r.zip(cell.forecast_matrix_r).map(|(cell_r, matrix_r)| setups_domain::SearchForecast {
            bend_days: crate::trend::effective_bend(spec), cell_r, matrix_r,
            blend: cell.blend_r.zip(cell.blend_matrix_r).map(|(cell_r, matrix_r)| setups_domain::SearchBlend {
                lambda: spec.trend_blend_lambda, cell_r, matrix_r,
            }),
        }),
        time_shift_minutes: analytics.time_shift_minutes,
        price_change_pct: analytics.price_change_pct,
        cluster_enabled: analytics.cluster_enabled,
        cluster_gap_minutes: analytics.cluster_enabled.then_some(analytics.cluster_gap_minutes),
        provenance: RecommendationProvenance {
            algorithm_id: spec.algorithm_id.clone(),
            algorithm_version: spec.algorithm_version.clone(),
            optimizer_version: provenance.optimizer_version.clone(),
            seed: provenance.seed,
            snapshot_hash: provenance.snapshot_hash.clone(),
            captured_at: provenance.captured_at.clone(),
            from_unix: spec.from_unix,
            to_unix: spec.to_unix,
            observation_cutoff: context.observation_cutoff,
        },
    }
}

/// Build the same immutable recommendation envelope for an already selected
/// study pair (manual profile creation). This does not re-run the research gate.
pub fn recommendation_snapshot_for_selected(
    spec: &StudyRequest,
    analytics: &AnalyticsParams,
    cell: RobustCell,
    provenance: &Provenance,
    context: ContinuousContext,
    continuous_source: bool,
) -> Result<AdaptiveRecommendationSnapshot, StudyError> {
    if setups_domain::parameter_metadata::algorithm_direction(&spec.algorithm_id).is_some() {
        if continuous_source {
            crate::search::normalize_continuous_triangles(&mut spec.clone(), context)?;
        } else {
            crate::search::validate_directional_search(spec)?;
        }
    } else if continuous_source {
        validate_continuous_request(spec, context)?;
    } else {
        crate::validation::validate_request(spec, &default_parameter_descriptors(&spec.algorithm_id)?)?;
    }
    // Manual archives can observe outcomes beyond the signal interval.
    if !continuous_source && (context.observation_cutoff < 0 || context.observation_cutoff % 60 != 0
        || context.observation_cutoff > crate::validation::input_bounds_with_warmup(spec, 0)?.candles_to_unix)
    {
        return Err(invalid("manual observation cutoff outside frozen candle bounds"));
    }
    validate_analytics(analytics)?;
    if !cell.tp_pct.is_finite()
        || !cell.sl_pct.is_finite()
        || !cell.raw_r.is_finite()
        || !cell.mean_r.is_finite()
        || !cell.robust_score.is_finite()
    {
        return Err(invalid("selected recommendation cell is not finite"));
    }
    Ok(recommendation_snapshot(spec, analytics, cell, provenance, context))
}
