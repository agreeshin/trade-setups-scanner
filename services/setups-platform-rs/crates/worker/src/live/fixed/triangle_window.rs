//! Batched HTF live for directional triangles over saved closed frames.
//!
//! One in-memory window per instrument/timeframe replaces the per-instrument
//! HTTP fan-out. Saved HTF aggregates are read in bulk; the just-closed frame
//! is taken from `aggregation_heads` until it is archived into
//! `aggregated_candles`. The historical replay detector and parameters stay
//! unchanged; only the live input path is batched.
use crate::WorkerError;
use crate::triangle_frames::TriangleFrameEvent;
use serde_json::Value;
use setups_detector::triangles::{TriangleFrameDetector, TriangleSetup};
use setups_domain::triangles::VersionedTrianglesParams;
#[cfg(test)]
use setups_domain::triangles::DirectionalTrianglesParams;
use setups_indicators::{Fixed, TriangleBar, TriangleWarmupFrame};
use setups_mdclient::{CatalogInstrument, MarketDataClient};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

mod recovery;

const STATUS_POLL: Duration = Duration::from_secs(2);
const CATALOG_TTL: Duration = Duration::from_secs(30);
const READINESS_POLL: Duration = Duration::from_secs(1);
const READINESS_MAX: Duration = Duration::from_secs(30);
const REPAIR_LOOKBACK: i64 = 8;
const WINDOW_FORMAT: &str = "triangle-window-v1";
const LATE_DEDUP_SECONDS: i64 = 24 * 60 * 60;
const MAX_RECENT: usize = 4096;
const MAX_PENDING: usize = 256;
const READ_BATCH: usize = 200;

fn window_bytes<const B: bool>(params: &VersionedTrianglesParams<B>, target: i64, count: usize) -> Result<u64, WorkerError> {
    engine_window_bytes(params, target, count, 1)
}

/// Memory one engine reserves: the shared frame windows plus the durable
/// position of every detector. Frames are paid once per instrument; each
/// additional profile adds only its own recent/pending bookkeeping.
fn engine_window_bytes<const B: bool>(params: &VersionedTrianglesParams<B>, target: i64, count: usize, detectors: usize) -> Result<u64, WorkerError> {
    use std::mem::size_of;
    if count == 0 {
        return Ok(0);
    }
    let p = params.indicator_params();
    let frames = p.warmup_frames(target).map_err(detector_error)?;
    let gap = (u128::from(p.gap_left_minutes) + u128::from(p.gap_right_minutes)) * 60;
    let mut rows = 0u128;
    let mut largest = 0;
    for frame in &frames {
        // Stable across live and historical alignments, including a partial gap bucket.
        let step = timeframe_seconds(&frame.timeframe)? as u128;
        let n = u128::from(frame.bars) + gap.div_ceil(step) + 1;
        rows += n;
        largest = largest.max(n);
    }
    let selected = count as u128;
    let batch = count.min(READ_BATCH) as u128;
    // VecDeque slack, timeframe allocation, BTreeMap stamp and node overhead.
    let row = 2 * size_of::<TriangleFrameEvent>() + 16 + 2 * size_of::<(i64,i64,i64,bool)>() + 32;
    let windows = rows * row as u128 + frames.len() as u128 * 512 + 4096;
    // Live and staged recent/pending, serialized checkpoint and SQL bind copy, per detector.
    let checkpoints = detector_bytes() as u128 * detectors.max(1) as u128;
    // Historical Engine coexists with live. Refresh fetches one group/frame
    // at a time: PgRow payload, stamps, bind keys and decoded change map.
    let read = largest * batch * (1024 + row as u128);
    let peak = (selected + batch) * windows + selected * checkpoints + read;
    u64::try_from(peak).map_err(|_| invalid("triangle window budget overflow"))
}

fn detector_bytes() -> usize {
    use std::mem::size_of;
    MAX_RECENT * (2 * (size_of::<RecentSetup>() + 64) + 2 * 128)
        + MAX_PENDING * (2 * size_of::<(i64,i64)>() + 2 * 48)
}

fn invalid(message: impl Into<String>) -> WorkerError {
    WorkerError::Source(message.into())
}

fn detector_error(error: impl std::fmt::Display) -> WorkerError {
    invalid(error.to_string())
}

#[derive(Debug, Clone)]
struct FrameRow {
    instrument_id: i64,
    timeframe: String,
    open_time_unix: i64,
    end_time_unix: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    real_minutes: i32,
    expected_minutes: i32,
    high_time_unix: Option<i64>,
    low_time_unix: Option<i64>,
}

impl FrameRow {
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, WorkerError> {
        Ok(Self {
            // `aggregated_candles.instrument_id` is int4; sqlx does not
            // widen it to i64 automatically.
            instrument_id: i64::from(
                row.try_get::<i32, _>("instrument_id")
                    .map_err(|e| invalid(e.to_string()))?,
            ),
            timeframe: row
                .try_get("timeframe")
                .map_err(|e| invalid(e.to_string()))?,
            open_time_unix: row
                .try_get("open_time_unix")
                .map_err(|e| invalid(e.to_string()))?,
            end_time_unix: row
                .try_get("end_time_unix")
                .map_err(|e| invalid(e.to_string()))?,
            open: row.try_get("open").map_err(|e| invalid(e.to_string()))?,
            high: row.try_get("high").map_err(|e| invalid(e.to_string()))?,
            low: row.try_get("low").map_err(|e| invalid(e.to_string()))?,
            close: row.try_get("close").map_err(|e| invalid(e.to_string()))?,
            volume: row.try_get("volume").map_err(|e| invalid(e.to_string()))?,
            real_minutes: row
                .try_get("real_minutes")
                .map_err(|e| invalid(e.to_string()))?,
            expected_minutes: row
                .try_get("expected_minutes")
                .map_err(|e| invalid(e.to_string()))?,
            high_time_unix: row
                .try_get("high_time_unix")
                .map_err(|e| invalid(e.to_string()))?,
            low_time_unix: row
                .try_get("low_time_unix")
                .map_err(|e| invalid(e.to_string()))?,
        })
    }

    fn complete(&self) -> bool {
        self.real_minutes == self.expected_minutes && self.real_minutes > 0
    }

    fn event(
        &self,
        frame_index: usize,
        require_extrema: bool,
    ) -> Result<TriangleFrameEvent, WorkerError> {
        let extrema = self.high_time_unix.zip(self.low_time_unix);
        let bar = Some(TriangleBar {
            open_at: self.open_time_unix,
            open: self
                .open
                .parse::<Fixed>()
                .map_err(|e| invalid(e.to_string()))?,
            high: self
                .high
                .parse::<Fixed>()
                .map_err(|e| invalid(e.to_string()))?,
            low: self
                .low
                .parse::<Fixed>()
                .map_err(|e| invalid(e.to_string()))?,
            close: self
                .close
                .parse::<Fixed>()
                .map_err(|e| invalid(e.to_string()))?,
            volume: self
                .volume
                .parse::<Fixed>()
                .map_err(|e| invalid(e.to_string()))?,
        })
        .filter(|_| extrema.is_some() || !require_extrema);
        Ok(TriangleFrameEvent {
            frame_index,
            timeframe: self.timeframe.clone(),
            close_at: self.end_time_unix,
            open_at: self.open_time_unix,
            bar,
            extrema,
        })
    }
}

const FRAME_COLUMNS: &str = "instrument_id,timeframe,open_time_unix,end_time_unix,open::text as open,high::text as high,low::text as low,close::text as close,volume::text as volume,real_minutes,expected_minutes,(provenance->>'highTimeUnix')::bigint as high_time_unix,(provenance->>'lowTimeUnix')::bigint as low_time_unix";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecentSetup {
    fingerprint: String,
    expires_at: i64,
}

/// Durable position of one profile on one instrument. The frame windows are
/// not persisted: they are rebuilt from HTF history on load.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WindowState {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<(i64, i64)>,
    format: String,
    config_hash: String,
    emit_from: i64,
    last_close: Vec<i64>,
    recent: Vec<RecentSetup>,
}

/// Frame layer of one instrument: the HTF windows read by every detector of the
/// engine. Profiles with the same frame geometry share this layer, so the
/// candles are read and held once per instrument, not once per profile.
#[derive(Debug, Clone)]
struct InstrumentState {
    versions: HashMap<usize, BTreeMap<i64, (i64, i64, bool)>>,
    last_close: Vec<i64>,
    windows: Vec<VecDeque<TriangleFrameEvent>>,
    warmup_done: bool,
}

impl InstrumentState {
    fn frame_ready(frame: &TriangleWarmupFrame, window: &VecDeque<TriangleFrameEvent>) -> bool {
        let mut bars = 0;
        for event in window.iter().skip_while(|e| e.bar.is_none()) {
            if event.bar.is_none() { return false; }
            bars += 1;
        }
        bars >= frame.bars
    }

    fn needs_replay(&self, close: i64) -> bool {
        self.windows.iter().any(|window| {
            let Some(last) = window.back().filter(|e| e.close_at == close) else {
                return false;
            };
            // Leading empty slots may predate listing. An internal gap resets
            // this frame's pattern even when the target bar itself is present.
            last.bar.is_none()
                || window
                    .iter()
                    .skip_while(|e| e.bar.is_none())
                    .any(|e| e.bar.is_none())
        })
    }

    fn new(timeframes: usize) -> Self {
        Self {
            versions: HashMap::new(),
            last_close: vec![0; timeframes],
            windows: vec![VecDeque::new(); timeframes],
            warmup_done: false,
        }
    }
}

/// Detector layer of one profile on one instrument: its own durable cursor,
/// pending replay ranges, emission floor and deduplication window.
#[derive(Debug, Clone)]
struct DetectorState {
    pending: Vec<(i64, i64)>,
    generation: i64,
    committed_open: i64,
    config_hash: String,
    emit_from: i64,
    recent: Vec<RecentSetup>,
}

impl DetectorState {
    fn new(emit_from: i64, config_hash: String) -> Self {
        Self {
            generation: 0,
            committed_open: emit_from,
            config_hash,
            emit_from,
            pending: Vec::new(),
            recent: Vec::new(),
        }
    }

    fn state(&self, last_close: &[i64], recent: Option<&Vec<RecentSetup>>) -> WindowState {
        WindowState {
            pending: self.pending.clone(),
            format: WINDOW_FORMAT.into(),
            config_hash: self.config_hash.clone(),
            emit_from: self.emit_from,
            last_close: last_close.to_vec(),
            recent: recent.unwrap_or(&self.recent).clone(),
        }
    }
}

/// Everything a profile needs beside the shared frames: its own detector
/// parameters and the row fence it commits under.
struct Detector<const B: bool> {
    missing_floor: HashSet<i64>,
    epoch: i64,
    profile_id: Option<i64>,
    params: VersionedTrianglesParams<B>,
    version: String,
    fixed_analytics: Value,
    config_hash: String,
    states: HashMap<i64, DetectorState>,
}

impl<const B: bool> Detector<B> {
    fn from_spec(spec: ProfileSpec<B>) -> Self {
        Self {
            config_hash: params_hash(&spec.params),
            missing_floor: HashSet::new(),
            profile_id: spec.profile_id,
            epoch: spec.epoch,
            params: spec.params,
            version: spec.version,
            fixed_analytics: spec.fixed_analytics,
            states: HashMap::new(),
        }
    }
}

/// Everything that shapes the shared frame windows: the warmup horizon per
/// timeframe, the gap padding, the extrema requirement of the version and the
/// timeframe order the detectors zip with the windows. Profiles with equal
/// signatures may share one frame layer; anything else gets its own engine.
fn frame_signature<const B: bool>(params: &VersionedTrianglesParams<B>) -> (String, Vec<String>, usize, usize, u32, u32, u32) {
    let p = params.indicator_params();
    (
        params.identity().version.to_string(),
        p.timeframes.clone(),
        p.max_bars,
        p.max_pole_bars,
        p.atr_period,
        p.gap_left_minutes,
        p.gap_right_minutes,
    )
}

fn params_hash<const B: bool>(params: &VersionedTrianglesParams<B>) -> String {
    serde_json::to_vec(params)
        .map(|bytes| format!("{:x}", Sha256::digest(bytes)))
        .unwrap_or_default()
}

fn timeframe_seconds(name: &str) -> Result<i64, WorkerError> {
    match name {
        "1m" => Ok(60),
        "2m" => Ok(120),
        "5m" => Ok(300),
        "10m" => Ok(600),
        "15m" => Ok(900),
        "30m" => Ok(1800),
        "1h" => Ok(3600),
        "2h" => Ok(7200),
        "4h" => Ok(14400),
        "1d" => Ok(86400),
        "1w" => Ok(604800),
        _ => Err(invalid("unsupported live triangle timeframe")),
    }
}

pub(super) fn batch_supported<const B: bool>(params: &VersionedTrianglesParams<B>) -> bool {
    params.indicator_params().timeframes.iter().all(|tf| tf != "1m" && timeframe_seconds(tf).is_ok())
}

/// HTTP owns raw minutes and calendar buckets for this group only.
pub(crate) fn stored_timeframes_supported(stored: &Value) -> bool {
    stored
        .get("params")
        .and_then(|value| value.get("timeframes"))
        .and_then(Value::as_array)
        .is_none_or(|values| {
            values.iter().all(|value| {
                value
                    .as_str()
                    .is_some_and(|tf| tf != "1m" && timeframe_seconds(tf).is_ok())
            })
        })
}

fn require_extrema<const B: bool>(params: &VersionedTrianglesParams<B>) -> bool {
    matches!(params, VersionedTrianglesParams::V2(_))
}

fn fingerprint<const B: bool>(
    params: &VersionedTrianglesParams<B>,
    setup: &TriangleSetup,
) -> Result<String, WorkerError> {
    let bytes = serde_json::to_vec(&serde_json::json!([
        params.identity().algorithm_id,
        params.identity().version,
        setup.open_time_unix,
        setup.figure.id
    ]))
    .map_err(|e| WorkerError::Json(e.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn missing_event(
    frame_index: usize,
    timeframe: &str,
    open_at: i64,
    close_at: i64,
) -> TriangleFrameEvent {
    TriangleFrameEvent {
        frame_index,
        timeframe: timeframe.to_owned(),
        close_at,
        open_at,
        bar: None,
        extrema: None,
    }
}

#[cfg(test)]
fn build_window(
    frame: &TriangleWarmupFrame,
    frame_index: usize,
    boundary: i64,
    saved: &HashMap<i64, FrameRow>,
    head: Option<&FrameRow>,
    require_extrema: bool,
) -> Result<VecDeque<TriangleFrameEvent>, WorkerError> {
    let seconds = timeframe_seconds(&frame.timeframe)?;
    let closes = frame.boundaries_until(boundary).map_err(detector_error)?;
    let mut window = VecDeque::with_capacity(closes.len());
    for close in closes {
        let row = if close == boundary {
            saved.get(&close).or(head)
        } else {
            saved.get(&close)
        };
        let event = match row {
            Some(row) if row.complete() => row.event(frame_index, require_extrema)?,
            _ => missing_event(frame_index, &frame.timeframe, close - seconds, close),
        };
        window.push_back(event);
    }
    Ok(window)
}

#[cfg(test)]
fn append_event(
    window: &mut VecDeque<TriangleFrameEvent>,
    frame: &TriangleWarmupFrame,
    frame_index: usize,
    boundary: i64,
    head: Option<&FrameRow>,
    require_extrema: bool,
) -> Result<(), WorkerError> {
    let seconds = timeframe_seconds(&frame.timeframe)?;
    // Idempotent boundary append: a repeated pass in the same minute or a
    // warmup that already loaded this frame must not duplicate the last bar.
    // A missing placeholder is replaced once the closed row becomes visible.
    if window
        .back()
        .is_some_and(|event| event.close_at == boundary && event.bar.is_some())
    {
        return Ok(());
    }
    if window
        .back()
        .is_some_and(|event| event.close_at == boundary)
    {
        window.pop_back();
    }
    let event = match head {
        Some(row) if row.complete() => row.event(frame_index, require_extrema)?,
        _ => missing_event(frame_index, &frame.timeframe, boundary - seconds, boundary),
    };
    window.push_back(event);
    while window.front().is_some_and(|e| e.open_at < frame.start_unix) {
        window.pop_front();
    }
    Ok(())
}

fn evaluate_instrument<const B: bool>(
    params: &VersionedTrianglesParams<B>,
    windows: &[VecDeque<TriangleFrameEvent>],
    target_closes: &HashSet<i64>,
    emit_from: i64,
) -> Result<Vec<TriangleSetup>, WorkerError> {
    let timeframes = &params.indicator_params().timeframes;
    let mut detector = TriangleFrameDetector::new_versioned(params).map_err(detector_error)?;
    let mut closes = BTreeSet::new();
    for window in windows {
        for event in window {
            closes.insert(event.close_at);
        }
    }
    let mut cursors = vec![0usize; windows.len()];
    let mut setups = Vec::new();
    for close in closes {
        let mut bars = Vec::with_capacity(windows.len());
        for (index, window) in windows.iter().enumerate() {
            let cursor = &mut cursors[index];
            while *cursor < window.len() && window[*cursor].close_at < close {
                *cursor += 1;
            }
            if *cursor < window.len() && window[*cursor].close_at == close {
                let event = &window[*cursor];
                bars.push((timeframes[index].as_str(), event.bar, event.extrema));
            }
        }
        if bars.is_empty() {
            continue;
        }
        for setup in detector.step_group(close, &bars).map_err(detector_error)? {
            if target_closes.contains(&setup.close_time_unix) && setup.open_time_unix >= emit_from {
                setups.push(setup);
            }
        }
    }
    Ok(setups)
}

#[cfg(test)]
fn missing_opens(
    state: &InstrumentState,
    frames: &[TriangleWarmupFrame],
    boundary: i64,
) -> Vec<(usize, i64)> {
    let mut result = Vec::new();
    for (index, window) in state.windows.iter().enumerate() {
        let Some(frame) = frames.get(index) else {
            continue;
        };
        let Ok(seconds) = timeframe_seconds(&frame.timeframe) else {
            continue;
        };
        for event in window {
            if event.bar.is_none()
                && event.close_at < boundary
                && event.close_at >= boundary - seconds * REPAIR_LOOKBACK
            {
                result.push((index, event.close_at - seconds));
            }
        }
    }
    result
}

#[cfg(test)]
fn replace_missing(
    state: &mut InstrumentState,
    frames: &[TriangleWarmupFrame],
    boundary: i64,
    rows: &[FrameRow],
    require_extrema: bool,
) -> Result<BTreeSet<i64>, WorkerError> {
    let mut repaired = BTreeSet::new();
    for row in rows {
        let Some(index) = frames
            .iter()
            .position(|frame| frame.timeframe == row.timeframe)
        else {
            continue;
        };
        if !row.complete() {
            continue;
        }
        let Some(window) = state.windows.get_mut(index) else {
            continue;
        };
        for event in window.iter_mut() {
            if event.bar.is_none()
                && event.close_at == row.end_time_unix
                && event.close_at <= boundary
            {
                *event = row.event(index, require_extrema)?;
                if event.bar.is_some() {
                    repaired.insert(row.end_time_unix);
                }
            }
        }
    }
    Ok(repaired)
}

#[derive(Default)]
struct BatchOutcome {
    failed: HashSet<(usize, i64)>,
    recovered: Option<(i64, HashSet<i64>)>,
    /// (detector index, instrument id, setup)
    setups: Vec<(usize, i64, TriangleSetup)>,
    /// Staged deduplication window per detector and instrument; presence also
    /// marks a successful evaluation of that pair in this pass.
    recent: HashMap<(usize, i64), Vec<RecentSetup>>,
    late: usize,
}

const PUBLICATION_SAMPLES: usize = 1024;

#[derive(Default)]
struct PublicationLatency {
    samples: VecDeque<Option<i64>>,
    last_write_ms: u64,
}

impl PublicationLatency {
    fn committed(&mut self, closes: VecDeque<i64>, at_ms: i64, write: Duration) {
        for close in closes {
            if self.samples.len() == PUBLICATION_SAMPLES {
                self.samples.pop_front();
            }
            let delay = close.checked_mul(1000).and_then(|ms| at_ms.checked_sub(ms));
            self.samples.push_back(delay.filter(|ms| *ms >= 0));
            self.last_write_ms = write.as_millis() as u64;
        }
    }

    fn status(&self) -> Option<Value> {
        let last = self.samples.back()?;
        let mut valid: Vec<_> = self.samples.iter().flatten().copied().collect();
        let invalid = self.samples.len() - valid.len();
        // A clock mismatch must not turn into a deceptively fast percentile.
        let p95 = (invalid == 0).then(|| {
            let rank = (valid.len() * 95).div_ceil(100);
            *valid.select_nth_unstable(rank - 1).1
        });
        Some(serde_json::json!({"samples":self.samples.len(),"invalid":invalid,
            "closeToCommitP95Ms":p95,"lastCloseToCommitMs":last,"lastBatchWriteMs":self.last_write_ms}))
    }
}

#[derive(Default)]
struct Scan {
    refresh_time: Option<Duration>,
    cpu_wait: Option<Duration>,
    evaluation_time: Option<Duration>,
    #[cfg(test)]
    stamp_time: Duration,
    failed: HashSet<(usize, i64)>,
    missing_floor: usize,
    live_boundary: bool,
    pass: Option<(i64, Instant)>,
    http: usize,
    sql: usize,
    archive_lag: Option<i64>,
    evaluation_started_ms: Option<i64>,
    recovery: Option<i64>,
    blocked: Option<&'static str>,
    late: usize,
}

/// One statement for every instrument of the boundary. `checkpoints` is bound
/// as `bytea[]`; the SQL was kept separate so a real database test can prove
/// the array binding and the conflict target without running the whole engine.
#[allow(clippy::too_many_arguments)]
async fn upsert_checkpoints(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    algorithm_id: &str,
    version: &str,
    venues: Vec<String>,
    instruments: Vec<String>,
    generations: Vec<i64>,
    next_opens: Vec<i64>,
    checkpoints: Vec<Vec<u8>>,
    emit_froms: Vec<i64>,
    expected_opens: &[i64],
) -> Result<bool, WorkerError> {
    // Separate insert and update: a concurrently deleted claim must not be recreated.
    let count: i64 = sqlx::query_scalar(
        "with input as (select * from unnest($3::text[],$4::text[],$5::bigint[],$6::bigint[],$7::bytea[],$8::bigint[],$9::bigint[])
            as v(venue,instrument,generation,next_open,checkpoint,emit_from,expected)),
         created as (insert into triangle_fixed_checkpoints(algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open)
            select $1,$2,venue,instrument,generation,next_open,checkpoint,emit_from from input where generation=1
            on conflict do nothing returning 1),
         advanced as (update triangle_fixed_checkpoints c set generation=v.generation,next_open=v.next_open,checkpoint=v.checkpoint
            from input v where v.generation>1 and c.algorithm_id=$1 and c.algorithm_version=$2
            and c.venue=v.venue and c.instrument=v.instrument and c.generation=v.generation-1
            and c.next_open=v.expected and c.emit_from_open=v.emit_from returning 1)
         select (select count(*) from created)+(select count(*) from advanced)",
    )
    .bind(algorithm_id)
    .bind(version)
    .bind(&venues)
    .bind(&instruments)
    .bind(&generations)
    .bind(&next_opens)
    .bind(&checkpoints)
    .bind(&emit_froms)
    .bind(expected_opens)
    .fetch_one(&mut **tx)
    .await?;
    Ok(count as usize == venues.len())
}

async fn upsert_profile_checkpoints(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_id: i64,
    algorithm_id: &str,
    version: &str,
    venues: Vec<String>,
    instruments: Vec<String>,
    generations: Vec<i64>,
    next_opens: Vec<i64>,
    checkpoints: Vec<Vec<u8>>,
    emit_froms: Vec<i64>,
    expected_opens: &[i64],
) -> Result<bool, WorkerError> {
    let count: i64 = sqlx::query_scalar(
        "with input as (select * from unnest($2::text[],$3::text[],$4::bigint[],$5::bigint[],$6::bytea[],$7::bigint[],$8::bigint[])
            as v(venue,instrument,generation,next_open,checkpoint,emit_from,expected)),
         created as (insert into triangle_fixed_profile_checkpoints(profile_id,algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open)
            select $1,$9,$10,venue,instrument,generation,next_open,checkpoint,emit_from from input where generation=1
            on conflict do nothing returning 1),
         advanced as (update triangle_fixed_profile_checkpoints c set generation=v.generation,next_open=v.next_open,checkpoint=v.checkpoint
            from input v where v.generation>1 and c.profile_id=$1
            and c.algorithm_id=$9 and c.algorithm_version=$10
            and c.venue=v.venue and c.instrument=v.instrument and c.generation=v.generation-1
            and c.next_open=v.expected and c.emit_from_open=v.emit_from returning 1)
         select (select count(*) from created)+(select count(*) from advanced)",
    )
    .bind(profile_id)
    .bind(&venues)
    .bind(&instruments)
    .bind(&generations)
    .bind(&next_opens)
    .bind(&checkpoints)
    .bind(&emit_froms)
    .bind(expected_opens)
    .bind(algorithm_id)
    .bind(version)
    .fetch_one(&mut **tx)
    .await?;
    Ok(count as usize == venues.len())
}

fn compute_batch<T: Send>(
    memory: &crate::live::FixedMemory,
    items: &[CatalogInstrument],
    compute: impl Fn(&CatalogInstrument) -> T + Sync + Send,
) -> Result<Option<Vec<T>>, WorkerError> {
    use rayon::prelude::*;
    if items.is_empty() {
        return Ok(Some(Vec::new()));
    }
    // Each successful call grants exactly one thread. Never wait holding a partial grant.
    let grants: Vec<_> = (0..items.len()).map_while(|_| memory()).collect();
    #[cfg(test)]
    if items.len() >= READ_BATCH { eprintln!("batch items={} grants={}", items.len(), grants.len()); }
    let results = match grants.len() {
        0 => return Ok(None),
        1 => items.iter().map(compute).collect(),
        threads => rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .map_err(|e| invalid(e.to_string()))?
            .install(|| items.par_iter().map(compute).collect()),
    };
    Ok(Some(results))
}

/// One frame layer (HTF windows per instrument) plus one or more detectors.
/// Detectors share the frame geometry (timeframes, depth, gaps, version); the
/// caller groups profiles by `frame_signature` before building an engine.
struct Engine<const B: bool> {
    scan: Scan,
    pool: PgPool,
    market: PgPool,
    /// Frame geometry source; equal to every detector's frame signature.
    params: VersionedTrianglesParams<B>,
    algorithm_id: &'static str,
    version: String,
    /// Hash of the primary detector's parameters (the frame owner's config).
    config_hash: String,
    detectors: Vec<Detector<B>>,
    catalog: Option<(Instant, Vec<CatalogInstrument>)>,
    /// Shared frame layer: instrument id -> HTF windows.
    states: HashMap<i64, InstrumentState>,
    admitted: HashMap<i64, i64>,
    /// The last boundary whose full pass (including the checkpoint write) has
    /// completed. Without it the loop would repeat the whole pass on every
    /// status poll during the boundary minute and rewrite every checkpoint.
    last_processed: i64,
    recovery_resume: Option<Instant>,
    fresh_cursor: (i64, i64),
    fresh_retry: Option<(i64, Instant)>,
    fresh_turn: bool,
    publication: PublicationLatency,
    // Drop after states. CPU grants never cross an await.
    lease: Option<(crate::live::FixedMemory, u64)>,
    #[cfg(test)]
    fail_evaluation: HashSet<(usize, i64)>,
    #[cfg(test)]
    observed: Option<tokio::sync::mpsc::Sender<(Vec<i64>, Vec<(i64, i64)>)>>,
    #[cfg(test)]
    timed_scan: Option<(i64, Instant, tokio::sync::mpsc::Sender<(Duration, Option<i64>, Value)>)>,
}

impl<const B: bool> Engine<B> {
    /// A single legacy detector reading `settings algorithm:*` (no profile row).
    fn new(
        pool: PgPool,
        market: PgPool,
        params: VersionedTrianglesParams<B>,
        algorithm_id: &'static str,
        version: String,
        profile_id: Option<i64>,
        fixed_analytics: Value,
    ) -> Self {
        Self::with_detectors(
            pool,
            market,
            algorithm_id,
            vec![ProfileSpec { profile_id, epoch: 0, params, version, fixed_analytics }],
        )
    }

    /// Every profile of `specs` must share one frame signature; the windows are
    /// read once and every detector evaluates them with its own parameters.
    fn with_detectors(
        pool: PgPool,
        market: PgPool,
        algorithm_id: &'static str,
        specs: Vec<ProfileSpec<B>>,
    ) -> Self {
        let mut detectors: Vec<Detector<B>> = specs.into_iter().map(Detector::from_spec).collect();
        assert!(!detectors.is_empty(), "triangle engine without detectors");
        assert!(
            detectors.iter().zip(detectors.iter().skip(1)).all(|(a, b)| frame_signature(&a.params) == frame_signature(&b.params)),
            "triangle detectors must share one frame signature"
        );
        let first = detectors.first_mut().expect("detector");
        Self {
            config_hash: first.config_hash.clone(),
            params: first.params.clone(),
            version: first.version.clone(),
            algorithm_id,
            pool,
            market,
            detectors,
            scan: Scan::default(),
            catalog: None,
            states: HashMap::new(),
            admitted: HashMap::new(),
            last_processed: 0,
            recovery_resume: None,
            fresh_cursor: (0, 0),
            fresh_retry: None,
            fresh_turn: false,
            publication: PublicationLatency::default(),
            lease: None,
            #[cfg(test)]
            fail_evaluation: HashSet::new(),
            #[cfg(test)]
            observed: None,
            #[cfg(test)]
            timed_scan: None,
        }
    }

    /// The primary detector (frame owner); the legacy settings path has only this one.
    #[cfg(test)]
    fn primary(&self) -> &Detector<B> {
        &self.detectors[0]
    }

    fn frames(&self, target: i64) -> Result<Vec<TriangleWarmupFrame>, WorkerError> {
        self.params
            .indicator_params()
            .warmup_frames(target)
            .map_err(detector_error)
    }

    /// The row fence of one detector inside the caller's transaction, or `None`
    /// when the profile/settings row disappeared, was stopped or changed.
    async fn lock_stored_in(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        detector: &Detector<B>,
    ) -> Result<Option<Value>, WorkerError> {
        if let Some(profile_id) = detector.profile_id {
            let row = sqlx::query(
                "select params,algorithm_version,fixed_analytics,enabled,delete_requested
                 from fixed_live_profiles where id=$1 and owner_id='admin' and algorithm_id=$2 and triangle_epoch=$3 for share",
            )
            .bind(profile_id)
            .bind(self.algorithm_id)
            .bind(detector.epoch)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| invalid(e.to_string()))?;
            let Some(row) = row else {
                return Ok(None);
            };
            let enabled: bool = row.try_get("enabled").map_err(|e| invalid(e.to_string()))?;
            let delete_requested: bool = row
                .try_get("delete_requested")
                .map_err(|e| invalid(e.to_string()))?;
            if !enabled || delete_requested {
                return Ok(None);
            }
            let params: Value = row.try_get("params").map_err(|e| invalid(e.to_string()))?;
            let version: String = row
                .try_get("algorithm_version")
                .map_err(|e| invalid(e.to_string()))?;
            let fixed_analytics: Option<Value> = row
                .try_get("fixed_analytics")
                .map_err(|e| invalid(e.to_string()))?;
            Ok(Some(serde_json::json!({
                "enabled": true,
                "params": params,
                "algorithmVersion": version,
                "fixedAnalytics": fixed_analytics,
            })))
        } else {
            Ok(setups_db::settings_get(&self.pool, &format!("algorithm:{}", self.algorithm_id))
                .await?)
        }
    }

    /// Current row of one detector (outside a transaction) for loop decisions.
    async fn current_stored(&self, detector: &Detector<B>) -> Result<Option<Value>, WorkerError> {
        let mut tx = self.pool.begin().await?;
        let stored = self.lock_stored_in(&mut tx, detector).await?;
        tx.rollback().await?;
        Ok(stored)
    }

    /// All detectors' rows, or `None` as soon as one is gone: the engine then
    /// yields so the outer loop can rebuild the plan without it.
    async fn current_stored_all(&self) -> Result<Option<Vec<Value>>, WorkerError> {
        let mut result = Vec::with_capacity(self.detectors.len());
        for detector in &self.detectors {
            let Some(stored) = self.current_stored(detector).await? else {
                return Ok(None);
            };
            result.push(stored);
        }
        Ok(Some(result))
    }

    fn boundary(&self, target: i64) -> Result<bool, WorkerError> {
        let frames = self.frames(target)?;
        Ok(frames.iter().any(|frame| {
            frame
                .boundary_count_until(target)
                .map(|n| n > 0 && timeframe_seconds(&frame.timeframe).is_ok_and(|step| (target - frame.start_unix) % step == 0))
                .unwrap_or(false)
        }))
    }

    async fn catalog(
        &mut self,
        market: &MarketDataClient,
    ) -> Result<Vec<CatalogInstrument>, WorkerError> {
        if self
            .catalog
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= CATALOG_TTL)
        {
            self.scan.http += 1;
            let items = tokio::time::timeout(Duration::from_secs(15), market.chart_instruments())
                .await
                .map_err(|_| invalid("triangle window catalog timeout"))?
                .map_err(detector_error)?;
            self.catalog = Some((Instant::now(), items));
        }
        Ok(self.catalog.as_ref().expect("validated catalog").1.clone())
    }

    async fn select(
        &mut self,
        catalog: &[CatalogInstrument],
        minute: i64,
    ) -> Result<Vec<CatalogInstrument>, WorkerError> {
        let configured = setups_db::settings_get(&self.pool, "instrument-list:live")
            .await?
            .is_some_and(|value| value["configured"] == serde_json::json!(true));
        let rows = if configured {
            setups_db::controls::instrument_list_by_kind(&self.pool, "live").await?
        } else {
            Vec::new()
        };
        let selected: HashSet<_> = rows
            .iter()
            .map(|row| (&row.exchange_code, &row.category, &row.symbol))
            .collect();
        let items: Vec<_> = catalog
            .iter()
            .filter(|item| {
                item.status == "active"
                    && (!configured
                        || selected.contains(&(&item.exchange, &item.category, &item.symbol)))
            })
            .cloned()
            .collect();
        // Record membership even between HTF closes. Loading bars can wait.
        self.admit(&items, minute);
        Ok(items)
    }

    fn admit(&mut self, selected: &[CatalogInstrument], minute: i64) {
        let ids: HashSet<_> = selected.iter().map(|item| item.id).collect();
        self.states.retain(|id, _| ids.contains(id));
        for detector in &mut self.detectors {
            detector.states.retain(|id, _| ids.contains(id));
            detector.missing_floor.retain(|id| ids.contains(id));
        }
        self.admitted.retain(|id, _| ids.contains(id));
        for id in ids {
            self.admitted.entry(id).or_insert(minute);
        }
    }

    async fn load_states(
        &mut self,
        selected: &[CatalogInstrument],
        frames: &[TriangleWarmupFrame],
    ) -> Result<(), WorkerError> {
        let keys: Vec<String> = selected
            .iter()
            .map(|item| format!("{}:{}", item.category, item.symbol))
            .collect();
        // Frame windows are rebuilt from history; only the detectors' durable
        // positions come from the checkpoint tables, one row set per profile.
        for item in selected {
            self.states
                .entry(item.id)
                .or_insert_with(|| InstrumentState::new(frames.len()));
        }
        for detector in &mut self.detectors {
            let rows = if let Some(profile_id) = detector.profile_id {
                sqlx::query("select venue,instrument,generation,next_open,checkpoint,emit_from_open from triangle_fixed_profile_checkpoints where profile_id=$1 and instrument=any($2)")
                    .bind(profile_id)
                    .bind(&keys)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(|e| invalid(e.to_string()))?
            } else {
                sqlx::query("select venue,instrument,generation,next_open,checkpoint,emit_from_open from triangle_fixed_checkpoints where algorithm_id=$1 and algorithm_version=$2 and instrument=any($3)")
                    .bind(self.algorithm_id)
                    .bind(&detector.version)
                    .bind(&keys)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(|e| invalid(e.to_string()))?
            };
            let mut by_key = HashMap::new();
            for row in rows {
                let venue: String = row.try_get("venue").map_err(|e| invalid(e.to_string()))?;
                let instrument: String = row
                    .try_get("instrument")
                    .map_err(|e| invalid(e.to_string()))?;
                let generation: i64 = row
                    .try_get("generation")
                    .map_err(|e| invalid(e.to_string()))?;
                let next_open: i64 = row
                    .try_get("next_open")
                    .map_err(|e| invalid(e.to_string()))?;
                let bytes: Vec<u8> = row
                    .try_get("checkpoint")
                    .map_err(|e| invalid(e.to_string()))?;
                let emit_from: Option<i64> = row
                    .try_get("emit_from_open")
                    .map_err(|e| invalid(e.to_string()))?;
                by_key.insert(
                    (venue, instrument),
                    (generation, next_open, bytes, emit_from),
                );
            }
            for item in selected {
                if detector.states.contains_key(&item.id) {
                    continue;
                }
                let key = (
                    item.exchange.clone(),
                    format!("{}:{}", item.category, item.symbol),
                );
                let state = if let Some((generation, next_open, bytes, emit_from)) = by_key.get(&key) {
                    let Some(emit_from) = emit_from else {
                        detector.missing_floor.insert(item.id);
                        continue;
                    };
                    let mut state = DetectorState::new(*emit_from, detector.config_hash.clone());
                    state.generation = *generation;
                    state.committed_open = *next_open;
                    if let Ok(saved) = serde_json::from_slice::<WindowState>(bytes) {
                        if saved.format == WINDOW_FORMAT
                            && saved.config_hash == detector.config_hash
                            && saved.emit_from == *emit_from
                            && saved.last_close.len() == frames.len()
                        {
                            state.pending = saved.pending;
                            state.recent = saved.recent;
                        }
                    }
                    // A legacy or foreign checkpoint keeps its cursor and floor;
                    // the frame layer learns its closes from the first refresh.
                    if let Some(frame) = self.states.get_mut(&item.id) {
                        if frame.last_close.iter().all(|&close| close == 0) {
                            frame.last_close.fill(*next_open);
                        }
                    }
                    state
                } else {
                    let floor = self
                        .admitted
                        .get(&item.id)
                        .ok_or_else(|| invalid("missing triangle admission"))?;
                    DetectorState::new(*floor, detector.config_hash.clone())
                };
                detector.missing_floor.remove(&item.id);
                detector.states.insert(item.id, state);
            }
        }
        Ok(())
    }

    async fn warmup(
        &mut self,
        selected: &[CatalogInstrument],
        frames: &[TriangleWarmupFrame],
        boundary: i64,
    ) -> Result<(), WorkerError> {
        self.refresh(selected, frames, boundary, &mut BTreeSet::new())
            .await
            .map(|_| ())
    }

    async fn refresh(
        &mut self,
        selected: &[CatalogInstrument],
        frames: &[TriangleWarmupFrame],
        boundary: i64,
        repaired: &mut BTreeSet<(i64, i64)>,
    ) -> Result<(usize, usize), WorkerError> {
        let mut fetched = 0;
        let mut tx = self.market.begin().await?;
        sqlx::query("set transaction isolation level repeatable read, read only")
            .execute(&mut *tx)
            .await?;
        let before = self.scan.sql;
        let ids: Vec<i64> = selected.iter().map(|item| item.id).collect();
        for group in ids.chunks(READ_BATCH) {
            for (index, frame) in frames.iter().enumerate() {
                // Sequence allocation is not commit order. Include every row and
                // its source, so a late correction below max(revision) is visible.
                let mut versions = HashMap::<i64, BTreeMap<_, _>>::new();
                let mut changes = HashMap::new();
                let seconds = timeframe_seconds(&frame.timeframe)?;
                self.scan.sql += 1;
                if group.iter().all(|id| self.states[id].windows[index].is_empty()) {
                    // A cold window needs every bar. Fetch stamps and payload together;
                    // a complete archive row supersedes the head regardless of row order.
                    let rows = sqlx::query(&format!(
                        "select {FRAME_COLUMNS},revision,xmin::text::bigint as xid,false as head,
                         case when end_time_unix=$4 and computed_at >= to_timestamp(end_time_unix) then
                         floor((extract(epoch from computed_at)-end_time_unix)*1000)::bigint end as lag_ms
                         from aggregated_candles where instrument_id=any($1) and timeframe=$2
                         and open_time_unix >= $3 and open_time_unix < $4 and end_time_unix <= $4
                         and real_minutes=expected_minutes and real_minutes>0
                         union all select {FRAME_COLUMNS},revision,xmin::text::bigint,true,null
                         from aggregation_heads where instrument_id=any($1) and timeframe=$2
                         and open_time_unix >= $3 and end_time_unix <= $4 and real_minutes=expected_minutes and real_minutes>0"
                    )).bind(group).bind(&frame.timeframe).bind(frame.start_unix).bind(boundary)
                        .fetch_all(&mut *tx).await?;
                    for raw in rows {
                        let row = FrameRow::from_row(&raw)?;
                        let head: bool = raw.try_get("head")?;
                        let map = versions.entry(row.instrument_id).or_default();
                        if let Some(&(_, _, previous_head)) = map.get(&row.end_time_unix) {
                            if previous_head == head { return Err(invalid("duplicate triangle source key")); }
                            if head { continue; }
                        }
                        if !row.complete() || row.end_time_unix != row.open_time_unix + seconds {
                            return Err(invalid("invalid triangle snapshot row"));
                        }
                        self.scan.archive_lag = self.scan.archive_lag.max(raw.try_get("lag_ms")?);
                        map.insert(row.end_time_unix, (raw.try_get("revision")?, raw.try_get("xid")?, head));
                        changes.insert((row.instrument_id, row.end_time_unix), row.event(index, require_extrema(&self.params))?);
                    }
                    fetched += changes.len();
                } else {
                    #[cfg(test)]
                    let stamp_start = Instant::now();
                    // One binary stream per instrument/source. PostgreSQL send functions
                    // encode each exact (close, revision, xid) in 8+8+4 network-order bytes.
                    let stamps=sqlx::query_as::<_,(i64,bool,Vec<u8>,Option<i64>)>(
                        "select ids.id,versions.* from (select distinct unnest($1::bigint[]) as id) ids
                         cross join lateral (
                         select false as head,string_agg(int8send(end_time_unix)||int8send(revision)||xidsend(xmin),''::bytea),
                            max(case when end_time_unix=$4 and computed_at >= to_timestamp(end_time_unix) then
                            floor((extract(epoch from computed_at)-end_time_unix)*1000)::bigint end) as lag_ms from aggregated_candles
                            where instrument_id=ids.id and timeframe=$2 and open_time_unix >= $3 and open_time_unix < $4 and end_time_unix <= $4 and real_minutes=expected_minutes and real_minutes>0
                            having count(*)>0
                         union all
                         select true,string_agg(int8send(end_time_unix)||int8send(revision)||xidsend(xmin),''::bytea),null from aggregation_heads
                            where instrument_id=ids.id and timeframe=$2 and open_time_unix >= $3 and end_time_unix <= $4 and real_minutes=expected_minutes and real_minutes>0
                            having count(*)>0
                         ) versions")
                        .bind(group).bind(&frame.timeframe).bind(frame.start_unix).bind(boundary).fetch_all(&mut *tx).await?;
                    for (id, head, bytes, lag) in stamps {
                        self.scan.archive_lag = self.scan.archive_lag.max(lag);
                        let map = versions.entry(id).or_default();
                        if bytes.len() % 20 != 0 { return Err(invalid("invalid triangle stamp length")); }
                        for row in bytes.chunks_exact(20) {
                            let close = i64::from_be_bytes(row[..8].try_into().unwrap());
                            let rev = i64::from_be_bytes(row[8..16].try_into().unwrap());
                            let xid = u32::from_be_bytes(row[16..].try_into().unwrap());
                            if !head || !map.contains_key(&close) {
                                map.insert(close, (rev, i64::from(xid), head));
                            }
                        }
                    }
                    #[cfg(test)]
                    { self.scan.stamp_time += stamp_start.elapsed(); }
                    for (table, head) in [("aggregated_candles", false), ("aggregation_heads", true)] {
                        let mut keys = Vec::new();
                        let mut opens = Vec::new();
                        for (&id, map) in &versions {
                            let before = self.states[&id].versions.get(&index);
                            for (&close, stamp) in map {
                                if stamp.2 == head && before.and_then(|m| m.get(&close)) != Some(stamp)
                                {
                                    keys.push(id);
                                    opens.push(close - seconds);
                                }
                            }
                        }
                        if keys.is_empty() {
                            continue;
                        }
                        self.scan.sql += 1;
                        let rows=sqlx::query(&format!("select {FRAME_COLUMNS} from {table} join unnest($1::bigint[],$2::bigint[]) k(id,at_open) on instrument_id=k.id and open_time_unix=k.at_open where timeframe=$3"))
                            .bind(&keys).bind(&opens).bind(&frame.timeframe).fetch_all(&mut *tx).await?;
                        fetched += rows.len();
                        if rows.len() != keys.len() {
                            return Err(invalid("triangle source key mismatch"));
                        }
                        for row in rows {
                            let row = FrameRow::from_row(&row)?;
                            if !row.complete() || row.end_time_unix != row.open_time_unix + seconds {
                                return Err(invalid("invalid triangle snapshot row"));
                            }
                            changes.insert(
                                (row.instrument_id, row.end_time_unix),
                                row.event(index, require_extrema(&self.params))?,
                            );
                        }
                    }
                }
                let closes = frame.boundaries_until(boundary).map_err(detector_error)?;
                for id in group {
                    let state = self.states.get_mut(id).unwrap();
                    let map = versions.remove(id).unwrap_or_default();
                    let window = &mut state.windows[index];
                    while window.front().is_some_and(|e| e.open_at < frame.start_unix) {
                        window.pop_front();
                    }
                    for (pos, &close) in closes.iter().enumerate() {
                        if !window.get(pos).is_some_and(|e| e.close_at == close) {
                            window.insert(
                                pos,
                                missing_event(index, &frame.timeframe, close - seconds, close),
                            );
                        }
                        let event = &mut window[pos];
                        if let Some(new) = changes.remove(&(*id, close)) {
                            if state.warmup_done
                                && event.bar.is_none()
                                && new.bar.is_some()
                                && close < boundary
                                && close >= boundary - seconds * REPAIR_LOOKBACK
                            {
                                repaired.insert((*id, close));
                            }
                            *event = new;
                        } else if !map.contains_key(&close) && event.bar.is_some() {
                            *event = missing_event(index, &frame.timeframe, close - seconds, close);
                        }
                    }
                    window.truncate(closes.len());
                    state.versions.insert(index, map);
                    state.last_close[index] =
                        window.back().map(|event| event.close_at).unwrap_or(0);
                }
            }
        }
        tx.commit().await?;
        for item in selected {
            if let Some(state) = self.states.get_mut(&item.id) {
                state.warmup_done = true;
            }
        }
        Ok((self.scan.sql - before, fetched))
    }

    #[cfg(test)]
    async fn append_boundary(
        &mut self,
        selected: &[CatalogInstrument],
        frames: &[TriangleWarmupFrame],
        boundary: i64,
        rows: &HashMap<(i64, String), FrameRow>,
    ) -> Result<(), WorkerError> {
        for item in selected {
            let Some(state) = self.states.get_mut(&item.id) else {
                continue;
            };
            for (index, frame) in frames.iter().enumerate() {
                if frame
                    .boundaries_until(boundary)
                    .map_err(detector_error)?
                    .last()
                    != Some(&boundary)
                {
                    continue;
                }
                let row = rows.get(&(item.id, frame.timeframe.clone()));
                append_event(
                    &mut state.windows[index],
                    frame,
                    index,
                    boundary,
                    row,
                    require_extrema(&self.params),
                )?;
                state.last_close[index] = boundary;
            }
        }
        Ok(())
    }

    fn pending_frames(
        &self,
        selected: &[CatalogInstrument],
        boundary: i64,
    ) -> BTreeSet<(i64, usize, i64)> {
        let mut missing = BTreeSet::new();
        for item in selected {
            let state = &self.states[&item.id];
            for (index, window) in state.windows.iter().enumerate() {
                if window
                    .back()
                    .is_some_and(|event| event.close_at == boundary && event.bar.is_none())
                {
                    missing.insert((item.id, index, boundary));
                }
            }
        }
        missing
    }

    /// One transaction for the whole engine: fence every detector, stage each
    /// detector's checkpoints, publish its setups, then advance its cursors.
    /// Every selected instrument takes part for each detector that holds a
    /// state for it (the caller already narrowed `selected` to this batch).
    fn detector_items(
        &self,
        detector_index: usize,
        selected: &[CatalogInstrument],
        outcome: &BatchOutcome,
    ) -> Vec<CatalogInstrument> {
        let detector = &self.detectors[detector_index];
        selected
            .iter()
            .filter(|item| detector.states.contains_key(&item.id)
                && !outcome.failed.contains(&(detector_index, item.id)))
            .cloned()
            .collect()
    }

    async fn persist(
        &mut self,
        selected: &[CatalogInstrument],
        boundary: i64,
        outcome: &mut BatchOutcome,
        expected: &[Value],
        stopped: &AtomicBool,
    ) -> Result<(), WorkerError> {
        let check_stop = || {
            if stopped.load(Ordering::SeqCst) {
                Err(invalid("triangle live stopped"))
            } else {
                Ok(())
            }
        };
        check_stop()?;
        if selected.is_empty()
            || selected.iter().any(|item| {
                item.status != "active"
                    || !self.states.contains_key(&item.id)
                    || self
                        .detectors
                        .iter()
                        .any(|detector| !detector.states.contains_key(&item.id)
                            && !detector.missing_floor.contains(&item.id))
            })
            || expected.len() != self.detectors.len()
        {
            return Err(invalid("invalid triangle selection"));
        }
        let write_started = Instant::now();
        let mut inserted = VecDeque::new();
        let mut tx = self.pool.begin().await?;
        sqlx::query("set local statement_timeout='30s'")
            .execute(&mut *tx)
            .await?;
        let live: Option<Value> =
            sqlx::query_scalar("select value from settings where key='live' for share")
                .fetch_optional(&mut *tx)
                .await?;
        if !live.is_some_and(|s| s["enabled"] == true) {
            return Err(invalid("fixed live disabled before commit"));
        }
        let list: Option<Value> = sqlx::query_scalar(
            "select value from settings where key='instrument-list:live' for share",
        )
        .fetch_optional(&mut *tx)
        .await?;
        if list.is_some_and(|s| s["configured"] == true) {
            let rows = sqlx::query("select i.id from instrument_lists i join unnest($1::text[],$2::text[],$3::text[]) as v(exchange_code,category,symbol) using(exchange_code,category,symbol) where i.list_type='live' for share of i")
                .bind(selected.iter().map(|s| s.exchange.as_str()).collect::<Vec<_>>())
                .bind(selected.iter().map(|s| s.category.as_str()).collect::<Vec<_>>())
                .bind(selected.iter().map(|s| s.symbol.as_str()).collect::<Vec<_>>())
                .fetch_all(&mut *tx).await?;
            if rows.len() != selected.len() {
                return Err(invalid("fixed live instrument deselected before commit"));
            }
        }
        // Every detector's row is locked and verified before any write.
        let mut currents = Vec::with_capacity(self.detectors.len());
        for (detector, expected) in self.detectors.iter().zip(expected) {
            let Some(current) = self.lock_stored_in(&mut tx, detector).await? else {
                return Err(invalid("triangle profile disappeared"));
            };
            if super::super::detector_settings(current.clone())
                != super::super::detector_settings(expected.clone())
                || super::triangle_frames::fixed_version(&current)? != detector.version
                || crate::live::fixed::triangle_frames::decode_params::<B>(&current)?.as_ref()
                    != Some(&detector.params)
            {
                return Err(invalid("triangle params changed before commit"));
            }
            currents.push(current);
        }
        // Fence the entire batch before taking setup/outbox locks, as in HTTP publication.
        check_stop()?;
        let mut next_opens: Vec<Vec<(i64, (i64, Vec<(i64, i64)>))>> =
            Vec::with_capacity(self.detectors.len());
        for index in 0..self.detectors.len() {
            let items = self.detector_items(index, selected, outcome);
            next_opens.push(
                self.stage_checkpoints(&mut tx, index, &items, boundary, outcome)
                    .await?,
            );
        }
        for (detector_index, instrument_id, setup) in &outcome.setups {
            let detector = &self.detectors[*detector_index];
            if !detector.states.contains_key(instrument_id) {
                return Err(invalid("triangle setup without emission floor"));
            }
            let current = &currents[*detector_index];
            let Some(item) = selected.iter().find(|item| item.id == *instrument_id) else {
                return Err(invalid("unselected triangle setup"));
            };
            check_stop()?;
            let details =
                serde_json::to_value(setup).map_err(|e| WorkerError::Json(e.to_string()))?;
            let params_value =
                serde_json::to_value(&detector.params).map_err(|e| WorkerError::Json(e.to_string()))?;
            let fixed = setups_domain::parameter_metadata::fixed_analytics(
                self.algorithm_id,
                current.get("fixedAnalytics").filter(|v| !v.is_null()),
            )
            .map_err(invalid)?;
            let id: Option<i32> = if let Some(profile_id) = detector.profile_id {
                sqlx::query_scalar(
                    "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,fixed_recommendation,fixed_profile_id) \
                     values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) \
                     on conflict (exchange_code,category,symbol,algorithm_id,algorithm_version,open_time,fixed_profile_id,coalesce(details#>>'{figure,id}','')) \
                     where adaptive_slot_id is null and fixed_profile_id is not null and algorithm_id in ('triangles_bullish','triangles_bearish') do nothing returning id"
                )
                .bind(&item.exchange).bind(&item.category).bind(&item.symbol)
                .bind(self.algorithm_id).bind(&detector.version).bind(&params_value)
                .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.open_time_unix, 0).ok_or_else(|| invalid("invalid triangle open time"))?)
                .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.close_time_unix, 0).ok_or_else(|| invalid("invalid triangle close time"))?)
                .bind(setup.close_price.to_string()).bind(&details).bind(&fixed).bind(profile_id)
                .fetch_optional(&mut *tx).await?
            } else {
                sqlx::query_scalar(
                    "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,fixed_recommendation) \
                     values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
                     on conflict (exchange_code,category,symbol,algorithm_id,algorithm_version,open_time,coalesce(details#>>'{figure,id}','')) \
                     where adaptive_slot_id is null and fixed_profile_id is null and algorithm_id in ('triangles_bullish','triangles_bearish') do nothing returning id"
                )
                .bind(&item.exchange).bind(&item.category).bind(&item.symbol)
                .bind(self.algorithm_id).bind(&detector.version).bind(&params_value)
                .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.open_time_unix, 0).ok_or_else(|| invalid("invalid triangle open time"))?)
                .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.close_time_unix, 0).ok_or_else(|| invalid("invalid triangle close time"))?)
                .bind(setup.close_price.to_string()).bind(&details).bind(&fixed)
                .fetch_optional(&mut *tx).await?
            };
            let Some(id) = id else { continue };
            if inserted.len() == PUBLICATION_SAMPLES {
                inserted.pop_front();
            }
            inserted.push_back(setup.close_time_unix);
            setups_db::telegram::fixed_triangle(
                &mut tx,
                id,
                self.algorithm_id,
                &detector.version,
                &params_value,
                setup.close_time_unix,
                details,
                detector.profile_id,
            )
            .await?;
        }
        check_stop()?;
        tx.commit().await?;
        self.publication.committed(inserted, chrono::Utc::now().timestamp_millis(), write_started.elapsed());
        for (detector_index, next) in next_opens.into_iter().enumerate() {
            let detector = &mut self.detectors[detector_index];
            for (id, (cursor, pending)) in next {
                let state = detector.states.get_mut(&id).expect("staged detector state");
                state.pending = pending;
                state.committed_open = cursor;
                state.generation += 1;
                if let Some(recent) = outcome.recent.remove(&(detector_index, id)) {
                    state.recent = recent;
                }
            }
        }
        Ok(())
    }

    /// Stage one detector's checkpoints and return `(instrument, next cursor,
    /// pending)` for the instruments it owns in this batch.
    async fn stage_checkpoints(
        &mut self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        detector_index: usize,
        selected: &[CatalogInstrument],
        boundary: i64,
        outcome: &BatchOutcome,
    ) -> Result<Vec<(i64, (i64, Vec<(i64, i64)>))>, WorkerError> {
        let mut venues = Vec::new();
        let mut instruments = Vec::new();
        let mut generations = Vec::new();
        let mut next_opens = Vec::new();
        let mut checkpoints = Vec::new();
        let mut emit_froms = Vec::new();
        let mut expected_opens = Vec::new();
        let mut pending = Vec::new();
        let detector = &self.detectors[detector_index];
        for item in selected {
            let frame = &self.states[&item.id];
            let state = &detector.states[&item.id];
            let mut staged = state.state(
                &frame.last_close,
                outcome.recent.get(&(detector_index, item.id)),
            );
            let max_close = if let Some((at, _)) = &outcome.recovered {
                state.committed_open.max(*at)
            } else {
                frame
                    .last_close
                    .iter()
                    .copied()
                    .max()
                    .unwrap_or(boundary)
                    .max(state.committed_open)
            };
            if max_close > state.emit_from {
                if max_close > state.committed_open {
                    staged.defer(&self.params, state.committed_open + 60, max_close - 60)?;
                }
                if let Some((at, incomplete)) = &outcome.recovered {
                    if incomplete.contains(&item.id) {
                        staged.defer(&self.params, *at, *at)?;
                    } else {
                        staged.finish(&self.params, *at)?;
                    }
                } else if frame.needs_replay(max_close) {
                    staged.defer(&self.params, max_close, max_close)?;
                } else if max_close == boundary && !frame.windows.iter().all(VecDeque::is_empty) {
                    staged.finish(&self.params, max_close)?;
                }
            }
            let bytes =
                serde_json::to_vec(&staged).map_err(|e| WorkerError::Json(e.to_string()))?;
            pending.push((item.id, staged.pending.clone()));
            venues.push(item.exchange.clone());
            instruments.push(format!("{}:{}", item.category, item.symbol));
            generations.push(
                state
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| invalid("triangle generation overflow"))?,
            );
            expected_opens.push(state.committed_open);
            next_opens.push(max_close);
            checkpoints.push(bytes);
            emit_froms.push(state.emit_from);
        }
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let stored = if let Some(profile_id) = detector.profile_id {
            upsert_profile_checkpoints(
                tx,
                profile_id,
                self.algorithm_id,
                &detector.version,
                venues,
                instruments,
                generations,
                next_opens.clone(),
                checkpoints,
                emit_froms,
                &expected_opens,
            )
            .await?
        } else {
            upsert_checkpoints(
                tx,
                self.algorithm_id,
                &detector.version,
                venues,
                instruments,
                generations,
                next_opens.clone(),
                checkpoints,
                emit_froms,
                &expected_opens,
            )
            .await?
        };
        if !stored {
            self.states.clear();
            for detector in &mut self.detectors {
                detector.states.clear();
                detector.missing_floor.clear();
            }
            return Err(invalid("triangle checkpoint CAS lost; reload required"));
        }
        let cursors = next_opens.into_iter().zip(pending);
        Ok(cursors
            .into_iter()
            .map(|(cursor, (id, pending))| (id, (cursor, pending)))
            .collect())
    }

    fn resize(&mut self, bytes: u64, reserve: &crate::live::FixedReserve) -> bool {
        if self.lease.as_ref().map_or(0, |l| l.1) == bytes {
            return true;
        }
        self.states = HashMap::new();
        for detector in &mut self.detectors {
            detector.states = HashMap::new();
            detector.missing_floor = HashSet::new();
        }
        self.lease = None;
        self.last_processed = 0;
        self.recovery_resume = None;
        self.fresh_cursor = (0, 0);
        self.fresh_retry = None;
        self.fresh_turn = false;
        if bytes == 0 {
            return true;
        }
        self.lease = reserve(bytes).map(|memory| (memory, bytes));
        self.lease.is_some()
    }

    async fn reserve_window(&mut self, bytes: u64, reserve: &crate::live::FixedReserve, stopped: &AtomicBool) -> bool {
        if self.resize(bytes, reserve) {
            return true;
        }
        // A concurrent direction can briefly own the budget admission lock.
        tokio::time::sleep(Duration::from_millis(5)).await;
        !stopped.load(Ordering::SeqCst) && self.resize(bytes, reserve)
    }

    /// Memory of this engine: shared frames plus every detector's position.
    fn engine_bytes(&self, target: i64, count: usize) -> Result<u64, WorkerError> {
        engine_window_bytes(&self.params, target, count, self.detectors.len())
    }

    /// A warm window can only be restored from HTTP if some detector already
    /// holds a durable checkpoint for every selected instrument.
    async fn has_window_checkpoint(&mut self, items: &[CatalogInstrument]) -> Result<bool, WorkerError> {
        // Inspect only the format marker in PostgreSQL, without loading checkpoint blobs.
        for detector in &self.detectors {
            let present = if let Some(profile_id) = detector.profile_id {
                sqlx::query_scalar::<_, bool>(
                    "select exists(select 1 from triangle_fixed_profile_checkpoints c
                     join unnest($2::text[], $3::text[]) k(venue,instrument) using(venue,instrument)
                     where c.profile_id=$1 and position($4::bytea in c.checkpoint)>0)",
                )
                .bind(profile_id)
                    .bind(items.iter().map(|i| i.exchange.as_str()).collect::<Vec<_>>())
                    .bind(items.iter().map(|i| format!("{}:{}", i.category, i.symbol)).collect::<Vec<_>>())
                    .bind(WINDOW_FORMAT.as_bytes()).fetch_one(&self.pool).await?
            } else {
                sqlx::query_scalar::<_, bool>(
                    "select exists(select 1 from triangle_fixed_checkpoints c
                     join unnest($3::text[], $4::text[]) k(venue,instrument) using(venue,instrument)
                     where c.algorithm_id=$1 and c.algorithm_version=$2 and position($5::bytea in c.checkpoint)>0)",
                )
                    .bind(self.algorithm_id).bind(&detector.version)
                    .bind(items.iter().map(|i| i.exchange.as_str()).collect::<Vec<_>>())
                    .bind(items.iter().map(|i| format!("{}:{}", i.category, i.symbol)).collect::<Vec<_>>())
                    .bind(WINDOW_FORMAT.as_bytes()).fetch_one(&self.pool).await?
            };
            if !present {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Readiness of one detector: shared frame readiness (gaps, warmup) plus
    /// its own replay backlog and evaluation failures.
    fn status(&self, detector_index: usize, target: i64, started: Instant, error: Option<&str>) -> Value {
        let total = self.admitted.len();
        let detector = &self.detectors[detector_index];
        let mut waiting_frames = BTreeMap::new();
        let mut ready_frames = BTreeMap::new();
        let mut waiting = HashSet::new();
        let mut gaps = 0;
        let mut pending = 0;
        let mut absent = 0;
        let frames = self.frames(target);
        let error = error.or_else(|| frames.is_err().then_some("frames"));
        let mut failures = 0;
        for id in self.admitted.keys() {
            if self.scan.failed.contains(&(detector_index, *id)) {
                failures += 1;
                waiting.insert(id);
            }
            let Some(s) = self.states.get(id) else {
                absent += 1;
                waiting.insert(id);
                continue;
            };
            match detector.states.get(id) {
                Some(state) if !state.pending.is_empty() => {
                    pending += 1;
                    waiting.insert(id);
                }
                None => {
                    waiting.insert(id);
                    absent += 1;
                }
                _ => {}
            }
            let Ok(frames) = &frames else { continue };
            for (f, w) in frames.iter().zip(&s.windows) {
                let gap = w.back().is_some_and(|e| e.bar.is_none());
                gaps += usize::from(gap);
                let counts = if !InstrumentState::frame_ready(f, w) {
                    waiting.insert(id);
                    &mut waiting_frames
                } else { &mut ready_frames };
                *counts.entry(&f.timeframe).or_insert(0usize) += 1;
            }
        }
        let blocked = self.scan.blocked;
        let missing_floor = self.scan.missing_floor + detector.missing_floor.len();
        let error = error.or_else(|| (absent > missing_floor && blocked.is_none()).then_some("missing checkpoint state"));
        let errors = failures + missing_floor + usize::from(error.is_some());
        let ready = if error.is_some() || blocked.is_some() { 0 } else { total - waiting.len() };
        let state = if error.is_some() || (errors > 0 && errors >= total) {
            "error"
        } else if errors > 0 || blocked.is_some() || pending + gaps > 0 {
            "lagging"
        } else if ready < total || total == 0 { "warming" } else { "ready" };
        let recovery = self.scan.recovery.is_some();
        let error = error.or_else(|| {
            if failures > 0 {
                Some(if recovery { "recovery_evaluation" } else { "evaluation" })
            } else {
                (missing_floor > 0).then_some("missing checkpoint emission floor")
            }
        });
        let elapsed = started.elapsed().as_millis() as u64;
        // Same boundary as lag_ms in refresh. This interval overlaps reads and CPU retries.
        let archive_to_evaluation = self.scan.evaluation_started_ms.and_then(|start| {
            let computed = target.checked_mul(1000)?.checked_add(self.scan.archive_lag?)?;
            start.checked_sub(computed).filter(|ms| *ms >= 0 && !recovery)
        });
        serde_json::json!({
            "state":state,"running":true,"algorithmVersion":detector.version,"total":total,
            "ready":ready,"waiting":total-ready,"deferred":total-ready,"errors":errors,
            "evaluationErrors":failures,"missingEmissionFloor":missing_floor,
            "waitingFrames":waiting_frames,"waitingByTimeframe":waiting_frames,"readyFrames":ready_frames,
            "pendingFrameCloses":gaps,"pendingInstruments":pending,"waitingReason":blocked.or_else(|| {
                if gaps > 0 { Some("missing_frame") } else if pending > 0 { Some("recovery") }
                else if !waiting.is_empty() && error.is_none() { Some("warmup") } else { None }
            }),
            "targetUnix":self.scan.recovery.unwrap_or(target),"boundaryMs":elapsed,
            "liveBoundaryMs":self.scan.live_boundary.then_some(elapsed),
            "windowRefreshMs":self.scan.refresh_time.map(|d| d.as_millis() as u64),
            "cpuRetryWaitMs":self.scan.cpu_wait.map(|d| d.as_millis() as u64),
            "batchEvaluationMs":self.scan.evaluation_time.map(|d| d.as_millis() as u64),
            "publicationLatency":self.publication.status(),
            "archiveLagMs":self.scan.archive_lag.filter(|_| !recovery),
            "archiveToEvaluationMs":archive_to_evaluation,
            "recoveryArchiveLagMs":self.scan.archive_lag.filter(|_| recovery),"requests":self.scan.http+self.scan.sql,
            "httpRequests":self.scan.http,"sqlRequests":self.scan.sql,
            "lateSetups":self.scan.late,"skippedLate":0,"lastError":error,
            "lastScanAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
        })
    }

    /// Persist one status row per profile from one shared pass report; the
    /// legacy directional key keeps the primary detector's view.
    async fn report(&mut self, target: i64, started: Instant, error: Option<&str>) {
        let mut primary = None;
        for (index, detector) in self.detectors.iter().enumerate() {
            let value = self.status(index, target, started, error);
            let Some(profile_id) = detector.profile_id else {
                primary = Some(value);
                continue;
            };
            let state = match value["state"].as_str() {
                Some("ready") => "ready",
                Some("warming") => "warming",
                Some("lagging") => "partial",
                Some("error") => "error",
                _ => "waiting",
            };
            let ready = value["ready"].as_i64().unwrap_or(0) as i32;
            let total = value["total"].as_i64().unwrap_or(0) as i32;
            let waiting = value["waiting"].as_i64().unwrap_or(0) as i32;
            let errors = value["errors"].as_i64().unwrap_or(0) as i32;
            if let Err(error) = setups_db::fixed_profiles::set_status(
                &self.pool,
                profile_id,
                state,
                ready,
                total,
                waiting,
                errors,
                Some(&value),
            )
            .await
            {
                eprintln!("triangle profile status {profile_id} failed: {error}");
            }
            if index == 0 {
                primary = Some(value);
            }
        }
        let value = primary.unwrap_or_else(|| self.status(0, target, started, error));
        let key = format!("live-directional-status:{}", self.algorithm_id);
        if let Err(e) = setups_db::settings_set(&self.pool, &key, &value).await {
            eprintln!("triangle status {} failed: {e}", self.algorithm_id);
        } else {
            #[cfg(test)]
            if let Some((_, start, tx)) = &self.timed_scan {
                tx.try_send((start.elapsed(), self.scan.recovery, value)).unwrap();
            }
            self.scan = Scan::default();
        }
    }

    fn live_minute(&self) -> i64 {
        let now = chrono::Utc::now().timestamp();
        #[cfg(test)]
        let now = super::triangle_frames::ROUTE_TIME.try_with(|t| t.load(Ordering::SeqCst)).unwrap_or(now);
        #[cfg(test)]
        let now = self.timed_scan.as_ref().map_or(now, |(at, start, _)| at + start.elapsed().as_secs() as i64);
        now.div_euclid(60) * 60
    }

    async fn retry_cpu(&self, minute: i64, stopped: &AtomicBool, notify: &Notify) -> bool {
        // A sibling batch may release its grants shortly. Invalidate the snapshot on any wake.
        tokio::select! {
            biased;
            _ = notify.notified() => false,
            _ = tokio::time::sleep(Duration::from_millis(200)) => {
                !stopped.load(Ordering::SeqCst) && self.live_minute() == minute
            }
        }
    }

    fn live_target(&self, minute: i64, cpu: Option<i64>, retry: Option<i64>) -> Result<i64, WorkerError> {
        match cpu.or(retry) {
            Some(at) if at < minute && self.boundary(minute)? => Ok(minute),
            Some(at) => Ok(at),
            None => Ok(minute),
        }
    }

    async fn run(
        &mut self,
        market: Arc<MarketDataClient>,
        stopped: Arc<AtomicBool>,
        notify: Arc<Notify>,
        reserve: &crate::live::FixedReserve,
    ) -> Result<bool, WorkerError> {
        let mut plan = String::new();
        // A repaired bar is no longer missing on retry, even if persistence failed.
        let mut repaired = BTreeSet::new();
        let mut missing = BTreeSet::<(i64, usize, i64)>::new();
        let mut polling: Option<(i64, Instant)> = None;
        let mut retry_target = None;
        let mut cpu_target = None;
        let mut after = (0, 0);
        let mut warmup_offset = 0;
        let mut requests = tokio::task::JoinSet::new();
        let mut request_offset = (0, 0);
        let mut fresh_after = (0, String::new());
        let mut request_after = Instant::now();
        loop {
            if stopped.load(Ordering::SeqCst) {
                break;
            }
            let minute = self.live_minute();
            let started = Instant::now();
            self.scan.pass = Some((minute, started));
            // Only request counters span a failed status write.
            self.scan = Scan { pass: self.scan.pass, http: self.scan.http, sql: self.scan.sql, ..Scan::default() };
            if polling.is_some_and(|(at, deadline)| Instant::now() >= deadline || at < minute) {
                polling = None;
                retry_target = None;
            }
            let retry = retry_target.or_else(|| polling.map(|(at, _)| at));
            let target = self.live_target(minute, cpu_target, retry)?;
            if cpu_target.or(retry).is_some_and(|at| at < target) {
                // A fresh commit defers skipped closes from the durable cursor.
                // Keep repairs at/before that cursor; they may already be pending.
                // Repairs at or before a detector's durable cursor may still be pending for it.
                repaired.retain(|(id, at)| {
                    self.detectors.iter().any(|detector| {
                        detector.states.get(id).is_some_and(|s| *at <= s.committed_open)
                    })
                });
                cpu_target = None;
                retry_target = None;
            }
            let enabled = setups_db::settings_get(&self.pool, "live")
                .await?
                .is_some_and(|value| value["enabled"] == serde_json::json!(true));
            let Some(stored) = self.current_stored_all().await? else {
                // A profile was deleted or stopped; let the outer loop rebuild the
                // plan instead of publishing with stale parameters.
                return Ok(false);
            };
            if !enabled || !stored_timeframes_supported(&stored[0]) {
                return Ok(false);
            }
            if self.detectors.iter().zip(&stored).any(|(detector, stored)| {
                crate::live::fixed::triangle_frames::decode_params::<B>(stored).ok().flatten()
                    != Some(detector.params.clone())
            }) {
                return Ok(false);
            }
            let next_plan = serde_json::json!([enabled, stored]).to_string();
            let changed = next_plan != plan;
            plan = next_plan;
            self.scan.pass = Some((target, started));
            let catalog = match self.catalog(&market).await {
                Ok(items) => items,
                Err(_) => {
                    self.report(target, started, Some("catalog")).await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            let previous_count = self.admitted.len();
            let mut selected = match self.select(&catalog, minute).await {
                Ok(items) => items,
                Err(_) => {
                    self.report(target, started, Some("selection")).await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            repaired.retain(|(id, _)| self.admitted.contains_key(id));
            missing.retain(|(id, _, _)| self.admitted.contains_key(id));
            let bytes = self.engine_bytes(target, selected.len())?;
            if self.lease.as_ref().map_or(0, |l| l.1) != bytes {
                after = (0, 0);
                polling = None;
                retry_target = None;
                if !self.reserve_window(bytes, reserve, &stopped).await {
                    if stopped.load(Ordering::SeqCst) { return Ok(false); }
                    self.scan.blocked = Some("memory");
                    self.report(target, started, None).await;
                    if self.detectors[0].profile_id.is_none() && !self.has_window_checkpoint(&selected).await? {
                        return Ok(true);
                    }
                    // HTTP cannot restore window pending ranges. Retry from durable
                    // cursors rather than replacing them with an HTTP bootstrap.
                    tokio::time::sleep(STATUS_POLL).await;
                    continue;
                }
            }
            if selected.is_empty() {
                cpu_target = None;
                polling = None;
                retry_target = None;
                self.report(target, started, None).await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            let new_selection = previous_count != selected.len()
                || selected.iter().any(|item| !self.states.contains_key(&item.id));
            if let Err(error) = self
                .admit_durable(&selected, minute, &stored, &stopped)
                .await
            {
                eprintln!("triangle admission {} failed: {error}", self.algorithm_id);
                self.report(target, started, Some("admission")).await;
                tokio::time::sleep(STATUS_POLL).await;
                continue;
            }
            #[cfg(test)]
            if let Some(tx) = &self.observed {
                let primary = self.primary();
                tx.send((self.admitted.keys().copied().collect(),
                    self.states.keys().map(|&id| (id, primary.states.get(&id).map_or(0, |s| s.generation))).collect()))
                    .await.unwrap();
            }
            self.scan.missing_floor = selected.iter().filter(|i| !self.states.contains_key(&i.id)).count();
            if !self.boundary(target)?
                || (target <= self.last_processed
                    && !changed
                    && cpu_target.is_none()
                    && retry_target.is_none()
                    && polling.is_none())
            {
                // Yield only before admitting a historical batch. Recheck the live
                // boundary on wake; never wait inside recovery with a stale minute.
                if setups_domain::live_priority::active() {
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(READINESS_POLL)=>{} }
                    continue;
                }
                // Populate working windows only. Recovery owns historical evaluation and cursors.
                let frames = self.frames(minute)?;
                let mut cold: Vec<_> = selected.iter().filter(|item| {
                    self.states.get(&item.id).is_some_and(|s| !s.warmup_done)
                }).cloned().collect();
                // Pre-admission gaps have no replay obligation. Rotate one read batch
                // per idle pass so short histories cannot starve later instruments.
                if cold.is_empty() {
                    for _ in 0..selected.len() {
                        let item = &selected[warmup_offset % selected.len()];
                        warmup_offset = (warmup_offset + 1) % selected.len();
                        if self.states.get(&item.id).is_some_and(|s| self.detectors.iter().all(|detector| {
                            detector.missing_floor.contains(&item.id) || detector.states.get(&item.id).is_some_and(|d| d.pending.is_empty()
                                // A missing live close can still be ahead of the durable cursor.
                                && s.last_close.iter().all(|&at| at <= d.committed_open))
                        })
                            && frames.iter().zip(&s.windows).any(|(f, w)| !InstrumentState::frame_ready(f, w))) {
                            cold.push(item.clone());
                            if cold.len() == READ_BATCH { break; }
                        }
                    }
                }
                if !cold.is_empty() {
                    if let Err(error) = self.warmup(&cold, &frames, minute).await {
                        eprintln!("triangle warmup {} failed: {error}", self.algorithm_id);
                        self.report(minute, started, Some("warmup")).await;
                        tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                        continue;
                    }
                    if stopped.load(Ordering::SeqCst) { return Ok(false); }
                    if self.live_minute() != minute {
                        self.report(minute, started, None).await;
                        continue;
                    }
                }
                recovery::reap_request(&mut requests, &mut fresh_after);
                if requests.is_empty() && Instant::now() >= request_after {
                    request_after = Instant::now() + STATUS_POLL;
                    let gaps = self.warmup_gaps(&selected, &frames, minute, &mut request_offset);
                    if !gaps.is_empty() {
                        let request = recovery::request_windows(self.market.clone(), market.clone(), gaps);
                        requests.spawn(async move { request.await.map(|_| None) });
                    }
                }
                let result = self
                    .recover(&selected, minute, &stored, &stopped, &mut after)
                    .await;
                if let Err(error) = result {
                    eprintln!("triangle recovery {} failed: {error}", self.algorithm_id);
                    self.report(target, started, Some("recovery")).await;
                } else if changed || new_selection || !cold.is_empty() || self.scan.recovery.is_some() || self.scan.http > 0 {
                    self.report(target, started, None).await;
                }
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            let priority = setups_domain::live_priority::Guard::acquire();
            self.scan.live_boundary = true;
            let frames = match self.frames(target) {
                Ok(frames) => frames,
                Err(_) => {
                    drop(priority);
                    self.report(target, started, Some("frames")).await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            if selected
                .iter()
                .any(|item| !self.states.contains_key(&item.id))
            {
                if self.load_states(&selected, &frames).await.is_err() {
                    drop(priority);
                    self.report(target, started, Some("checkpoint")).await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            }
            let before = selected.len();
            selected.retain(|item| self.states.contains_key(&item.id));
            self.scan.missing_floor = before - selected.len();
            if selected.is_empty() {
                drop(priority);
                self.report(target, started, None).await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            if polling.is_some() {
                let retry_ids: HashSet<_> = missing
                    .iter()
                    .filter(|(_, _, at)| *at == target)
                    .map(|(id, _, _)| *id)
                    .chain(repaired.iter().map(|(id, _)| *id))
                    .collect();
                selected.retain(|item| retry_ids.contains(&item.id));
                if selected.is_empty() {
                    polling = None;
                    retry_target = None;
                    continue;
                }
            }
            // Read once. Never hold a ready frame behind a percentage gate.
            let refresh_start = Instant::now();
            if self
                .refresh(&selected, &frames, target, &mut repaired)
                .await.is_err()
            {
                drop(priority);
                self.report(target, started, Some("market_data_read")).await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            retry_target = Some(target);
            let refresh_time = refresh_start.elapsed();
            self.scan.refresh_time = Some(refresh_time);
            let gaps = self.pending_frames(&selected, target);
            if polling.is_none() {
                for item in &selected {
                    if self.states[&item.id].windows.iter().any(|w| {
                        w.back()
                            .is_some_and(|e| e.close_at == target && e.bar.is_some())
                    }) {
                        repaired.insert((item.id, target));
                    }
                }
            }
            missing.extend(gaps);
            // A warmup or append can fill a hole without going through replace_missing.
            // Keep the obligation until the corresponding write commits.
            for &(id, index, close) in &missing {
                if self.states.get(&id).is_some_and(|s| {
                    s.windows[index]
                        .iter()
                        .any(|e| e.close_at == close && e.bar.is_some())
                }) {
                    repaired.insert((id, close));
                }
            }
            let mut target_closes: HashMap<i64, HashSet<i64>> = HashMap::new();
            for item in &selected {
                target_closes.entry(item.id).or_default().insert(target);
            }
            for (id, close) in &repaired {
                target_closes.entry(*id).or_default().insert(*close);
            }
            selected.retain(|item| {
                let id = item.id;
                repaired
                    .range((id, i64::MIN)..=(id, i64::MAX))
                    .next()
                    .is_some()
            });
            let (memory, _) = self.lease.as_ref().expect("admitted window");
            let states = &self.states;
            let detectors = &self.detectors;
            // One read of the shared windows feeds every detector of the engine.
            let evaluate = || compute_batch(memory, &selected, |item| {
                let windows = &states[&item.id].windows;
                detectors
                    .iter()
                    .enumerate()
                    .map(|(_index, detector)| {
                        if detector.missing_floor.contains(&item.id) { return Ok(Vec::new()); }
                        #[cfg(test)]
                        if self.fail_evaluation.contains(&(_index, item.id)) {
                            return Err(invalid("injected detector error"));
                        }
                        let state = &detector.states[&item.id];
                        evaluate_instrument(&detector.params, windows, &target_closes[&item.id], state.emit_from)
                    })
                    .collect::<Vec<_>>()
            });
            let mut eval_start_ms = chrono::Utc::now().timestamp_millis();
            let mut eval_start = Instant::now();
            let mut cpu_wait = Duration::ZERO;
            let mut evaluated = evaluate()?;
            if evaluated.is_none() {
                cpu_target = Some(target);
                let wait_start = Instant::now();
                if !self.retry_cpu(minute, &stopped, &notify).await {
                    continue;
                }
                cpu_wait = wait_start.elapsed();
                eval_start_ms = chrono::Utc::now().timestamp_millis();
                eval_start = Instant::now();
                evaluated = evaluate()?;
            }
            if !selected.is_empty() {
                self.scan.cpu_wait = Some(cpu_wait);
            }
            let Some(evaluated) = evaluated else {
                drop(priority);
                self.scan.blocked = Some("cpu");
                self.report(target, started, None).await;
                polling = None;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            };
            let eval_time = eval_start.elapsed();
            self.scan.evaluation_time = (!selected.is_empty()).then_some(eval_time);
            self.scan.evaluation_started_ms = (!selected.is_empty()).then_some(eval_start_ms);
            let mut outcome = BatchOutcome::default();
            for (item, per_detector) in selected.iter().zip(evaluated) {
                let id = item.id;
                for (detector_index, (detector, setups)) in
                    self.detectors.iter().zip(per_detector).enumerate()
                {
                    let Some(state) = detector.states.get(&id) else {
                        continue;
                    };
                    let Ok(setups) = setups else {
                        outcome.failed.insert((detector_index, id));
                        continue;
                    };
                    let now = chrono::Utc::now().timestamp();
                    let mut recent = state.recent.clone();
                    recent.retain(|entry| entry.expires_at >= now);
                    let mut known: HashSet<String> = recent
                        .iter()
                        .map(|entry| entry.fingerprint.clone())
                        .collect();
                    for setup in setups {
                        let fingerprint = fingerprint::<B>(&detector.params, &setup)?;
                        if !known.insert(fingerprint.clone()) {
                            continue;
                        }
                        if setup.close_time_unix < target {
                            outcome.late += 1;
                        }
                        recent.push(RecentSetup {
                            fingerprint,
                            expires_at: setup.close_time_unix.max(now) + LATE_DEDUP_SECONDS,
                        });
                        outcome.setups.push((detector_index, id, setup));
                    }
                    if recent.len() > MAX_RECENT {
                        let excess = recent.len() - MAX_RECENT;
                        recent.drain(..excess);
                    }
                    outcome.recent.insert((detector_index, id), recent);
                }
            }
            // Only successful evaluations stage recent, including those without setups.
            // Keep failed cursors untouched for retry and durable recovery.
            self.scan.failed.clone_from(&outcome.failed);
            selected.retain(|item| (0..self.detectors.len()).any(|i| outcome.recent.contains_key(&(i, item.id))));
            #[cfg(test)]
            let persist_start = Instant::now();
            let result = if selected.is_empty() {
                Ok(())
            } else {
                self.persist(&selected, target, &mut outcome, &stored, &stopped)
                    .await
            };
            if result.is_err() {
                drop(priority);
                self.report(target, started, Some("publication")).await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            #[cfg(test)]
            if selected.len() >= READ_BATCH {
                eprintln!("profile side={B} target={target} stamps_ms={} refresh_ms={} eval_grant_ms={} persist_ms={}",
                    self.scan.stamp_time.as_millis(), refresh_time.as_millis(), eval_time.as_millis(), persist_start.elapsed().as_millis());
            }
            cpu_target = None;
            let committed: HashSet<_> = selected.iter().map(|item| item.id).collect();
            let retry_ids: HashSet<_> = outcome.failed.iter().map(|&(_, id)| id).collect();
            missing.retain(|&(id, index, close)| {
                let Some(state) = self.states.get(&id) else {
                    return true;
                };
                let window = &state.windows[index];
                !window.front().is_some_and(|e| e.close_at > close)
                    && !(committed.contains(&id)
                        && window
                            .iter()
                            .any(|e| e.close_at == close && e.bar.is_some()))
            });
            repaired.retain(|(id, _)| !committed.contains(id) || retry_ids.contains(id));
            retry_target = None;
            let deadline = polling.map_or(started + READINESS_MAX, |(_, deadline)| deadline);
            polling = ((!self.scan.failed.is_empty() || missing.iter().any(|(_, _, at)| *at == target)) && Instant::now() < deadline)
                .then_some((target, deadline));
            self.last_processed = target;
            // After polling, durable cursors/pending ranges own the remaining retries.
            if polling.is_none() {
                repaired.clear();
            }
            self.scan.late = outcome.late;
            self.report(target, started, None).await;
            drop(priority);
            // A new live job may start after the missing bar opened. Request that
            // bar while readiness polling can still publish it, not on the next sweep.
            if polling.is_some() && target == minute && Instant::now() >= request_after {
                recovery::reap_request(&mut requests, &mut fresh_after);
                if requests.is_empty() {
                    let gaps = self.fresh_gaps(&missing, &frames, target);
                    if !gaps.is_empty() {
                        request_after = Instant::now() + READINESS_POLL;
                        requests.spawn(recovery::request_uncovered(self.market.clone(), market.clone(), gaps, fresh_after.clone()));
                    }
                }
            }
            let delay = if polling.is_some() {
                READINESS_POLL
            } else {
                STATUS_POLL
            };
            tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(delay)=>{} }
        }
        Ok(false)
    }
}

#[derive(Clone)]
pub(crate) struct ProfileSpec<const B: bool> {
    pub epoch: i64,
    pub profile_id: Option<i64>,
    pub params: VersionedTrianglesParams<B>,
    pub version: String,
    pub fixed_analytics: Value,
}

impl<const B: bool> ProfileSpec<B> {
    /// Profiles with one signature share the frame layer of one engine.
    fn frame_signature(&self) -> (String, Vec<String>, usize, usize, u32, u32, u32) {
        frame_signature(&self.params)
    }
}

/// Profiles of equal frame geometry share one engine (one HTF read, one window
/// set per instrument); the remaining groups run side by side and yield to
/// each other through the common resource reservation.
pub(super) fn group_by_frame<const B: bool>(profiles: Vec<ProfileSpec<B>>) -> Vec<Vec<ProfileSpec<B>>> {
    let mut groups: Vec<((String, Vec<String>, usize, usize, u32, u32, u32), Vec<ProfileSpec<B>>)> = Vec::new();
    for profile in profiles {
        let signature = profile.frame_signature();
        match groups.iter_mut().find(|(key, _)| *key == signature) {
            Some((_, group)) => group.push(profile),
            None => groups.push((signature, vec![profile])),
        }
    }
    groups.into_iter().map(|(_, group)| group).collect()
}

pub(crate) async fn run_side_batched<const B: bool>(
    pool: PgPool,
    market_data: PgPool,
    market: Arc<MarketDataClient>,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    profiles: Vec<ProfileSpec<B>>,
    reserve: &crate::live::FixedReserve,
) -> Result<(), WorkerError> {
    let algorithm_id = setups_domain::triangles::DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
    let mut engine = Engine::with_detectors(pool, market_data, algorithm_id, profiles);
    let result = engine.run(market, stopped, notify, reserve).await;
    if result.is_err() && let Some((target, started)) = engine.scan.pass {
        engine.report(target, started, Some("batch")).await;
    }
    result.map(|_| ())
}

#[cfg(test)]
pub(super) mod publication_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fresh_gaps_rotate_across_848_even_when_completed_keys_disappear() {
        let params = VersionedTrianglesParams::V1(serde_json::from_value::<DirectionalTrianglesParams<true>>(
            serde_json::json!({"timeframes":["15m"]})
        ).unwrap());
        let pool = PgPool::connect_lazy("postgres:///unused").unwrap();
        let mut engine = Engine::new(pool.clone(), pool, params, "triangles_bullish", "1".into(), None, serde_json::Value::Null);
        let end = 1_800_000;
        let frames = engine.frames(end).unwrap();
        let mut missing = BTreeSet::new();
        for id in 1..=848 {
            let mut state = InstrumentState::new(1);
            state.windows[0].push_back(missing_event(0, "15m", end - 900, end));
            engine.states.insert(id, state);
            missing.insert((id, 0, end - 900));
            missing.insert((id, 0, end));
        }
        for shrink in [false, true] {
            let mut after = (0, String::new());
            let mut seen = BTreeSet::new();
            for round in 0..14 {
                let mut gaps = engine.fresh_gaps(&missing, &frames, end).into_iter()
                    .map(|(id, tf, lo, hi)| (id, tf, lo, hi, String::new())).collect();
                recovery::rotate_ready(&mut gaps, &after);
                let last = gaps.last().unwrap();
                after = (last.0, last.1.clone());
                assert_eq!(gaps[0].0, 1 + round * 64);
                assert!(gaps.len() <= 64);
                for (id, tf, lo, hi, _) in gaps {
                    assert_eq!((tf.as_str(), lo, hi), ("15m", end - 900, end));
                    seen.insert(id);
                    if shrink { assert!(missing.remove(&(id, 0, end))); }
                }
            }
            assert_eq!(seen.len(), 848);
        }
        assert!(engine.fresh_gaps(&missing, &frames, end).is_empty());
    }

    #[test]
    fn cpu_grants_bound_ordered_batch_and_return_before_memory() {
        let items: Vec<_> = (1..=4).rev().map(|id| CatalogInstrument {
            id, exchange: "test".into(), category: "linear".into(),
            symbol: id.to_string(), status: "active".into(),
        }).collect();
        let slots = Arc::new(tokio::sync::Semaphore::new(0));
        let cpu = slots.clone();
        let memory: crate::live::FixedMemory = Box::new(move || {
            Some(Box::new(cpu.clone().try_acquire_owned().ok()?))
        });
        assert!(compute_batch(&memory, &items, |_| unreachable!()).unwrap().is_none());
        let caller = std::thread::current().id();
        for n in [1, 2, 6] {
            slots.add_permits(n - slots.available_permits());
            let result = compute_batch(&memory, &items, |item| {
                assert_eq!(slots.available_permits(), n.saturating_sub(items.len()));
                if n == 1 {
                    assert_eq!(std::thread::current().id(), caller);
                } else {
                    assert_eq!(rayon::current_num_threads(), n.min(items.len()));
                }
                item.id
            }).unwrap().unwrap();
            assert_eq!(result, [4, 3, 2, 1]);
            assert_eq!(slots.available_permits(), n);
            assert_eq!(Arc::strong_count(&slots), 2);
        }
        drop(memory);
        assert_eq!(Arc::strong_count(&slots), 1);
    }

    #[tokio::test]
    async fn cpu_retry_requires_unchanged_minute_and_no_wake() {
        let params = VersionedTrianglesParams::V1(serde_json::from_value::<DirectionalTrianglesParams<true>>(
            serde_json::json!({"timeframes":["5m"]})
        ).unwrap());
        let pool = PgPool::connect_lazy("postgres:///unused").unwrap();
        let engine = Engine::new(pool.clone(), pool, params, "triangles_bullish", "1".into(), None, serde_json::Value::Null);
        let stop = AtomicBool::new(false);
        let wake = Notify::new();
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(300));
        super::super::triangle_frames::ROUTE_TIME.scope(clock.clone(), async {
            assert!(engine.retry_cpu(300, &stop, &wake).await);
            wake.notify_one();
            assert!(!engine.retry_cpu(300, &stop, &wake).await);
            let (retry, ()) = tokio::join!(engine.retry_cpu(300, &stop, &wake), async {
                tokio::task::yield_now().await;
                clock.store(600, Ordering::SeqCst);
            });
            assert!(!retry);
            assert_eq!(engine.live_target(600, Some(300), None).unwrap(), 600);
            stop.store(true, Ordering::SeqCst);
            assert!(!engine.retry_cpu(600, &stop, &wake).await);
        }).await;
    }

    #[tokio::test]
    async fn window_reservation_retries_once_before_fallback() {
        let params = VersionedTrianglesParams::V1(serde_json::from_value::<DirectionalTrianglesParams<true>>(
            serde_json::json!({"timeframes":["5m"]})
        ).unwrap());
        let pool = PgPool::connect_lazy("postgres:///unused").unwrap();
        let mut engine = Engine::new(pool.clone(), pool, params, "triangles_bullish", "1".into(), None, serde_json::Value::Null);
        for (grant, stopping) in [(true, false), (false, false), (true, true)] {
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let attempts = calls.clone();
            let stopped = Arc::new(AtomicBool::new(false));
            let stop = stopped.clone();
            let reserve: crate::live::FixedReserve = Arc::new(move |bytes| {
                assert_eq!(bytes, 1024);
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    stop.store(stopping, Ordering::SeqCst);
                    return None;
                }
                if !grant { return None; }
                Some(Box::new(|| Some(Box::new(()))))
            });
            assert_eq!(engine.reserve_window(1024, &reserve, &stopped).await, grant && !stopping);
            assert_eq!(calls.load(Ordering::SeqCst), if stopping { 1 } else { 2 });
            assert_eq!(engine.lease.is_some(), grant && !stopping);
            assert!(engine.resize(0, &reserve));
        }
    }

    #[tokio::test]
    async fn window_budget_tracks_selection_not_minute() {
        let p = VersionedTrianglesParams::V1(serde_json::from_value::<DirectionalTrianglesParams<true>>(
            serde_json::json!({"timeframes":["5m","15m","1h"],"gapLeftMinutes":53})
        ).unwrap());
        let t = 1_706_745_600;
        let bytes = |n| window_bytes(&p, t, n).unwrap();
        assert_eq!(bytes(0), 0);
        for i in 0..60 {
            assert_eq!(bytes(200), window_bytes(&p, t + i * 60, 200).unwrap());
        }
        assert!(bytes(201) - bytes(200) < bytes(200) - bytes(199));
        eprintln!("window budget 1/200/1000: {}/{}/{} bytes", bytes(1), bytes(200), bytes(1000));
        let pool = PgPool::connect_lazy("postgres:///unused").unwrap();
        let mut engine = Engine::new(pool.clone(), pool, p.clone(), p.identity().algorithm_id, "1".into(), None, serde_json::Value::Null);
        let guard = Arc::new(());
        let held = guard.clone();
        let reserve: crate::live::FixedReserve = Arc::new(move |_| {
            assert_eq!(Arc::strong_count(&held), 2);
            let memory = held.clone();
            Some(Box::new(move || Some(Box::new(memory.clone()))))
        });
        for n in [1, 200, 200, 2, 0, 3] {
            assert!(engine.resize(bytes(n), &reserve));
            assert_eq!(Arc::strong_count(&guard), if n == 0 { 2 } else { 3 });
        }
        let deny: crate::live::FixedReserve = Arc::new(|_| None);
        assert!(!engine.resize(bytes(4), &deny));
        assert_eq!(Arc::strong_count(&guard), 2);
        assert!(engine.resize(bytes(4), &reserve));
        drop(engine);
        assert_eq!(Arc::strong_count(&guard), 2);
    }

    #[test]
    fn route_changes_per_direction_and_version() {
        fn check<const B: bool>() {
            for version in ["1", "2"] {
                for (frames, batch) in [
                    (vec!["5m"], true),
                    (vec!["5m", "1m"], false),
                    (vec!["15m"], true),
                    (vec!["1M", "5m"], false),
                    (vec!["5m"], true),
                ] {
                    let mut stored = serde_json::json!({"enabled":true,"algorithmVersion":version,"params":{"timeframes":frames}});
                    if version=="2" {
                        stored["params"]=serde_json::json!({"timeframes":frames,"signalMode":"recognition","multiScale":true,"useWicks":true,"minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0});
                    }
                    let params=super::super::triangle_frames::decode_params::<B>(&stored).unwrap().unwrap();
                    assert_eq!(stored_timeframes_supported(&stored),batch);
                    assert_eq!(batch_supported(&params),batch);
                    if frames[0]=="1M" {
                        let feb=1_706_745_600;
                        let march=feb+29*86400;
                        let warm=params.indicator_params().warmup_frames(march).unwrap();
                        let closes=warm[0].boundaries_until(march).unwrap();
                        assert!(closes.ends_with(&[feb,march]));
                    }
                    stored["enabled"]=Value::Bool(false);
                    assert!(super::super::triangle_frames::decode_params::<B>(&stored).unwrap().is_none());
                }
            }
        }
        check::<true>();
        check::<false>();
    }

    fn row(instrument_id: i64, timeframe: &str, open: i64, close: i64) -> FrameRow {
        FrameRow {
            instrument_id,
            timeframe: timeframe.into(),
            open_time_unix: open,
            end_time_unix: close,
            open: "1.00000000".into(),
            high: "1.10000000".into(),
            low: "0.90000000".into(),
            close: "1.05000000".into(),
            volume: "10.00000000".into(),
            real_minutes: 15,
            expected_minutes: 15,
            high_time_unix: Some(open),
            low_time_unix: Some(open),
        }
    }

    #[test]
    fn timeframe_seconds_known_values() {
        assert_eq!(timeframe_seconds("15m").unwrap(), 900);
        assert_eq!(timeframe_seconds("30m").unwrap(), 1800);
        assert_eq!(timeframe_seconds("1h").unwrap(), 3600);
        assert!(timeframe_seconds("1M").is_err());
    }

    #[test]
    fn build_window_keeps_last_bars_and_marks_missing() {
        let boundary = 1_800_000;
        let frame = TriangleWarmupFrame {
            timeframe: "15m".into(),
            bars: 3,
            start_unix: boundary - 3 * 900,
        };
        let saved = HashMap::from([(
            boundary - 900,
            row(7, "15m", boundary - 1800, boundary - 900),
        )]);
        let head = row(7, "15m", boundary - 900, boundary);
        let window = build_window(&frame, 0, boundary, &saved, Some(&head), false).unwrap();
        assert_eq!(window.len(), 3);
        assert!(window[0].bar.is_none());
        assert!(window[1].bar.is_some());
        assert!(window[2].bar.is_some());
        assert_eq!(window[2].close_at, boundary);
    }

    #[test]
    fn append_event_is_idempotent_and_replaces_a_missing_boundary() {
        let boundary = 1_800_000;
        let frame = TriangleWarmupFrame {
            timeframe: "15m".into(),
            bars: 3,
            start_unix: boundary - 3 * 900,
        };
        let closed = row(7, "15m", boundary - 900, boundary);
        let mut window = VecDeque::new();
        window.push_back(
            row(7, "15m", boundary - 1800, boundary - 900)
                .event(0, false)
                .unwrap(),
        );
        append_event(&mut window, &frame, 0, boundary, Some(&closed), false).unwrap();
        assert_eq!(window.len(), 2);
        assert_eq!(window.back().unwrap().close_at, boundary);
        assert!(window.back().unwrap().bar.is_some());

        let mut missing = VecDeque::new();
        missing.push_back(missing_event(0, "15m", boundary - 900, boundary));
        append_event(&mut missing, &frame, 0, boundary, Some(&closed), false).unwrap();
        assert_eq!(missing.len(), 1);
        assert!(missing[0].bar.is_some());
        append_event(&mut missing, &frame, 0, boundary, Some(&closed), false).unwrap();
        assert_eq!(missing.len(), 1);
    }

    #[test]
    fn missing_opens_and_replace_missing_repair_a_late_frame() {
        let boundary = 1_800_000;
        let frame = TriangleWarmupFrame {
            timeframe: "15m".into(),
            bars: 2,
            start_unix: boundary - 2 * 900,
        };
        let mut state = InstrumentState::new(1);
        state.windows[0].push_back(missing_event(0, "15m", boundary - 1800, boundary - 900));
        state.windows[0].push_back(
            row(7, "15m", boundary - 900, boundary)
                .event(0, false)
                .unwrap(),
        );
        let missing = missing_opens(&state, std::slice::from_ref(&frame), boundary);
        assert_eq!(missing, vec![(0, boundary - 1800)]);
        let repaired = replace_missing(
            &mut state,
            std::slice::from_ref(&frame),
            boundary,
            &[row(7, "15m", boundary - 1800, boundary - 900)],
            false,
        )
        .unwrap();
        assert_eq!(repaired, BTreeSet::from([boundary - 900]));
        assert!(state.windows[0][0].bar.is_some());
    }

    #[test]
    fn evaluate_instrument_handles_a_flat_window() {
        let params = VersionedTrianglesParams::V1(DirectionalTrianglesParams::<true>::default());
        let boundary = 1_800_000_000;
        let timeframes = params.indicator_params().timeframes.clone();
        let mut windows = Vec::new();
        for (index, timeframe) in timeframes.iter().enumerate() {
            let seconds = timeframe_seconds(timeframe).unwrap();
            let mut window = VecDeque::new();
            for offset in (0..192).rev() {
                let close = boundary - offset * seconds;
                let bar = TriangleBar {
                    open_at: close - seconds,
                    open: Fixed::from_units(100_000_000).unwrap(),
                    high: Fixed::from_units(101_000_000).unwrap(),
                    low: Fixed::from_units(99_000_000).unwrap(),
                    close: Fixed::from_units(100_000_000).unwrap(),
                    volume: Fixed::from_units(1_000_000).unwrap(),
                };
                window.push_back(TriangleFrameEvent {
                    frame_index: index,
                    timeframe: timeframe.clone(),
                    close_at: close,
                    open_at: close - seconds,
                    bar: Some(bar),
                    extrema: Some((close - seconds, close - seconds)),
                });
            }
            windows.push(window);
        }
        let targets = HashSet::from([boundary]);
        let setups = evaluate_instrument::<true>(&params, &windows, &targets, 0).unwrap();
        assert!(setups.is_empty());
    }
    #[test]
    fn parity_with_replay_on_flat_window() {
        let params = VersionedTrianglesParams::V1(DirectionalTrianglesParams::<true>::default());
        let boundary = 1_800_000_000;
        let timeframes = params.indicator_params().timeframes.clone();
        let mut windows = Vec::new();
        let mut events = Vec::new();
        for (index, timeframe) in timeframes.iter().enumerate() {
            let seconds = timeframe_seconds(timeframe).unwrap();
            let mut window = VecDeque::new();
            for offset in (0..192).rev() {
                let close = boundary - offset * seconds;
                let bar = TriangleBar {
                    open_at: close - seconds,
                    open: Fixed::from_units(100_000_000).unwrap(),
                    high: Fixed::from_units(101_000_000).unwrap(),
                    low: Fixed::from_units(99_000_000).unwrap(),
                    close: Fixed::from_units(100_000_000).unwrap(),
                    volume: Fixed::from_units(1_000_000).unwrap(),
                };
                let event = TriangleFrameEvent {
                    frame_index: index,
                    timeframe: timeframe.clone(),
                    close_at: close,
                    open_at: close - seconds,
                    bar: Some(bar),
                    extrema: Some((close - seconds, close - seconds)),
                };
                window.push_back(event.clone());
                events.push(event);
            }
            windows.push(window);
        }
        events.sort_by_key(|event| event.close_at);
        let snapshot = crate::triangle_frames::TriangleFrameSnapshot {
            instrument_id: 7,
            target_unix: boundary,
            warmup_target_unix: boundary,
            warmup: params.indicator_params().warmup_frames(boundary).unwrap(),
            readiness: Vec::new(),
            events,
            snapshot_tokens: Vec::new(),
            ranges: Vec::new(),
            retained_bytes: 0,
        };
        let replay = crate::triangle_frames::replay_versioned_frames::<true>(
            &snapshot,
            &params,
            0,
            boundary,
            100,
            || false,
        )
        .unwrap();
        let live =
            evaluate_instrument::<true>(&params, &windows, &HashSet::from([boundary]), 0).unwrap();
        assert_eq!(live.len(), replay.len());
        assert!(live.is_empty());
    }

    #[test]
    #[ignore = "manual boundary benchmark; run with --release"]
    fn benchmark_boundary_evaluation_848() {
        let params = VersionedTrianglesParams::V1(DirectionalTrianglesParams::<true>::default());
        let boundary = 1_800_000_000;
        let timeframes = params.indicator_params().timeframes.clone();
        let states: Vec<Vec<VecDeque<TriangleFrameEvent>>> = (0..848)
            .map(|_| {
                timeframes
                    .iter()
                    .enumerate()
                    .map(|(index, timeframe)| {
                        let seconds = timeframe_seconds(timeframe).unwrap();
                        let mut window = VecDeque::new();
                        for offset in (0..192).rev() {
                            let close = boundary - offset * seconds;
                            window.push_back(TriangleFrameEvent {
                                frame_index: index,
                                timeframe: timeframe.clone(),
                                close_at: close,
                                open_at: close - seconds,
                                bar: Some(TriangleBar {
                                    open_at: close - seconds,
                                    open: Fixed::from_units(100_000_000).unwrap(),
                                    high: Fixed::from_units(101_000_000).unwrap(),
                                    low: Fixed::from_units(99_000_000).unwrap(),
                                    close: Fixed::from_units(100_000_000).unwrap(),
                                    volume: Fixed::from_units(1_000_000).unwrap(),
                                }),
                                extrema: Some((close - seconds, close - seconds)),
                            });
                        }
                        window
                    })
                    .collect()
            })
            .collect();
        let targets = HashSet::from([boundary]);
        let started = Instant::now();
        use rayon::prelude::*;
        let setups: usize = states
            .par_iter()
            .map(|windows| {
                evaluate_instrument::<true>(&params, windows, &targets, 0)
                    .unwrap()
                    .len()
            })
            .sum();
        eprintln!(
            "848 instruments x {} timeframes x 192 bars evaluated in {:?} (setups={setups})",
            timeframes.len(),
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn batch_checkpoint_upsert_binds_bytea_array() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; batch checkpoint binding test skipped");
            return;
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        let db = super::super::tests::Database::create(options).await;
        let first = vec![b'x'; 48];
        let mut tx = db.pool.begin().await.unwrap();
        upsert_checkpoints(
            &mut tx,
            "triangles_bullish",
            "1",
            vec!["bybit".into()],
            vec!["linear:T1".into()],
            vec![1],
            vec![60],
            vec![first.clone()],
            vec![0],
            &[0],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let row: (i64, i64, Vec<u8>) = sqlx::query_as(
            "select generation,next_open,checkpoint from triangle_fixed_checkpoints \
             where algorithm_id='triangles_bullish' and venue='bybit' and instrument='linear:T1'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(row, (1, 60, first));

        let second = vec![b'y'; 48];
        let mut tx = db.pool.begin().await.unwrap();
        upsert_checkpoints(
            &mut tx,
            "triangles_bullish",
            "1",
            vec!["bybit".into()],
            vec!["linear:T1".into()],
            vec![2],
            vec![120],
            vec![second.clone()],
            vec![0],
            &[60],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let row: (i64, i64, Vec<u8>) = sqlx::query_as(
            "select generation,next_open,checkpoint from triangle_fixed_checkpoints \
             where algorithm_id='triangles_bullish' and venue='bybit' and instrument='linear:T1'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(row, (2, 120, second));
        db.close().await;
    }
}
