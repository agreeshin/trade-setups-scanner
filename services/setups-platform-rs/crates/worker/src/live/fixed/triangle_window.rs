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
use setups_domain::triangles::{DirectionalTrianglesParams, VersionedTrianglesParams};
use setups_indicators::{Fixed, TriangleBar, TriangleWarmupFrame};
use setups_mdclient::{CatalogInstrument, MarketDataClient};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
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

async fn saved_frames(
    market: &PgPool,
    instrument_ids: &[i64],
    timeframe: &str,
    from_open: i64,
    to_open: i64,
) -> Result<Vec<FrameRow>, WorkerError> {
    if instrument_ids.is_empty() || to_open <= from_open {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(&format!(
        "select {FRAME_COLUMNS} from aggregated_candles \
         where timeframe=$1 and instrument_id=any($2) and open_time_unix >= $3 and open_time_unix < $4 \
         and real_minutes=expected_minutes and real_minutes>0 \
         order by instrument_id,open_time_unix"
    ))
    .bind(timeframe)
    .bind(instrument_ids)
    .bind(from_open)
    .bind(to_open)
    .fetch_all(market)
    .await
    .map_err(|e| invalid(e.to_string()))?;
    rows.iter().map(FrameRow::from_row).collect()
}

async fn head_frames(
    market: &PgPool,
    instrument_ids: &[i64],
    timeframe: &str,
    end_time: i64,
) -> Result<Vec<FrameRow>, WorkerError> {
    if instrument_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(&format!(
        "select {FRAME_COLUMNS} from aggregation_heads \
         where timeframe=$1 and instrument_id=any($2) and end_time_unix=$3 \
         order by instrument_id"
    ))
    .bind(timeframe)
    .bind(instrument_ids)
    .bind(end_time)
    .fetch_all(market)
    .await
    .map_err(|e| invalid(e.to_string()))?;
    rows.iter().map(FrameRow::from_row).collect()
}

async fn saved_by_open(
    market: &PgPool,
    instrument_ids: &[i64],
    timeframe: &str,
    opens: &[i64],
) -> Result<Vec<FrameRow>, WorkerError> {
    if instrument_ids.is_empty() || opens.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(&format!(
        "select {FRAME_COLUMNS} from aggregated_candles \
         where timeframe=$1 and instrument_id=any($2) and open_time_unix=any($3) \
         and real_minutes=expected_minutes and real_minutes>0 \
         order by instrument_id,open_time_unix"
    ))
    .bind(timeframe)
    .bind(instrument_ids)
    .bind(opens)
    .fetch_all(market)
    .await
    .map_err(|e| invalid(e.to_string()))?;
    rows.iter().map(FrameRow::from_row).collect()
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecentSetup {
    fingerprint: String,
    expires_at: i64,
}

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

#[derive(Debug, Clone)]
struct InstrumentState {
    pending: Vec<(i64, i64)>,
    generation: i64,
    committed_open: i64,
    config_hash: String,
    emit_from: i64,
    last_close: Vec<i64>,
    recent: Vec<RecentSetup>,
    windows: Vec<VecDeque<TriangleFrameEvent>>,
    warmup_done: bool,
}

impl InstrumentState {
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

    fn new(timeframes: usize, emit_from: i64, config_hash: String) -> Self {
        Self {
            generation: 0,
            pending: Vec::new(),
            committed_open: emit_from,
            config_hash,
            emit_from,
            last_close: vec![0; timeframes],
            recent: Vec::new(),
            windows: vec![VecDeque::new(); timeframes],
            warmup_done: false,
        }
    }

    fn state(&self, recent: Option<&Vec<RecentSetup>>) -> WindowState {
        WindowState {
            pending: self.pending.clone(),
            format: WINDOW_FORMAT.into(),
            config_hash: self.config_hash.clone(),
            emit_from: self.emit_from,
            last_close: self.last_close.clone(),
            recent: recent.unwrap_or(&self.recent).clone(),
        }
    }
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

/// The batched window assumes a fixed number of seconds per timeframe. A
/// calendar timeframe such as `1M` has no such constant; the caller must use
/// the per-instrument HTTP path instead of failing every boundary.
pub(crate) fn stored_timeframes_supported(stored: &Value) -> bool {
    stored
        .get("params")
        .and_then(|value| value.get("timeframes"))
        .and_then(Value::as_array)
        .is_none_or(|values| {
            values.iter().all(|value| {
                value
                    .as_str()
                    .is_some_and(|tf| timeframe_seconds(tf).is_ok())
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
    recovered: Option<(i64, HashSet<i64>)>,
    setups: Vec<(i64, TriangleSetup)>,
    recent: HashMap<i64, Vec<RecentSetup>>,
    late: usize,
    skipped: usize,
}

fn settings_status(
    version: &str,
    target: i64,
    selected: usize,
    ready: usize,
    waiting: usize,
    errors: usize,
    boundary_ms: u128,
    archive_lag_ms: u128,
    requests: usize,
    late: usize,
    skipped: usize,
    last_error: Option<&str>,
) -> serde_json::Value {
    let state = if errors > 0 {
        if ready == 0 && waiting == 0 {
            "error"
        } else {
            "warming"
        }
    } else if waiting > 0 {
        "warming"
    } else {
        "ready"
    };
    serde_json::json!({
        "state": state,
        "running": true,
        "algorithmVersion": version,
        "total": selected,
        "ready": ready,
        "waiting": waiting,
        "deferred": waiting,
        "errors": errors,
        "targetUnix": target,
        "boundaryMs": boundary_ms as u64,
        "archiveLagMs": archive_lag_ms as u64,
        "requests": requests,
        "lateSetups": late,
        "skippedLate": skipped,
        "lastError": last_error,
        "lastScanAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    })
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

struct Engine<const B: bool> {
    pool: PgPool,
    market: PgPool,
    params: VersionedTrianglesParams<B>,
    algorithm_id: &'static str,
    version: String,
    config_hash: String,
    catalog: Option<(Instant, Vec<CatalogInstrument>)>,
    states: HashMap<i64, InstrumentState>,
    admitted: HashMap<i64, i64>,
    /// The last boundary whose full pass (including the checkpoint write) has
    /// completed. Without it the loop would repeat the whole pass on every
    /// status poll during the boundary minute and rewrite every checkpoint.
    last_processed: i64,
    recovery_resume: Option<Instant>,
}

impl<const B: bool> Engine<B> {
    fn new(
        pool: PgPool,
        market: PgPool,
        params: VersionedTrianglesParams<B>,
        algorithm_id: &'static str,
        version: String,
    ) -> Self {
        Self {
            pool,
            market,
            config_hash: params_hash(&params),
            params,
            algorithm_id,
            version,
            catalog: None,
            states: HashMap::new(),
            admitted: HashMap::new(),
            last_processed: 0,
            recovery_resume: None,
        }
    }

    fn frames(&self, target: i64) -> Result<Vec<TriangleWarmupFrame>, WorkerError> {
        self.params
            .indicator_params()
            .warmup_frames(target)
            .map_err(detector_error)
    }

    fn boundary(&self, target: i64) -> Result<bool, WorkerError> {
        let frames = self.frames(target)?;
        Ok(frames.iter().any(|frame| {
            frame
                .boundaries_until(target)
                .map(|values| values.last() == Some(&target))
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
        let rows = sqlx::query("select venue,instrument,generation,next_open,checkpoint,emit_from_open from triangle_fixed_checkpoints where algorithm_id=$1 and algorithm_version=$2 and instrument=any($3)")
            .bind(self.algorithm_id)
            .bind(&self.version)
            .bind(&keys)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| invalid(e.to_string()))?;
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
            let key = (
                item.exchange.clone(),
                format!("{}:{}", item.category, item.symbol),
            );
            if self.states.contains_key(&item.id) {
                continue;
            }
            let state = if let Some((generation, next_open, bytes, emit_from)) = by_key.get(&key) {
                let Some(emit_from) = emit_from else {
                    eprintln!(
                        "triangle checkpoint missing emission floor: {} {}",
                        self.algorithm_id, item.id
                    );
                    continue;
                };
                if let Ok(saved) = serde_json::from_slice::<WindowState>(bytes) {
                    if saved.format == WINDOW_FORMAT
                        && saved.config_hash == self.config_hash
                        && saved.emit_from == *emit_from
                        && saved.last_close.len() == frames.len()
                    {
                        InstrumentState {
                            generation: *generation,
                            committed_open: *next_open,
                            config_hash: self.config_hash.clone(),
                            emit_from: saved.emit_from,
                            last_close: saved.last_close,
                            pending: saved.pending,
                            recent: saved.recent,
                            windows: vec![VecDeque::new(); frames.len()],
                            warmup_done: false,
                        }
                    } else {
                        InstrumentState {
                            generation: *generation,
                            committed_open: *next_open,
                            config_hash: self.config_hash.clone(),
                            emit_from: *emit_from,
                            last_close: vec![*next_open; frames.len()],
                            pending: Vec::new(),
                            recent: Vec::new(),
                            windows: vec![VecDeque::new(); frames.len()],
                            warmup_done: false,
                        }
                    }
                } else {
                    InstrumentState {
                        generation: *generation,
                        committed_open: *next_open,
                        config_hash: self.config_hash.clone(),
                        emit_from: *emit_from,
                        last_close: vec![*next_open; frames.len()],
                        pending: Vec::new(),
                        recent: Vec::new(),
                        windows: vec![VecDeque::new(); frames.len()],
                        warmup_done: false,
                    }
                }
            } else {
                let floor = self
                    .admitted
                    .get(&item.id)
                    .ok_or_else(|| invalid("missing triangle admission"))?;
                InstrumentState::new(frames.len(), *floor, self.config_hash.clone())
            };
            self.states.insert(item.id, state);
        }
        Ok(())
    }

    async fn warmup(
        &mut self,
        selected: &[CatalogInstrument],
        frames: &[TriangleWarmupFrame],
        boundary: i64,
    ) -> Result<(), WorkerError> {
        let ids: Vec<i64> = selected.iter().map(|item| item.id).collect();
        for chunk in ids.chunks(200) {
            for (index, frame) in frames.iter().enumerate() {
                let saved = saved_frames(
                    &self.market,
                    chunk,
                    &frame.timeframe,
                    frame.start_unix,
                    boundary,
                )
                .await?;
                let mut by_instrument: HashMap<i64, HashMap<i64, FrameRow>> = HashMap::new();
                for row in saved {
                    by_instrument
                        .entry(row.instrument_id)
                        .or_default()
                        .insert(row.end_time_unix, row);
                }
                let heads = head_frames(&self.market, chunk, &frame.timeframe, boundary).await?;
                let mut heads_by_instrument: HashMap<i64, FrameRow> = HashMap::new();
                for row in heads {
                    if row.complete() {
                        heads_by_instrument.insert(row.instrument_id, row);
                    }
                }
                for id in chunk {
                    let Some(state) = self.states.get_mut(id) else {
                        continue;
                    };
                    let saved = by_instrument.remove(id).unwrap_or_default();
                    let head = heads_by_instrument.get(id);
                    let window = build_window(
                        frame,
                        index,
                        boundary,
                        &saved,
                        head,
                        require_extrema(&self.params),
                    )?;
                    state.last_close[index] =
                        window.back().map(|event| event.close_at).unwrap_or(0);
                    state.windows[index] = window;
                }
            }
        }
        for item in selected {
            if let Some(state) = self.states.get_mut(&item.id) {
                state.warmup_done = true;
            }
        }
        Ok(())
    }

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

    async fn repair(
        &mut self,
        selected: &[CatalogInstrument],
        frames: &[TriangleWarmupFrame],
        boundary: i64,
        repaired: &mut BTreeSet<(i64, i64)>,
    ) -> Result<(), WorkerError> {
        let mut missing: Vec<(i64, usize, i64)> = Vec::new();
        for item in selected {
            if let Some(state) = self.states.get(&item.id) {
                for (index, open) in missing_opens(state, frames, boundary) {
                    missing.push((item.id, index, open));
                }
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        for (index, frame) in frames.iter().enumerate() {
            let entries: Vec<(i64, i64)> = missing
                .iter()
                .filter(|(_, i, _)| *i == index)
                .map(|(id, _, open)| (*id, *open))
                .collect();
            if entries.is_empty() {
                continue;
            }
            let mut ids: Vec<i64> = entries.iter().map(|(id, _)| *id).collect();
            ids.sort_unstable();
            ids.dedup();
            for chunk in ids.chunks(200) {
                let opens: Vec<i64> = entries
                    .iter()
                    .filter(|(id, _)| chunk.contains(id))
                    .map(|(_, open)| *open)
                    .collect();
                let rows = saved_by_open(&self.market, chunk, &frame.timeframe, &opens).await?;
                for row in &rows {
                    if let Some(state) = self.states.get_mut(&row.instrument_id) {
                        let closes = replace_missing(
                            state,
                            frames,
                            boundary,
                            std::slice::from_ref(row),
                            require_extrema(&self.params),
                        )?;
                        for close in closes {
                            repaired.insert((row.instrument_id, close));
                        }
                    }
                }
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

    async fn readiness(
        &self,
        selected: &[CatalogInstrument],
        frames: &[TriangleWarmupFrame],
        boundary: i64,
    ) -> Result<(u128, usize, HashMap<(i64, String), FrameRow>), WorkerError> {
        let started = Instant::now();
        let mut requests = 0usize;
        let closing: Vec<usize> = frames
            .iter()
            .enumerate()
            .filter_map(|(index, frame)| {
                frame
                    .boundaries_until(boundary)
                    .ok()
                    .and_then(|values| (values.last() == Some(&boundary)).then_some(index))
            })
            .collect();
        let mut rows: HashMap<(i64, String), FrameRow> = HashMap::new();
        for index in closing {
            let frame = &frames[index];
            let seconds = timeframe_seconds(&frame.timeframe)?;
            let ids: Vec<_> = selected
                .iter()
                .map(|item| item.id)
                .filter(|id| {
                    !self.states[id].windows[index]
                        .back()
                        .is_some_and(|bar| bar.close_at == boundary && bar.bar.is_some())
                })
                .collect();
            for chunk in ids.chunks(200) {
                let saved = saved_frames(
                    &self.market,
                    chunk,
                    &frame.timeframe,
                    boundary - seconds,
                    boundary,
                )
                .await?;
                let heads = head_frames(&self.market, chunk, &frame.timeframe, boundary).await?;
                requests += 2;
                for row in saved.into_iter().chain(heads) {
                    if row.complete() && row.end_time_unix == boundary {
                        rows.entry((row.instrument_id, row.timeframe.clone()))
                            .or_insert(row);
                    }
                }
            }
        }
        Ok((started.elapsed().as_millis(), requests, rows))
    }

    async fn persist(
        &mut self,
        selected: &[CatalogInstrument],
        boundary: i64,
        outcome: &mut BatchOutcome,
        expected: &Value,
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
            || selected
                .iter()
                .any(|item| item.status != "active" || !self.states.contains_key(&item.id))
        {
            return Err(invalid("invalid triangle selection"));
        }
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
        let current: Option<serde_json::Value> =
            sqlx::query_scalar("select value from settings where key=$1 for share")
                .bind(format!("algorithm:{}", self.algorithm_id))
                .fetch_optional(&mut *tx)
                .await?;
        let Some(current) = current else {
            return Err(invalid("triangle settings disappeared"));
        };
        if super::super::detector_settings(current.clone())
            != super::super::detector_settings(expected.clone())
            || super::triangle_frames::fixed_version(&current)? != self.version
            || crate::live::fixed::triangle_frames::decode_params::<B>(&current)?.as_ref()
                != Some(&self.params)
        {
            return Err(invalid("triangle params changed before commit"));
        }
        let fixed = setups_domain::parameter_metadata::fixed_analytics(
            self.algorithm_id,
            current.get("fixedAnalytics"),
        )
        .map_err(invalid)?;
        // Fence the entire batch before taking setup/outbox locks, as in HTTP publication.
        check_stop()?;
        let next_opens = self
            .stage_checkpoints(&mut tx, selected, boundary, outcome)
            .await?;
        let params_value =
            serde_json::to_value(&self.params).map_err(|e| WorkerError::Json(e.to_string()))?;
        for (instrument_id, setup) in &outcome.setups {
            check_stop()?;
            let Some(item) = selected.iter().find(|item| item.id == *instrument_id) else {
                return Err(invalid("unselected triangle setup"));
            };
            let details =
                serde_json::to_value(setup).map_err(|e| WorkerError::Json(e.to_string()))?;
            let id: Option<i32> = sqlx::query_scalar(
                "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,fixed_recommendation) \
                 values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
                 on conflict (exchange_code,category,symbol,algorithm_id,algorithm_version,open_time,coalesce(details#>>'{figure,id}','')) \
                 where adaptive_slot_id is null and algorithm_id in ('triangles_bullish','triangles_bearish') do nothing returning id"
            )
            .bind(&item.exchange).bind(&item.category).bind(&item.symbol)
            .bind(self.algorithm_id).bind(&self.version).bind(&params_value)
            .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.open_time_unix, 0).ok_or_else(|| invalid("invalid triangle open time"))?)
            .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.close_time_unix, 0).ok_or_else(|| invalid("invalid triangle close time"))?)
            .bind(setup.close_price.to_string()).bind(&details).bind(&fixed)
            .fetch_optional(&mut *tx).await?;
            let Some(id) = id else { continue };
            setups_db::telegram::fixed_triangle(
                &mut tx,
                id,
                self.algorithm_id,
                &params_value,
                setup.close_time_unix,
                details,
            )
            .await?;
        }
        check_stop()?;
        tx.commit().await?;
        for (item, (cursor, pending)) in selected.iter().zip(next_opens) {
            let state = self.states.get_mut(&item.id).unwrap();
            state.pending = pending;
            state.committed_open = cursor;
            state.generation += 1;
            if let Some(recent) = outcome.recent.remove(&item.id) {
                state.recent = recent;
            }
        }
        Ok(())
    }

    async fn stage_checkpoints(
        &mut self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        selected: &[CatalogInstrument],
        boundary: i64,
        outcome: &BatchOutcome,
    ) -> Result<Vec<(i64, Vec<(i64, i64)>)>, WorkerError> {
        let mut venues = Vec::new();
        let mut instruments = Vec::new();
        let mut generations = Vec::new();
        let mut next_opens = Vec::new();
        let mut checkpoints = Vec::new();
        let mut emit_froms = Vec::new();
        let mut expected_opens = Vec::new();
        let mut pending = Vec::new();
        for item in selected {
            let state = &self.states[&item.id];
            let mut staged = state.state(outcome.recent.get(&item.id));
            let max_close = if let Some((at, _)) = &outcome.recovered {
                state.committed_open.max(*at)
            } else {
                state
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
                } else if state.needs_replay(max_close) {
                    staged.defer(&self.params, max_close, max_close)?;
                } else if max_close == boundary && !state.windows.iter().all(VecDeque::is_empty) {
                    staged.finish(&self.params, max_close)?;
                }
            }
            let bytes =
                serde_json::to_vec(&staged).map_err(|e| WorkerError::Json(e.to_string()))?;
            pending.push(staged.pending);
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
        if !upsert_checkpoints(
            tx,
            self.algorithm_id,
            &self.version,
            venues,
            instruments,
            generations,
            next_opens.clone(),
            checkpoints,
            emit_froms,
            &expected_opens,
        )
        .await?
        {
            self.states.clear();
            return Err(invalid("triangle checkpoint CAS lost; reload required"));
        }
        Ok(next_opens.into_iter().zip(pending).collect())
    }

    async fn run(
        &mut self,
        market: Arc<MarketDataClient>,
        stopped: Arc<AtomicBool>,
        notify: Arc<Notify>,
    ) -> Result<(), WorkerError> {
        let status_key = format!("live-directional-status:{}", self.algorithm_id);
        let mut plan = String::new();
        // A repaired bar is no longer missing on retry, even if persistence failed.
        let mut repaired = BTreeSet::new();
        let mut missing = BTreeSet::<(i64, usize, i64)>::new();
        let mut polling: Option<(i64, Instant)> = None;
        let mut retry_target = None;
        let mut after = (0, 0);
        loop {
            if stopped.load(Ordering::SeqCst) {
                break;
            }
            let now = chrono::Utc::now().timestamp();
            let minute = now.div_euclid(60) * 60;
            if polling.is_some_and(|(at, deadline)| Instant::now() >= deadline || at < minute) {
                polling = None;
                retry_target = None;
            }
            if retry_target.is_some_and(|at| at < minute) && self.boundary(minute)? {
                retry_target = None;
            }
            let target = retry_target
                .or_else(|| polling.map(|(at, _)| at))
                .unwrap_or(minute);
            let enabled = setups_db::settings_get(&self.pool, "live")
                .await?
                .is_some_and(|value| value["enabled"] == serde_json::json!(true));
            let stored =
                setups_db::settings_get(&self.pool, &format!("algorithm:{}", self.algorithm_id))
                    .await?;
            let Some(stored) = stored else {
                // The algorithm was deleted; let the outer loop wait for a new
                // configuration instead of publishing with stale parameters.
                return Ok(());
            };
            if stored.get("enabled").and_then(Value::as_bool) != Some(true) {
                return Ok(());
            }
            if !enabled {
                self.admit(&[], minute);
                repaired.clear();
                missing.clear();
                after = (0, 0);
                self.recovery_resume = None;
                polling = None;
                retry_target = None;
                plan.clear();
                self.catalog = None;
                let _ = setups_db::settings_set(
                    &self.pool,
                    &status_key,
                    &serde_json::json!({
                        "state":"disabled","running":false,"algorithmVersion":self.version,
                        "lastScanAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
                    }),
                )
                .await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            match crate::live::fixed::triangle_frames::decode_params::<B>(&stored) {
                Ok(Some(current)) => {
                    let current_value = serde_json::to_value(&current)
                        .map_err(|e| WorkerError::Json(e.to_string()))?;
                    let self_value = serde_json::to_value(&self.params)
                        .map_err(|e| WorkerError::Json(e.to_string()))?;
                    if current_value != self_value {
                        return Ok(());
                    }
                }
                Ok(None) | Err(_) => return Ok(()),
            }
            let next_plan = serde_json::json!([enabled, stored]).to_string();
            let changed = next_plan != plan;
            plan = next_plan;
            let started = Instant::now();
            let catalog = match self.catalog(&market).await {
                Ok(items) => items,
                Err(error) => {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(
                            &self.version,
                            target,
                            0,
                            0,
                            0,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            Some(&error.to_string()),
                        ),
                    )
                    .await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            let mut selected = match self.select(&catalog, minute).await {
                Ok(items) => items,
                Err(error) => {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(
                            &self.version,
                            target,
                            0,
                            0,
                            0,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            Some(&error.to_string()),
                        ),
                    )
                    .await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            repaired.retain(|(id, _)| self.admitted.contains_key(id));
            missing.retain(|(id, _, _)| self.admitted.contains_key(id));
            if selected.is_empty() {
                polling = None;
                retry_target = None;
                let _ = setups_db::settings_set(
                    &self.pool,
                    &status_key,
                    &settings_status(&self.version, target, 0, 0, 0, 0, 0, 0, 0, 0, 0, None),
                )
                .await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            if let Err(error) = self
                .admit_durable(&selected, minute, &stored, &stopped)
                .await
            {
                eprintln!("triangle admission {} failed: {error}", self.algorithm_id);
                tokio::time::sleep(STATUS_POLL).await;
                continue;
            }
            if !self.boundary(target)?
                || (target <= self.last_processed
                    && !changed
                    && retry_target.is_none()
                    && polling.is_none())
            {
                if let Err(error) = self
                    .recover(&selected, minute, &stored, &stopped, &mut after)
                    .await
                {
                    eprintln!("triangle recovery {} failed: {error}", self.algorithm_id);
                }
                if changed {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(&self.version, target, 0, 0, 0, 0, 0, 0, 0, 0, 0, None),
                    )
                    .await;
                }
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            let _priority = setups_domain::live_priority::Guard::acquire();
            let frames = match self.frames(target) {
                Ok(frames) => frames,
                Err(error) => {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(
                            &self.version,
                            target,
                            selected.len(),
                            0,
                            0,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            Some(&error.to_string()),
                        ),
                    )
                    .await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            if selected
                .iter()
                .any(|item| !self.states.contains_key(&item.id))
            {
                if let Err(error) = self.load_states(&selected, &frames).await {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(
                            &self.version,
                            target,
                            selected.len(),
                            0,
                            0,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            Some(&error.to_string()),
                        ),
                    )
                    .await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            }
            let before = selected.len();
            selected.retain(|item| self.states.contains_key(&item.id));
            let missing_floor = before - selected.len();
            if selected.is_empty() {
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            let total = selected.len();
            let monitored: Vec<_> = selected.iter().map(|item| item.id).collect();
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
            let needs_warmup = selected
                .iter()
                .any(|item| !self.states[&item.id].warmup_done)
                || selected.iter().any(|item| {
                    let state = &self.states[&item.id];
                    state
                        .last_close
                        .iter()
                        .zip(frames.iter())
                        .any(|(last, frame)| {
                            *last < target - timeframe_seconds(&frame.timeframe).unwrap_or(i64::MAX)
                        })
                });
            if needs_warmup {
                if let Err(error) = self.warmup(&selected, &frames, target).await {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(
                            &self.version,
                            target,
                            selected.len(),
                            0,
                            0,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            Some(&error.to_string()),
                        ),
                    )
                    .await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            }
            // Read once. Never hold a ready frame behind a percentage gate.
            let (archive_lag, requests, boundary_rows) = match self
                .readiness(&selected, &frames, target)
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(
                            &self.version,
                            target,
                            selected.len(),
                            0,
                            0,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            Some(&error.to_string()),
                        ),
                    )
                    .await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            if let Err(error) = self
                .append_boundary(&selected, &frames, target, &boundary_rows)
                .await
            {
                let _ = setups_db::settings_set(
                    &self.pool,
                    &status_key,
                    &settings_status(
                        &self.version,
                        target,
                        selected.len(),
                        0,
                        selected.len(),
                        1,
                        started.elapsed().as_millis(),
                        archive_lag,
                        requests,
                        0,
                        0,
                        Some(&error.to_string()),
                    ),
                )
                .await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            retry_target = Some(target);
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
            match self.repair(&selected, &frames, target, &mut repaired).await {
                Ok(()) => (),
                Err(error) => {
                    let _ = setups_db::settings_set(
                        &self.pool,
                        &status_key,
                        &settings_status(
                            &self.version,
                            target,
                            total,
                            0,
                            total,
                            1,
                            started.elapsed().as_millis(),
                            archive_lag,
                            requests,
                            0,
                            0,
                            Some(&error.to_string()),
                        ),
                    )
                    .await;
                    tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                    continue;
                }
            };
            // Readiness describes warmup, not publication eligibility or delivery lag.
            let mut by_frame = serde_json::Map::new();
            let mut warming = HashSet::new();
            for (index, frame) in frames.iter().enumerate() {
                let mut count = 0;
                for &id in &monitored {
                    let window = &self.states[&id].windows[index];
                    if window.iter().filter(|e| e.bar.is_some()).count() < frame.bars as usize {
                        warming.insert(id);
                        count += 1;
                    }
                }
                by_frame.insert(frame.timeframe.clone(), serde_json::json!(count));
            }
            let waiting = warming.len();
            let ready = total - waiting;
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
            let (evaluated, evaluation_errors): (Vec<(i64, Vec<TriangleSetup>)>, usize) = {
                let states = &self.states;
                let params = &self.params;
                use rayon::prelude::*;
                selected
                    .par_iter()
                    .fold(
                        || (Vec::new(), 0usize),
                        |(mut out, mut errors), item| {
                            let Some(state) = states.get(&item.id) else {
                                return (out, errors);
                            };
                            let Some(targets) = target_closes.get(&item.id) else {
                                return (out, errors);
                            };
                            match evaluate_instrument::<B>(
                                params,
                                &state.windows,
                                targets,
                                state.emit_from,
                            ) {
                                Ok(setups) => out.push((item.id, setups)),
                                Err(_) => errors += 1,
                            }
                            (out, errors)
                        },
                    )
                    .reduce(
                        || (Vec::new(), 0usize),
                        |(mut left, left_errors), (right, right_errors)| {
                            left.extend(right);
                            (left, left_errors + right_errors)
                        },
                    )
            };
            let mut outcome = BatchOutcome {
                recovered: None,
                setups: Vec::new(),
                recent: HashMap::new(),
                late: 0,
                skipped: 0,
            };
            for (id, setups) in evaluated {
                let Some(state) = self.states.get(&id) else {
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
                    let fingerprint = fingerprint::<B>(&self.params, &setup)?;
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
                    outcome.setups.push((id, setup));
                }
                if recent.len() > MAX_RECENT {
                    let excess = recent.len() - MAX_RECENT;
                    recent.drain(..excess);
                }
                outcome.recent.insert(id, recent);
            }
            let result = if evaluation_errors > 0 {
                Err(invalid(format!(
                    "triangle detector failed for {evaluation_errors} instruments"
                )))
            } else if selected.is_empty() {
                Ok(())
            } else {
                self.persist(&selected, target, &mut outcome, &stored, &stopped)
                    .await
            };
            if let Err(error) = result {
                let _ = setups_db::settings_set(
                    &self.pool,
                    &status_key,
                    &settings_status(
                        &self.version,
                        target,
                        selected.len(),
                        ready,
                        waiting,
                        1,
                        started.elapsed().as_millis(),
                        archive_lag,
                        requests,
                        0,
                        outcome.skipped,
                        Some(&error.to_string()),
                    ),
                )
                .await;
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
            let committed: HashSet<_> = selected.iter().map(|item| item.id).collect();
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
            repaired.retain(|(id, _)| !committed.contains(id));
            retry_target = None;
            let deadline = polling.map_or(started + READINESS_MAX, |(_, deadline)| deadline);
            polling = (missing.iter().any(|(_, _, at)| *at == target) && Instant::now() < deadline)
                .then_some((target, deadline));
            self.last_processed = target;
            let evaluation_error = (missing_floor > 0).then(|| {
                format!(
                    "missing triangle checkpoint emission floor for {missing_floor} instruments"
                )
            });
            let mut status = settings_status(
                &self.version,
                target,
                total,
                ready,
                waiting,
                missing_floor,
                started.elapsed().as_millis(),
                archive_lag,
                requests,
                outcome.late,
                outcome.skipped,
                evaluation_error.as_deref(),
            );
            status["waitingByTimeframe"] = Value::Object(by_frame);
            status["pendingFrameCloses"] = serde_json::json!(missing.len());
            let _ = setups_db::settings_set(&self.pool, &status_key, &status).await;
            let delay = if polling.is_some() {
                READINESS_POLL
            } else {
                STATUS_POLL
            };
            tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(delay)=>{} }
        }
        Ok(())
    }
}

pub(crate) async fn run_side_batched<const B: bool>(
    pool: PgPool,
    market_data: PgPool,
    market: Arc<MarketDataClient>,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
) -> Result<(), WorkerError> {
    let algorithm_id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
    loop {
        if stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        let stored = match setups_db::settings_get(&pool, &format!("algorithm:{algorithm_id}"))
            .await
        {
            Ok(value) => value,
            Err(error) => {
                eprintln!("triangle batched live {algorithm_id} settings read failed: {error}");
                tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
                continue;
            }
        };
        let Some(stored) = stored else {
            // The algorithm may be configured later; keep the runtime alive.
            let _ = setups_db::settings_set(
                &pool,
                &format!("live-directional-status:{algorithm_id}"),
                &serde_json::json!({
                    "state":"disabled","running":false,
                    "lastScanAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
                }),
            )
            .await;
            tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
            continue;
        };
        let Some(params) = crate::live::fixed::triangle_frames::decode_params::<B>(&stored)
            .ok()
            .flatten()
        else {
            let _ = setups_db::settings_set(
                &pool,
                &format!("live-directional-status:{algorithm_id}"),
                &serde_json::json!({
                    "state":"disabled","running":false,
                    "lastScanAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
                }),
            )
            .await;
            tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
            continue;
        };
        let version = crate::live::fixed::triangle_frames::fixed_version(&stored)
            .ok()
            .unwrap_or("1")
            .to_owned();
        let mut engine = Engine::new(
            pool.clone(),
            market_data.clone(),
            params,
            algorithm_id,
            version,
        );
        if let Err(error) = engine
            .run(market.clone(), stopped.clone(), notify.clone())
            .await
        {
            eprintln!("triangle batched live {algorithm_id} pass failed: {error}");
            tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
        }
    }
}

#[cfg(test)]
mod publication_tests;

#[cfg(test)]
mod tests {
    use super::*;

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
        let mut state = InstrumentState::new(1, 0, "test".into());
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
