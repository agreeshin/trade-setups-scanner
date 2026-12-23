//! Saved-aggregate input for directional triangles. This module never reduces
//! higher timeframes from minute candles and never scans minute history.
use crate::WorkerError;
use setups_detector::quality::QualityReason;
use setups_detector::triangles::{TriangleFrameDetector, TriangleSetup};
use setups_domain::triangles::VersionedTrianglesParams;
use setups_indicators::{Fixed, TriangleBar, TriangleParams, TriangleWarmupFrame};
use setups_mdclient::{
    AggregateChartQuery, CandlesQuery, MarketDataClient, MdClientError, TailBatchQuery,
    TailReadGuardQuery, TailReadToken,
};
use std::collections::BTreeMap;
use std::mem::size_of;
use std::time::Duration;

const PAGE_BARS: u32 = 1000;
const AGGREGATE_SNAPSHOT_RESTARTS: usize = 3;

fn aggregate_snapshot_changed(error: &MdClientError) -> bool {
    matches!(error, MdClientError::Http { status: 409, body }
        if body.contains("aggregate_snapshot_changed"))
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriangleFrameEvent {
    pub frame_index: usize,
    pub timeframe: String,
    pub close_at: i64,
    pub open_at: i64,
    pub bar: Option<TriangleBar>,
    pub extrema: Option<(i64, i64)>,
}

#[derive(Debug, Clone)]
pub struct TriangleFrameReadiness {
    pub timeframe: String,
    pub required_bars: u32,
    pub complete_bars: u32,
    /// Bars actually present in the warmup window; unlike `complete_bars`,
    /// a local gap does not reset this count.
    pub available_bars: u32,
    pub latest_complete: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriangleFrameSnapshot {
    pub instrument_id: i64,
    pub target_unix: i64,
    pub warmup_target_unix: i64,
    pub warmup: Vec<TriangleWarmupFrame>,
    #[serde(skip)]
    pub readiness: Vec<TriangleFrameReadiness>,
    pub events: Vec<TriangleFrameEvent>,
    pub snapshot_tokens: Vec<TailReadToken>,
    pub ranges: Vec<(usize, i64, i64)>,
    #[serde(skip)]
    pub retained_bytes: usize,
}

impl TriangleFrameSnapshot {
    /// Separate attachment; only publish the returned prefix after a successful write.
    pub fn write_study_frames(&self, mut out: &mut [u8]) -> Result<usize, WorkerError> {
        let capacity = out.len();
        self.stream_study_frames(&mut out).map_err(|e| source(e.to_string()))?;
        Ok(capacity - out.len())
    }

    pub fn stream_study_frames(&self, out: impl std::io::Write) -> std::io::Result<()> {
        serde_json::to_writer(out, &(1u8, self))?;
        Ok(())
    }

    pub fn read_study_frames(
        bytes: &[u8],
        minute_digest: &[u8; 32],
        expected: &[u8; 32],
        max_encoded: usize,
        max_retained: usize,
    ) -> Result<Self, WorkerError> {
        if bytes.len() > max_encoded {
            return Err(source("triangle attachment too large"));
        }
        let (version, mut input): (u8, Self) =
            serde_json::from_slice(bytes).map_err(|e| source(e.to_string()))?;
        if version != 1 || input.study_digest(minute_digest)? != *expected {
            return Err(source("triangle study attachment mismatch"));
        }
        input.finish_metadata()?;
        if input.retained_bytes > max_retained {
            return Err(source("triangle snapshot exceeds memory budget"));
        }
        Ok(input)
    }

    /// Bind validated groups to the existing study input without changing its codec.
    pub fn study_digest(&self, minute_digest: &[u8; 32]) -> Result<[u8; 32], WorkerError> {
        use sha2::{Digest, Sha256};
        if self.ranges.len() != self.snapshot_tokens.len() {
            return Err(source("missing triangle study revision"));
        }
        let mut hash = Sha256::new();
        let encode = |error: serde_json::Error| source(error.to_string());
        serde_json::to_writer(
            &mut hash,
            &(
                "triangle-study-frames-v1",
                minute_digest,
                self.instrument_id,
                self.warmup_target_unix,
                self.target_unix,
                self.warmup.len(),
                &self.ranges,
                &self.snapshot_tokens,
                self.events.len(),
            ),
        )
        .map_err(encode)?;
        for frame in &self.warmup {
            serde_json::to_writer(&mut hash, &(&frame.timeframe, frame.start_unix, frame.bars))
                .map_err(encode)?;
        }
        for event in &self.events {
            serde_json::to_writer(
                &mut hash,
                &(
                    event.frame_index,
                    &event.timeframe,
                    event.open_at,
                    event.close_at,
                    event.bar,
                    event.extrema,
                ),
            )
            .map_err(encode)?;
        }
        Ok(hash.finalize().into())
    }
}

fn source(message: impl Into<String>) -> WorkerError {
    WorkerError::Source(message.into())
}

fn fixed(value: &str) -> Result<Fixed, WorkerError> {
    value
        .parse()
        .map_err(|_| source("invalid triangle aggregate decimal"))
}

fn bar(row: &setups_mdclient::AggregateChartCandle) -> Result<Option<TriangleBar>, WorkerError> {
    let Some(values) = row.candle.as_ref() else {
        return Ok(None);
    };
    if !row.time_closed || !row.real_complete || row.current {
        return Ok(None);
    }
    Ok(Some(TriangleBar {
        open_at: row.open_time_unix,
        open: fixed(&values.open)?,
        high: fixed(&values.high)?,
        low: fixed(&values.low)?,
        close: fixed(&values.close)?,
        volume: fixed(&values.volume)?,
    }))
}

async fn read_complete_frame(
    market: &MarketDataClient,
    instrument_id: i64,
    timeframe: &str,
    from_unix: i64,
    target_unix: i64,
    page_permit: &mut (dyn FnMut() -> Result<(), WorkerError> + Send),
) -> Result<(Vec<TriangleFrameEvent>, TailReadToken, usize), WorkerError> {
    if timeframe == "1m" {
        return read_complete_minute_frame(
            market,
            instrument_id,
            from_unix,
            target_unix,
            page_permit,
        )
        .await;
    }
    let mut rows = BTreeMap::new();
    let mut after = None;
    let mut snapshot = None;
    let mut snapshot_restarts = AGGREGATE_SNAPSHOT_RESTARTS;
    loop {
        page_permit()?;
        let page = match market
            .chart_aggregate_page(&AggregateChartQuery {
                instrument_id,
                timeframe,
                from_unix,
                to_unix: target_unix,
                limit: PAGE_BARS,
                after_unix: after,
                snapshot: snapshot.as_ref(),
                cutoff_unix: Some(target_unix),
                include_partial: false,
            })
            .await
        {
            Ok(page) => page,
            Err(error) if snapshot_restarts > 0 && aggregate_snapshot_changed(&error) => {
                snapshot_restarts -= 1;
                rows.clear();
                after = None;
                snapshot = None;
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            Err(error) => return Err(source(error.to_string())),
        };
        page.snapshot
            .validate()
            .map_err(|e| source(e.to_string()))?;
        if snapshot
            .as_ref()
            .is_some_and(|expected| expected != &page.snapshot)
        {
            return Err(source("triangle aggregate snapshot changed"));
        }
        if page.candles.len() > PAGE_BARS as usize
            || (page.next_cursor_unix.is_some()
                && page.next_cursor_unix != page.candles.last().map(|row| row.open_time_unix))
        {
            return Err(source("invalid triangle aggregate page"));
        }
        for row in page.candles {
            if row.instrument_id != instrument_id
                || row.timeframe != timeframe
                || row.open_time_unix < from_unix
                || row.end_time_unix > target_unix
                || row.end_time_unix <= row.open_time_unix
                || row.open_time_unix % 60 != 0
            {
                return Err(source("invalid triangle aggregate row"));
            }
            if let Some(previous) = after
                && row.open_time_unix <= previous
            {
                return Err(source("non-monotonic triangle aggregate rows"));
            }
            let converted = bar(&row)?;
            let open_at = row.open_time_unix;
            let close_at = row.end_time_unix;
            for at in [row.high_time_unix, row.low_time_unix]
                .into_iter()
                .flatten()
            {
                if !(open_at..close_at).contains(&at) || at % 60 != 0 {
                    return Err(source("invalid triangle aggregate extrema"));
                }
            }
            // A legacy accumulator can regain one extreme before the other.
            let extrema = row.high_time_unix.zip(row.low_time_unix);
            let event = TriangleFrameEvent {
                frame_index: usize::MAX,
                timeframe: timeframe.to_owned(),
                close_at,
                open_at,
                bar: converted,
                extrema,
            };
            if rows.insert(open_at, event).is_some() {
                return Err(source("duplicate triangle aggregate row"));
            }
        }
        snapshot = Some(page.snapshot);
        let Some(next) = page.next_cursor_unix else {
            break;
        };
        after = Some(next);
    }
    let snapshot = snapshot.ok_or_else(|| source("triangle aggregate snapshot missing"))?;
    let retained = rows.len() * size_of::<TriangleFrameEvent>();
    let events = rows.into_values().collect();
    Ok((events, snapshot, retained))
}

async fn read_complete_minute_frame(
    market: &MarketDataClient,
    instrument_id: i64,
    from_unix: i64,
    target_unix: i64,
    page_permit: &mut (dyn FnMut() -> Result<(), WorkerError> + Send),
) -> Result<(Vec<TriangleFrameEvent>, TailReadToken, usize), WorkerError> {
    let guard_query = TailBatchQuery {
        instrument_ids: vec![instrument_id],
        from_unix,
        to_unix: from_unix + 60,
    };
    let guard = market
        .tail_batch_guarded(
            &guard_query,
            &[TailReadGuardQuery {
                instrument_id,
                from_unix,
                to_unix: target_unix,
                previous: None,
            }],
        )
        .await
        .map_err(|error| source(error.to_string()))?;
    let item = guard
        .instruments
        .iter()
        .find(|item| item.instrument_id == instrument_id)
        .ok_or_else(|| source("triangle minute instrument missing"))?;
    let token = item
        .read_guard
        .as_ref()
        .and_then(|guard| guard.token.clone())
        .ok_or_else(|| source("triangle minute guard missing"))?;
    token
        .validate()
        .map_err(|error| source(error.to_string()))?;
    let mut rows = BTreeMap::new();
    let mut after = None;
    loop {
        page_permit()?;
        let page = market
            .candles(
                &CandlesQuery {
                    instrument_id,
                    from_unix,
                    to_unix: target_unix,
                    after_unix: after,
                    limit: Some(PAGE_BARS),
                },
                std::time::Duration::from_secs(15),
            )
            .await
            .map_err(|error| source(error.to_string()))?;
        if page.candles.len() > PAGE_BARS as usize
            || (page.next_cursor_unix.is_some()
                && page.next_cursor_unix != page.candles.last().map(|row| row.open_time_unix))
        {
            return Err(source("invalid triangle minute page"));
        }
        for row in page.candles {
            if row.open_time_unix < from_unix
                || row.open_time_unix >= target_unix
                || row.open_time_unix % 60 != 0
            {
                return Err(source("invalid triangle minute row"));
            }
            if let Some(previous) = after
                && row.open_time_unix <= previous
            {
                return Err(source("non-monotonic triangle minute rows"));
            }
            let bar = TriangleBar {
                open_at: row.open_time_unix,
                open: fixed(&row.open)?,
                high: fixed(&row.high)?,
                low: fixed(&row.low)?,
                close: fixed(&row.close)?,
                volume: fixed(&row.volume)?,
            };
            let event = TriangleFrameEvent {
                frame_index: usize::MAX,
                timeframe: "1m".to_owned(),
                close_at: row.open_time_unix + 60,
                open_at: row.open_time_unix,
                bar: Some(bar),
                extrema: Some((row.open_time_unix, row.open_time_unix)),
            };
            if rows.insert(row.open_time_unix, event).is_some() {
                return Err(source("duplicate triangle minute row"));
            }
        }
        let Some(next) = page.next_cursor_unix else {
            break;
        };
        after = Some(next);
    }
    let events: Vec<_> = rows.into_values().collect();
    let retained = events.len().saturating_mul(size_of::<TriangleFrameEvent>());
    Ok((events, token, retained))
}

pub async fn load_versioned_frames<const B: bool>(
    market: &MarketDataClient,
    instrument_id: i64,
    params: &VersionedTrianglesParams<B>,
    warmup_target_unix: i64,
    target_unix: i64,
    include_warmup: bool,
) -> Result<TriangleFrameSnapshot, WorkerError> {
    load_indicator_frames(
        market,
        instrument_id,
        params.indicator_params(),
        matches!(params, VersionedTrianglesParams::V2(_)),
        warmup_target_unix,
        target_unix,
        include_warmup,
        &mut || Ok(()),
    )
    .await
}

/// Chart and strategy share the same closed-bar input without requiring signal settings.
pub async fn load_indicator_frames(
    market: &MarketDataClient,
    instrument_id: i64,
    params: &TriangleParams,
    require_extrema: bool,
    warmup_target_unix: i64,
    target_unix: i64,
    include_warmup: bool,
    page_permit: &mut (dyn FnMut() -> Result<(), WorkerError> + Send),
) -> Result<TriangleFrameSnapshot, WorkerError> {
    if instrument_id <= 0
        || warmup_target_unix < 0
        || warmup_target_unix % 60 != 0
        || target_unix <= 0
        || target_unix % 60 != 0
        || warmup_target_unix > target_unix
    {
        return Err(source("invalid triangle frame request"));
    }
    let mut warmup = params
        .warmup_frames(warmup_target_unix)
        .map_err(|error| source(error.to_string()))?;
    let mut events = Vec::new();
    let mut snapshot_tokens = Vec::with_capacity(warmup.len());
    let mut ranges = Vec::new();
    for (frame_index, frame) in warmup.iter_mut().enumerate() {
        if !include_warmup {
            if let Some(last) = frame
                .boundaries_until(warmup_target_unix)
                .map_err(|e| source(e.to_string()))?
                .last()
            {
                frame.start_unix = *last;
            }
        }
        let expected = frame
            .boundaries_until(target_unix)
            .map_err(|error| source(error.to_string()))?;
        let mut by_close = BTreeMap::new();
        let mut start = frame.start_unix;
        while start < target_unix {
            let limit = start.saturating_add(1830 * 86400).min(target_unix);
            let end = if limit == target_unix {
                limit
            } else {
                let i = expected.partition_point(|t| *t <= limit);
                *expected
                    .get(i.wrapping_sub(1))
                    .filter(|&&t| t > start)
                    .ok_or_else(|| source("unbounded frame interval"))?
            };
            let (page, token, _) = read_complete_frame(
                market,
                instrument_id,
                &frame.timeframe,
                start,
                end,
                page_permit,
            )
            .await?;
            for event in page {
                if by_close.insert(event.close_at, event).is_some() {
                    return Err(source("duplicate triangle aggregate boundary"));
                }
            }
            ranges.push((frame_index, start, end));
            snapshot_tokens.push(token);
            start = end;
        }
        let mut expected_open = frame.start_unix;
        let mut ordered = Vec::with_capacity(expected.len());
        for close_at in expected {
            let open_at = expected_open;
            expected_open = close_at;
            let event = by_close.remove(&close_at);
            if event.as_ref().is_some_and(|e| e.open_at != open_at) {
                return Err(source("invalid triangle bucket open"));
            }
            let extrema = event.as_ref().and_then(|e| e.extrema);
            let bar = event
                .and_then(|e| e.bar)
                .filter(|_| extrema.is_some() || !require_extrema);
            ordered.push(TriangleFrameEvent {
                frame_index,
                timeframe: frame.timeframe.clone(),
                close_at,
                open_at,
                bar,
                extrema,
            });
        }
        if !by_close.is_empty() {
            return Err(source("unmapped triangle aggregate boundary"));
        }
        events.extend(ordered);
    }
    events.sort_by(|left, right| {
        (left.close_at, left.frame_index).cmp(&(right.close_at, right.frame_index))
    });
    let mut input = TriangleFrameSnapshot {
        instrument_id,
        target_unix,
        warmup_target_unix,
        warmup,
        events,
        snapshot_tokens,
        ranges,
        readiness: Vec::new(),
        retained_bytes: 0,
    };
    input.finish_metadata()?;
    Ok(input)
}

impl TriangleFrameSnapshot {
    fn finish_metadata(&mut self) -> Result<(), WorkerError> {
        let Self {
            events,
            warmup,
            readiness,
            ranges,
            snapshot_tokens,
            ..
        } = self;
        *readiness = warmup
            .iter()
            .map(|frame| TriangleFrameReadiness {
                timeframe: frame.timeframe.clone(),
                required_bars: frame.bars,
                complete_bars: 0,
                available_bars: 0,
                latest_complete: false,
            })
            .collect();
        for event in events.iter() {
            let state = readiness
                .get_mut(event.frame_index)
                .filter(|s| s.timeframe == event.timeframe)
                .ok_or_else(|| source("invalid triangle event frame"))?;
            if event.close_at > self.warmup_target_unix {
                continue;
            }
            state.latest_complete = event.bar.is_some();
            if event.bar.is_some() {
                state.available_bars = state.available_bars.saturating_add(1);
            }
            state.complete_bars = if state.latest_complete {
                state.complete_bars.saturating_add(1)
            } else {
                0
            };
        }
        self.retained_bytes = events.capacity() * size_of::<TriangleFrameEvent>()
            + events.iter().map(|e| e.timeframe.capacity()).sum::<usize>()
            + warmup.capacity() * size_of::<TriangleWarmupFrame>()
            + warmup.iter().map(|f| f.timeframe.capacity()).sum::<usize>()
            + readiness.capacity() * size_of::<TriangleFrameReadiness>()
            + readiness
                .iter()
                .map(|f| f.timeframe.capacity())
                .sum::<usize>()
            + ranges.capacity() * size_of::<(usize, i64, i64)>()
            + snapshot_tokens.capacity() * size_of::<TailReadToken>()
            + snapshot_tokens
                .iter()
                .map(|t| t.epoch.capacity() + t.revision.capacity())
                .sum::<usize>();
        Ok(())
    }
}

pub async fn validate_versioned_frames<const B: bool>(
    market: &MarketDataClient,
    instrument_id: i64,
    params: &VersionedTrianglesParams<B>,
    snapshot: &TriangleFrameSnapshot,
) -> Result<(), WorkerError> {
    validate_indicator_frames(market, instrument_id, params.indicator_params(), snapshot).await
}

pub async fn validate_indicator_frames(
    market: &MarketDataClient,
    instrument_id: i64,
    params: &TriangleParams,
    snapshot: &TriangleFrameSnapshot,
) -> Result<(), WorkerError> {
    if snapshot.instrument_id != instrument_id {
        return Err(source("triangle frame instrument mismatch"));
    }
    let expected = params
        .warmup_frames(snapshot.warmup_target_unix)
        .map_err(|error| source(error.to_string()))?;
    if expected.len() != snapshot.warmup.len()
        || expected.iter().zip(&snapshot.warmup).any(|(a, b)| {
            a.timeframe != b.timeframe || a.bars != b.bars || a.start_unix > b.start_unix
        })
        || snapshot.ranges.len() != snapshot.snapshot_tokens.len()
    {
        return Err(source("triangle frame warmup mismatch"));
    }
    for (&(idx, from_unix, to_unix), token) in snapshot.ranges.iter().zip(&snapshot.snapshot_tokens)
    {
        let frame = snapshot
            .warmup
            .get(idx)
            .ok_or_else(|| source("invalid triangle snapshot range"))?;
        if frame.timeframe == "1m" {
            let proof = market
                .tail_batch_guarded(
                    &TailBatchQuery {
                        instrument_ids: vec![instrument_id],
                        from_unix,
                        to_unix: from_unix + 60,
                    },
                    &[TailReadGuardQuery {
                        instrument_id,
                        from_unix,
                        to_unix,
                        previous: Some(token.clone()),
                    }],
                )
                .await
                .map_err(|e| source(e.to_string()))?;
            if !proof.instruments.iter().any(|i| {
                i.instrument_id == instrument_id
                    && i.read_guard.as_ref().is_some_and(|g| g.validates(token))
            }) {
                return Err(source("triangle minute source changed or unknown"));
            }
            continue;
        }
        let proof = market
            .chart_aggregate_page(&AggregateChartQuery {
                instrument_id,
                timeframe: &frame.timeframe,
                from_unix,
                to_unix,
                limit: 1,
                after_unix: None,
                snapshot: Some(token),
                cutoff_unix: Some(to_unix),
                include_partial: false,
            })
            .await
            .map_err(|error| source(error.to_string()))?;
        if &proof.snapshot != token {
            return Err(source("triangle aggregate snapshot changed"));
        }
    }
    Ok(())
}

pub fn replay_versioned_frames<const B: bool>(
    snapshot: &TriangleFrameSnapshot,
    params: &VersionedTrianglesParams<B>,
    from_unix: i64,
    to_unix: i64,
    max_setups: usize,
    cancelled: impl Fn() -> bool,
) -> Result<Vec<TriangleSetup>, WorkerError> {
    if from_unix < 0 || from_unix >= to_unix || from_unix % 60 != 0 || to_unix % 60 != 0 {
        return Err(source("invalid triangle frame replay range"));
    }
    let mut detector =
        TriangleFrameDetector::new_versioned(params).map_err(|error| source(error.to_string()))?;
    let mut setups = Vec::new();
    for group in snapshot.events.chunk_by(|a, b| a.close_at == b.close_at) {
        if cancelled() {
            return Err(source("triangle replay cancelled"));
        }
        let bars: Vec<_> = group
            .iter()
            .map(|e| (e.timeframe.as_str(), e.bar, e.extrema))
            .collect();
        let signals = detector
            .step_group(group[0].close_at, &bars)
            .map_err(|error| source(error.to_string()))?;
        for setup in signals {
            if setup.close_time_unix > from_unix && setup.close_time_unix <= to_unix {
                if setups.len() >= max_setups {
                    return Err(source("triangle replay setup limit exceeded"));
                }
                setups.push(setup);
            }
        }
    }
    Ok(setups)
}

pub fn bounded_required_minutes(snapshot: &TriangleFrameSnapshot) -> i64 {
    snapshot
        .warmup
        .iter()
        .map(|frame| snapshot.warmup_target_unix.saturating_sub(frame.start_unix) / 60)
        .max()
        .unwrap_or(0)
}

pub fn missing_signal_intervals(
    snapshot: &TriangleFrameSnapshot,
    from_unix: i64,
    to_unix: i64,
) -> Vec<(i64, i64)> {
    let mut intervals = Vec::new();
    for event in &snapshot.events {
        if event.bar.is_none() && event.close_at > from_unix && event.open_at < to_unix {
            intervals.push((event.open_at.max(from_unix), event.close_at.min(to_unix)));
        }
    }
    intervals.sort();
    let mut merged = Vec::<(i64, i64)>::new();
    for (from, to) in intervals {
        if to <= from {
            continue;
        }
        if let Some(last) = merged.last_mut()
            && from <= last.1
        {
            last.1 = last.1.max(to);
        } else {
            merged.push((from, to));
        }
    }
    merged
}

pub fn observe_frame_quality(
    tracker: &mut setups_detector::quality::ReplayQualityTracker,
    missing: &[(i64, i64)],
) {
    let start = tracker.quality().assessed_through_unix;
    let end = start + (tracker.quality().requested_minutes as i64) * 60;
    let mut cursor = start;
    for &(from, to) in missing {
        let from = from.max(cursor).max(start);
        let to = to.min(end);
        if from > cursor {
            tracker.observe_interval(cursor, from, QualityReason::Evaluated);
        }
        if to > from {
            tracker.observe_interval(from, to, QualityReason::MissingCandle);
            cursor = cursor.max(to);
        }
    }
    if cursor < end {
        tracker.observe_interval(cursor, end, QualityReason::Evaluated);
    }
    tracker.finish();
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router, extract::Query, http::StatusCode, response::IntoResponse, routing::get,
    };
    use serde_json::json;
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (url, server)
    }

    fn aggregate_page(revision: &str) -> serde_json::Value {
        json!({
            "candles": [{
                "instrumentId": 7, "timeframe": "2m", "openTimeUnix": 0, "endTimeUnix": 120,
                "candle": {"open": "2", "high": "3", "low": "1", "close": "2", "volume": "2",
                    "quoteTurnover": "4"},
                "highTimeUnix": 0, "lowTimeUnix": 60, "timeClosed": true,
                "realComplete": true, "current": false, "quality": {}
            }],
            "heads": [],
            "snapshot": {"epoch": "fixture", "revision": revision},
            "nextCursorUnix": null,
            "checkedAt": "2026-12-23T00:00:00Z"
        })
    }

    #[tokio::test]
    async fn aggregate_snapshot_conflict_restarts_pagination_from_the_first_page() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_route = calls.clone();
        let router = Router::new().route(
            "/v1/aggregates/candles",
            get(
                move |Query(query): Query<HashMap<String, String>>| async move {
                    let call = calls_for_route.fetch_add(1, Ordering::SeqCst);
                    if call == 0 {
                        return (
                            StatusCode::CONFLICT,
                            Json(json!({"error": "aggregate_snapshot_changed"})),
                        )
                            .into_response();
                    }
                    assert!(query.get("afterUnix").is_none());
                    Json(aggregate_page("42")).into_response()
                },
            ),
        );
        let (url, server) = serve(router).await;
        let client = MarketDataClient::new(url, "fixture");
        let mut permit = || Ok(());
        let (events, snapshot, retained) =
            read_complete_frame(&client, 7, "2m", 0, 120, &mut permit)
                .await
                .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].close_at, 120);
        assert_eq!(snapshot.epoch, "fixture");
        assert_eq!(snapshot.revision, "42");
        assert!(retained > 0);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn other_409_errors_are_not_retried_as_snapshot_changes() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_route = calls.clone();
        let router = Router::new().route(
            "/v1/aggregates/candles",
            get(move || async move {
                calls_for_route.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::CONFLICT,
                    Json(json!({"error": "cutoff_requires_raw_snapshot"})),
                )
                    .into_response()
            }),
        );
        let (url, server) = serve(router).await;
        let client = MarketDataClient::new(url, "fixture");
        let mut permit = || Ok(());
        let error = read_complete_frame(&client, 7, "2m", 0, 120, &mut permit)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("cutoff_requires_raw_snapshot"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn snapshot_conflict_restarts_are_bounded() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_route = calls.clone();
        let router = Router::new().route(
            "/v1/aggregates/candles",
            get(move || async move {
                calls_for_route.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::CONFLICT,
                    Json(json!({"error": "aggregate_snapshot_changed"})),
                )
                    .into_response()
            }),
        );
        let (url, server) = serve(router).await;
        let client = MarketDataClient::new(url, "fixture");
        let mut permit = || Ok(());
        let error = read_complete_frame(&client, 7, "2m", 0, 120, &mut permit)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("aggregate_snapshot_changed"));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            AGGREGATE_SNAPSHOT_RESTARTS + 1
        );
        server.abort();
    }
}
