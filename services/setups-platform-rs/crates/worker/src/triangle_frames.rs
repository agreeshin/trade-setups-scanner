//! Saved-aggregate input for directional triangles. This module never reduces
//! higher timeframes from minute candles and never scans minute history.
use crate::WorkerError;
use setups_detector::quality::QualityReason;
use setups_detector::triangles::{TriangleFrameDetector, TriangleSetup};
use setups_domain::triangles::DirectionalTrianglesParams;
use setups_indicators::{Fixed, TriangleBar, TriangleWarmupFrame};
use setups_mdclient::{
    AggregateChartQuery, CandlesQuery, MarketDataClient, TailBatchQuery, TailReadGuardQuery,
    TailReadToken,
};
use std::collections::BTreeMap;
use std::mem::size_of;

const PAGE_BARS: u32 = 1000;

#[derive(Debug, Clone)]
pub struct TriangleFrameEvent {
    pub frame_index: usize,
    pub timeframe: String,
    pub close_at: i64,
    pub open_at: i64,
    pub bar: Option<TriangleBar>,
}

#[derive(Debug, Clone)]
pub struct TriangleFrameReadiness {
    pub timeframe: String,
    pub required_bars: u32,
    pub complete_bars: u32,
    pub latest_complete: bool,
}

#[derive(Debug, Clone)]
pub struct TriangleFrameSnapshot {
    pub instrument_id: i64,
    pub target_unix: i64,
    pub warmup_target_unix: i64,
    pub warmup: Vec<TriangleWarmupFrame>,
    pub readiness: Vec<TriangleFrameReadiness>,
    pub events: Vec<TriangleFrameEvent>,
    pub snapshot_tokens: Vec<TailReadToken>,
    pub retained_bytes: usize,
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
) -> Result<(Vec<TriangleFrameEvent>, TailReadToken, usize), WorkerError> {
    if timeframe == "1m" {
        return read_complete_minute_frame(market, instrument_id, from_unix, target_unix).await;
    }
    let mut rows = BTreeMap::new();
    let mut after = None;
    let mut snapshot = None;
    let mut requests = 0usize;
    loop {
        requests = requests.saturating_add(1);
        if requests > 16 {
            return Err(source("triangle aggregate frame pagination exceeds budget"));
        }
        let page = market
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
            .map_err(|error| source(error.to_string()))?;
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
            let event = TriangleFrameEvent {
                frame_index: usize::MAX,
                timeframe: timeframe.to_owned(),
                close_at,
                open_at,
                bar: converted,
            };
            if rows.insert(open_at, (event, row)).is_some() {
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
    let mut events = Vec::with_capacity(rows.len());
    let mut retained = 0usize;
    for (open_at, (mut event, row)) in rows {
        event.open_at = open_at;
        event.bar = bar(&row)?;
        retained = retained.saturating_add(size_of::<TriangleFrameEvent>());
        events.push(event);
    }
    Ok((events, snapshot, retained))
}

async fn read_complete_minute_frame(
    market: &MarketDataClient,
    instrument_id: i64,
    from_unix: i64,
    target_unix: i64,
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
    let mut requests = 0usize;
    loop {
        requests = requests.saturating_add(1);
        if requests > 16 {
            return Err(source("triangle minute frame pagination exceeds budget"));
        }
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

pub async fn load_directional_triangle_frames<const B: bool>(
    market: &MarketDataClient,
    instrument_id: i64,
    params: &DirectionalTrianglesParams<B>,
    warmup_target_unix: i64,
    target_unix: i64,
) -> Result<TriangleFrameSnapshot, WorkerError> {
    if instrument_id <= 0
        || warmup_target_unix <= 0
        || warmup_target_unix % 60 != 0
        || target_unix <= 0
        || target_unix % 60 != 0
        || warmup_target_unix > target_unix
    {
        return Err(source("invalid triangle frame request"));
    }
    let warmup = params
        .indicator
        .warmup_frames(warmup_target_unix)
        .map_err(|error| source(error.to_string()))?;
    let mut events = Vec::new();
    let mut readiness = Vec::with_capacity(warmup.len());
    let mut snapshot_tokens = Vec::with_capacity(warmup.len());
    let mut retained_bytes = 0usize;
    for (frame_index, frame) in warmup.iter().enumerate() {
        let (mut frame_events, token, retained) = read_complete_frame(
            market,
            instrument_id,
            &frame.timeframe,
            frame.start_unix,
            target_unix,
        )
        .await?;
        for event in &mut frame_events {
            event.frame_index = frame_index;
        }
        let expected = frame
            .boundaries_until(target_unix)
            .map_err(|error| source(error.to_string()))?;
        let mut by_close = BTreeMap::new();
        for event in frame_events {
            if !expected.contains(&event.close_at) {
                return Err(source("unexpected triangle aggregate boundary"));
            }
            if by_close.insert(event.close_at, event).is_some() {
                return Err(source("duplicate triangle aggregate boundary"));
            }
        }
        let mut complete = 0u32;
        let mut latest_complete = false;
        let mut expected_open = frame.start_unix;
        let mut ordered = Vec::with_capacity(expected.len());
        for close_at in expected {
            let open_at = expected_open;
            expected_open = close_at;
            let event = by_close.remove(&close_at);
            if let Some(event) = event.as_ref()
                && event.bar.is_some()
            {
                complete = complete.saturating_add(1);
                latest_complete = true;
            } else {
                latest_complete = false;
            }
            ordered.push(TriangleFrameEvent {
                frame_index,
                timeframe: frame.timeframe.clone(),
                close_at,
                open_at,
                bar: event.map(|event| event.bar).flatten(),
            });
        }
        if !by_close.is_empty() {
            return Err(source("unmapped triangle aggregate boundary"));
        }
        events.extend(ordered);
        readiness.push(TriangleFrameReadiness {
            timeframe: frame.timeframe.clone(),
            required_bars: frame.bars,
            complete_bars: complete,
            latest_complete,
        });
        snapshot_tokens.push(token);
        retained_bytes = retained_bytes.saturating_add(retained);
    }
    events.sort_by(|left, right| {
        (left.close_at, left.frame_index).cmp(&(right.close_at, right.frame_index))
    });
    Ok(TriangleFrameSnapshot {
        instrument_id,
        target_unix,
        warmup_target_unix,
        warmup,
        readiness,
        events,
        snapshot_tokens,
        retained_bytes,
    })
}

pub async fn validate_directional_triangle_frames<const B: bool>(
    market: &MarketDataClient,
    instrument_id: i64,
    params: &DirectionalTrianglesParams<B>,
    snapshot: &TriangleFrameSnapshot,
) -> Result<(), WorkerError> {
    if snapshot.instrument_id != instrument_id {
        return Err(source("triangle frame instrument mismatch"));
    }
    let expected = params
        .indicator
        .warmup_frames(snapshot.warmup_target_unix)
        .map_err(|error| source(error.to_string()))?;
    if expected != snapshot.warmup {
        return Err(source("triangle frame warmup mismatch"));
    }
    for (frame, token) in snapshot.warmup.iter().zip(&snapshot.snapshot_tokens) {
        market
            .chart_aggregate_page(&AggregateChartQuery {
                instrument_id,
                timeframe: &frame.timeframe,
                from_unix: frame.start_unix,
                to_unix: snapshot.target_unix,
                limit: 1,
                after_unix: None,
                snapshot: Some(token),
                cutoff_unix: Some(snapshot.target_unix),
                include_partial: false,
            })
            .await
            .map_err(|error| source(error.to_string()))?;
    }
    Ok(())
}

pub fn replay_directional_triangle_frames<const B: bool>(
    snapshot: &TriangleFrameSnapshot,
    params: &DirectionalTrianglesParams<B>,
    from_unix: i64,
    to_unix: i64,
) -> Result<Vec<TriangleSetup>, WorkerError> {
    if from_unix < 0 || from_unix >= to_unix || from_unix % 60 != 0 || to_unix % 60 != 0 {
        return Err(source("invalid triangle frame replay range"));
    }
    let mut detector = TriangleFrameDetector::new_directional(params.clone())
        .map_err(|error| source(error.to_string()))?;
    let mut setups = Vec::new();
    for event in &snapshot.events {
        let signals = detector
            .step(&event.timeframe, event.close_at, event.bar)
            .map_err(|error| source(error.to_string()))?;
        for setup in signals {
            if setup.close_time_unix > from_unix && setup.close_time_unix <= to_unix {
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
