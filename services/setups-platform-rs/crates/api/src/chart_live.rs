//! One SSE body owns one bounded display projection and its polling future.
//! No spawned producer, channel queue, shared heads or persistent writes.
use super::{ChartError, ChartState, MAX_UNIX, TIMEFRAMES, bounds, guard_auth, valid_decimal};
use axum::{
    extract::{Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
};
use futures::stream;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_mdclient::{
    AggregateChartCandle, CandlesQuery, ChartLiveMinute, ChartLiveSnapshot, ChartLiveStatus,
};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    sync::Arc,
    time::Duration,
};
use tokio::sync::OwnedSemaphorePermit;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct LiveQuery {
    instrument_id: i64,
    timeframe: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct LiveBar {
    open_at: i64,
    close_at: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    turnover: String,
    confirmed: bool,
    complete: bool,
}

fn compare(a: &str, b: &str) -> Ordering {
    let (a, af) = a.split_once('.').unwrap_or((a, ""));
    let (b, bf) = b.split_once('.').unwrap_or((b, ""));
    let a = a.trim_start_matches('0');
    let b = b.trim_start_matches('0');
    a.len().cmp(&b.len()).then_with(|| a.cmp(b)).then_with(|| {
        af.bytes()
            .chain(std::iter::repeat(b'0'))
            .take(af.len().max(bf.len()))
            .cmp(
                bf.bytes()
                    .chain(std::iter::repeat(b'0'))
                    .take(af.len().max(bf.len())),
            )
    })
}

/// Bounded digit-string addition supports the source's full 128-character
/// decimals without narrowing to i128/f64. At most ten terms, <=260 output.
fn add(a: &str, b: &str) -> Result<String, ChartError> {
    if !valid_decimal(a) || !valid_decimal(b) {
        return Err(ChartError::source());
    }
    let (ai, af) = a.split_once('.').unwrap_or((a, ""));
    let (bi, bf) = b.split_once('.').unwrap_or((b, ""));
    let scale = af.len().max(bf.len());
    let a = format!("{ai}{af}{}", "0".repeat(scale - af.len()));
    let b = format!("{bi}{bf}{}", "0".repeat(scale - bf.len()));
    let mut digits = Vec::with_capacity(a.len().max(b.len()) + 1);
    let mut a = a.bytes().rev();
    let mut b = b.bytes().rev();
    let mut carry = 0;
    loop {
        let (x, y) = (a.next(), b.next());
        if x.is_none() && y.is_none() && carry == 0 {
            break;
        }
        let sum = x.map_or(0, |v| v - b'0') + y.map_or(0, |v| v - b'0') + carry;
        digits.push(b'0' + sum % 10);
        carry = sum / 10;
    }
    while digits.len() <= scale {
        digits.push(b'0');
    }
    digits.reverse();
    let mut out = String::from_utf8(digits).map_err(|_| ChartError::source())?;
    if scale > 0 {
        out.insert(out.len() - scale, '.');
    }
    let trimmed = out.trim_start_matches('0');
    out = if trimmed.is_empty() {
        "0".into()
    } else if trimmed.starts_with('.') {
        format!("0{trimmed}")
    } else {
        trimmed.into()
    };
    if out.contains('.') {
        out = out.trim_end_matches('0').trim_end_matches('.').to_owned();
    }
    if out.len() > 260 {
        return Err(ChartError::source());
    }
    Ok(out)
}

fn validate_ohlcv(
    open: &str,
    high: &str,
    low: &str,
    close: &str,
    volume: &str,
    turnover: &str,
) -> Result<(), ChartError> {
    if [open, high, low, close, volume, turnover]
        .iter()
        .any(|value| value.len() > 260 || !valid_decimal(value))
        || compare(high, low) == Ordering::Less
        || compare(high, open) == Ordering::Less
        || compare(high, close) == Ordering::Less
        || compare(low, open) == Ordering::Greater
        || compare(low, close) == Ordering::Greater
    {
        return Err(ChartError::source());
    }
    Ok(())
}

#[derive(Clone)]
struct LiveSeed {
    bar: LiveBar,
    real_minutes: usize,
    max_minute_unix: Option<i64>,
}

fn seed(row: &AggregateChartCandle, now: i64) -> Result<Option<LiveSeed>, ChartError> {
    let current = bounds(&row.timeframe, now)?.0;
    if row.instrument_id <= 0
        || !(0..=MAX_UNIX).contains(&row.open_time_unix)
        || !(0..=MAX_UNIX).contains(&row.end_time_unix)
        || bounds(&row.timeframe, row.open_time_unix)? != (row.open_time_unix, row.end_time_unix)
        || !row.current
        || (row.max_minute_unix.is_some_and(|at| {
            at < row.open_time_unix || at % 60 != 0 || at > row.end_time_unix - 60
        }))
    {
        return Err(ChartError::source());
    }
    let real = row.real_minutes.ok_or_else(ChartError::source)?;
    let expected = row.expected_minutes.ok_or_else(ChartError::source)?;
    if real < 0
        || real > expected
        || expected != (row.end_time_unix - row.open_time_unix) / 60
        || row.real_complete != (real == expected)
        || (real > 0 && row.max_minute_unix.is_none())
        || (real == 0 && (row.max_minute_unix.is_some() || row.candle.is_some()))
        || row
            .max_minute_unix
            .is_some_and(|at| real > (at - row.open_time_unix) / 60 + 1)
    {
        return Err(ChartError::source());
    }
    if row.open_time_unix < current || real == 0 {
        return Ok(None);
    }
    if row.time_closed || row.open_time_unix != current {
        return Err(ChartError::source());
    }
    let candle = row.candle.as_ref().ok_or_else(ChartError::source)?;
    validate_ohlcv(
        &candle.open,
        &candle.high,
        &candle.low,
        &candle.close,
        &candle.volume,
        &candle.quote_turnover,
    )?;
    Ok(Some(LiveSeed {
        bar: LiveBar {
            open_at: row.open_time_unix,
            close_at: row.end_time_unix,
            open: candle.open.clone(),
            high: candle.high.clone(),
            low: candle.low.clone(),
            close: candle.close.clone(),
            volume: candle.volume.clone(),
            turnover: candle.quote_turnover.clone(),
            confirmed: false,
            complete: row.real_complete && real == expected,
        },
        real_minutes: real as usize,
        max_minute_unix: row.max_minute_unix,
    }))
}

fn project(
    rows: &BTreeMap<i64, ChartLiveMinute>,
    head: Option<&AggregateChartCandle>,
    previous_head: Option<&AggregateChartCandle>,
    timeframe: &str,
    now: i64,
) -> Result<Vec<LiveBar>, ChartError> {
    let current = bounds(timeframe, now)?.0;
    if head.is_some_and(|row| row.timeframe != timeframe) {
        return Err(ChartError::source());
    }
    let mut seeds = BTreeMap::new();
    if let Some(seed) = head.map(|row| seed(row, now)).transpose()?.flatten() {
        seeds.insert(seed.bar.open_at, seed);
    }
    if let Some(row) = previous_head.filter(|row| row.end_time_unix == current) {
        if row.timeframe != timeframe {
            return Err(ChartError::source());
        }
        if let Some(seed) = seed(row, current - 1)? {
            seeds.insert(seed.bar.open_at, seed);
        }
    }
    let mut groups = BTreeMap::<i64, Vec<&ChartLiveMinute>>::new();
    for row in rows.values() {
        let bucket = bounds(timeframe, row.open_at)?.0;
        if seeds
            .get(&bucket)
            .is_some_and(|seed| seed.max_minute_unix.is_some_and(|max| row.open_at <= max))
        {
            continue;
        }
        validate_ohlcv(
            &row.open,
            &row.high,
            &row.low,
            &row.close,
            &row.volume,
            &row.turnover,
        )?;
        groups.entry(bucket).or_default().push(row);
    }
    let mut bars = Vec::with_capacity(groups.len() + seeds.len());
    for (open_at, rows) in groups {
        let first = rows[0];
        let last = rows[rows.len() - 1];
        let existing = seeds.get(&open_at);
        let mut high = existing.map_or_else(|| first.high.clone(), |seed| seed.bar.high.clone());
        let mut low = existing.map_or_else(|| first.low.clone(), |seed| seed.bar.low.clone());
        let mut volume = existing.map_or_else(|| "0".to_owned(), |seed| seed.bar.volume.clone());
        let mut turnover =
            existing.map_or_else(|| "0".to_owned(), |seed| seed.bar.turnover.clone());
        for row in &rows {
            if compare(&row.high, &high) == Ordering::Greater {
                high = row.high.clone();
            }
            if compare(&row.low, &low) == Ordering::Less {
                low = row.low.clone();
            }
            volume = add(&volume, &row.volume)?;
            turnover = add(&turnover, &row.turnover)?;
        }
        let close_at = bounds(timeframe, open_at)?.1;
        let real_minutes = rows.len() + existing.map_or(0, |seed| seed.real_minutes);
        let complete = real_minutes as i64 == (close_at - open_at) / 60;
        bars.push(LiveBar {
            open_at,
            close_at,
            open: existing.map_or_else(|| first.open.clone(), |seed| seed.bar.open.clone()),
            high,
            low,
            close: last.close.clone(),
            volume: if timeframe == "1m" {
                first.volume.clone()
            } else {
                volume
            },
            turnover: if timeframe == "1m" {
                first.turnover.clone()
            } else {
                turnover
            },
            confirmed: close_at <= now && complete && rows.iter().all(|row| row.confirmed),
            complete,
        });
    }
    for (_, mut seed) in seeds {
        if !bars.iter().any(|bar| bar.open_at == seed.bar.open_at) {
            seed.bar.confirmed = seed.bar.complete && seed.bar.close_at <= now;
            bars.push(seed.bar);
        }
    }
    bars.sort_by_key(|bar| bar.open_at);
    Ok(bars)
}

struct Connection {
    state: Arc<ChartState>,
    query: LiveQuery,
    headers: HeaderMap,
    _permit: OwnedSemaphorePermit,
    pending: VecDeque<Event>,
    initial: bool,
    sequence: u64,
    source_epoch: Option<String>,
    last_source: Option<(String, String)>,
    status: String,
    reason: Option<String>,
    last_bars: Vec<LiveBar>,
    saved: BTreeMap<i64, ChartLiveMinute>,
    saved_minute: i64,
    observed: BTreeMap<i64, ChartLiveMinute>,
    head: Option<AggregateChartCandle>,
    previous_head: Option<AggregateChartCandle>,
    head_period: i64,
    next_head_retry_at: i64,
    closed_through: i64,
}

impl Connection {
    fn event(&mut self, kind: &str, payload: Value) -> Result<Event, ChartError> {
        self.sequence += 1;
        let mut envelope = json!({"version": 1, "type": kind, "instrumentId": self.query.instrument_id,
            "timeframe": self.query.timeframe, "sequence": self.sequence, "checkedAt": crate::now_ms() / 1000,
            "sourceEpoch": self.source_epoch});
        envelope
            .as_object_mut()
            .ok_or_else(ChartError::source)?
            .extend(payload.as_object().ok_or_else(ChartError::source)?.clone());
        Event::default()
            .event(kind)
            .json_data(envelope)
            .map_err(|_| ChartError::source())
    }

    async fn refresh_head(&mut self, now: i64) -> Result<(), ChartError> {
        let period = bounds(&self.query.timeframe, now)?.0;
        if self.head_period != period {
            self.previous_head = self.head.take().filter(|row| {
                row.open_time_unix == self.head_period && row.end_time_unix == period
            });
        }
        self.head_period = period;
        self.next_head_retry_at = now.saturating_add(5);
        if matches!(self.query.timeframe.as_str(), "1m" | "5m") {
            self.head = None;
            self.next_head_retry_at = i64::MAX;
            return Ok(());
        }
        let page = self
            .state
            .market
            .chart_aggregate_head(self.query.instrument_id, &self.query.timeframe)
            .await?;
        if page.candles.len() > 1 || page.heads.len() > 1 || page.next_cursor_unix.is_some() {
            return Err(ChartError::source());
        }
        page.snapshot.validate()?;
        let head = page.heads.into_iter().next();
        if let Some(head) = &head {
            if head.instrument_id != self.query.instrument_id
                || head.timeframe != self.query.timeframe
            {
                return Err(ChartError::source());
            }
            if seed(head, now)?.is_some() {
                self.next_head_retry_at = i64::MAX;
            }
        }
        self.head = head;
        Ok(())
    }

    async fn refresh_saved(&mut self, now: i64) -> Result<(), ChartError> {
        let from = (now.div_euclid(300) * 300 - 300).max(0);
        let to = now.div_euclid(60) * 60;
        self.saved.retain(|at, _| *at >= from && *at < to);
        if from == to {
            return Ok(());
        }
        let page = self
            .state
            .market
            .chart_canonical_page(&CandlesQuery {
                instrument_id: self.query.instrument_id,
                from_unix: from,
                to_unix: to,
                after_unix: None,
                limit: Some(10),
            })
            .await?;
        if page.candles.len() > 10 || page.next_cursor_unix.is_some() {
            return Err(ChartError::source());
        }
        let mut cursor = from;
        for row in page.candles {
            let candle = row.candle;
            let close = candle
                .open_time_unix
                .checked_add(60)
                .ok_or_else(ChartError::source)?;
            if row.instrument_id != self.query.instrument_id
                || candle.open_time_unix < cursor
                || close > to
                || candle.open_time_unix % 60 != 0
                || [
                    &candle.open,
                    &candle.high,
                    &candle.low,
                    &candle.close,
                    &candle.volume,
                    &candle.quote_turnover,
                ]
                .iter()
                .any(|value| value.len() > 128 || !valid_decimal(value))
            {
                return Err(ChartError::source());
            }
            cursor = close;
            self.saved.insert(
                candle.open_time_unix,
                ChartLiveMinute {
                    open_at: candle.open_time_unix,
                    close_at: close,
                    open: candle.open,
                    high: candle.high,
                    low: candle.low,
                    close: candle.close,
                    volume: candle.volume,
                    turnover: candle.quote_turnover,
                    confirmed: true,
                    source_at_ms: close * 1000,
                    received_at_ms: now * 1000,
                },
            );
        }
        self.saved_minute = now.div_euclid(60);
        Ok(())
    }

    async fn poll(&mut self) -> Result<(Vec<LiveBar>, String, Option<String>), ChartError> {
        let now_ms = crate::now_ms();
        let snapshot: ChartLiveSnapshot = self
            .state
            .market
            .chart_live(self.query.instrument_id, now_ms)
            .await?;
        let now = crate::now_ms() / 1000;
        let version = (snapshot.epoch.clone(), snapshot.revision.clone());
        if self.last_source.as_ref().is_some_and(|(epoch, revision)| {
            epoch == &snapshot.epoch
                && revision.parse::<u64>().ok() > snapshot.revision.parse::<u64>().ok()
        }) {
            return Err(ChartError::source());
        }
        let reconnect = self.source_epoch.as_deref() != Some(&snapshot.epoch)
            || (self.status != "live" && snapshot.status == ChartLiveStatus::Fresh);
        let minute_changed = self.saved_minute != now.div_euclid(60);
        if reconnect || minute_changed {
            self.refresh_saved(now).await?;
        }
        if ((reconnect || minute_changed) && self.next_head_retry_at == i64::MAX)
            || self.head_period != bounds(&self.query.timeframe, now)?.0
            || now >= self.next_head_retry_at
        {
            self.refresh_head(now).await?;
        }
        let floor = if self.query.timeframe == "1m" {
            (now.div_euclid(60) * 60 - 60).max(0)
        } else {
            bounds(
                &self.query.timeframe,
                bounds(&self.query.timeframe, now)?.0 - 1,
            )?
            .0
            .max(now.div_euclid(60) * 60 - 119 * 60)
            .max(0)
        };
        let mut observed = self.observed.clone();
        observed.retain(|at, _| *at >= floor);
        for row in snapshot.minutes {
            if row.open_at < floor {
                continue;
            }
            if let Some(previous) = observed.get(&row.open_at) {
                if previous.confirmed || row.source_at_ms < previous.source_at_ms {
                    continue;
                }
                if compare(&row.open, &previous.open) != Ordering::Equal
                    || compare(&row.volume, &previous.volume) == Ordering::Less
                    || compare(&row.turnover, &previous.turnover) == Ordering::Less
                    || compare(&row.high, &previous.high) == Ordering::Less
                    || compare(&row.low, &previous.low) == Ordering::Greater
                {
                    return Err(ChartError::source());
                }
            }
            observed.insert(row.open_at, row);
        }
        let mut rows = observed.clone();
        // Canonical closed minutes win over any preliminary or conflicting WS
        // observation. One map entry per minute prevents double-counting.
        for (&at, row) in &self.saved {
            rows.insert(at, row.clone());
        }
        let bars = project(
            &rows,
            self.head.as_ref(),
            self.previous_head.as_ref(),
            &self.query.timeframe,
            now,
        )?;
        self.observed = observed;
        self.source_epoch = Some(snapshot.epoch);
        self.last_source = Some(version);
        let status = match snapshot.status {
            ChartLiveStatus::Fresh => "live",
            ChartLiveStatus::Stale => "stale",
            ChartLiveStatus::Unavailable => "unavailable",
        };
        Ok((bars, status.into(), snapshot.reason))
    }

    async fn next(mut self) -> Option<(Result<Event, Infallible>, Self)> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Some((Ok(event), self));
            }
            if !self.initial {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            if guard_auth(&self.state.auth, &self.headers, false).is_err() {
                return None;
            }
            let old_epoch = self.source_epoch.clone();
            let (mut bars, status, reason) = match self.poll().await {
                Ok(result) => result,
                Err(error) => (
                    self.last_bars.clone(),
                    if self.last_bars.is_empty() {
                        "unavailable"
                    } else {
                        "stale"
                    }
                    .into(),
                    Some(error.1.into()),
                ),
            };
            self.closed_through = self
                .closed_through
                .max(
                    bounds(&self.query.timeframe, crate::now_ms() / 1000)
                        .ok()?
                        .0,
                )
                .max(0);
            // Never send an abandoned old preliminary bucket as either a
            // confirmed close or an unconfirmed candle behind the watermark.
            bars.retain(|bar| {
                if bar.confirmed {
                    bar.close_at <= self.closed_through
                } else {
                    bar.open_at >= self.closed_through
                }
            });
            let snapshot = self.initial
                || (status == "live" && self.status != "live")
                || (status == "live" && old_epoch != self.source_epoch)
                || (status == "live"
                    && self.last_bars.iter().any(|old| {
                        !old.confirmed
                            && old.open_at < self.closed_through
                            && !bars.iter().any(|bar| bar.open_at == old.open_at)
                    }));
            if snapshot {
                let event = self
                    .event(
                        "snapshot",
                        json!({"candles": bars, "closedThrough": self.closed_through}),
                    )
                    .ok()?;
                self.pending.push_back(event);
            } else if status == "live" {
                for bar in &bars {
                    if !self.last_bars.iter().any(|old| old == bar) {
                        let event = self.event("candle", json!({"candle": bar})).ok()?;
                        self.pending.push_back(event);
                    }
                }
            }
            if self.initial || status != self.status || reason != self.reason {
                let mut payload = json!({"status": status});
                if let Some(reason) = &reason {
                    payload["reason"] = json!(reason);
                }
                let event = self.event("status", payload).ok()?;
                self.pending.push_back(event);
            }
            self.initial = false;
            self.last_bars = bars;
            self.status = status;
            self.reason = reason;
        }
    }
}

pub(super) async fn stream(
    State(state): State<Arc<ChartState>>,
    headers: HeaderMap,
    query: Result<Query<LiveQuery>, QueryRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, false) {
        return response;
    }
    let Ok(Query(query)) = query else {
        return ChartError::invalid("invalid_chart_live_request").into_response();
    };
    if !(1..=i64::from(i32::MAX)).contains(&query.instrument_id)
        || !TIMEFRAMES.contains(&query.timeframe.as_str())
    {
        return ChartError::invalid("unsupported_chart_live_scope").into_response();
    }
    let Ok(permit) = state.live_requests.clone().try_acquire_owned() else {
        return ChartError(StatusCode::TOO_MANY_REQUESTS, "chart_live_busy").into_response();
    };
    let connection = Connection {
        state,
        query,
        headers,
        _permit: permit,
        pending: VecDeque::with_capacity(11),
        initial: true,
        sequence: 0,
        source_epoch: None,
        last_source: None,
        status: "unavailable".into(),
        reason: None,
        last_bars: Vec::new(),
        saved: BTreeMap::new(),
        saved_minute: -1,
        observed: BTreeMap::new(),
        head: None,
        previous_head: None,
        head_period: -1,
        next_head_retry_at: 0,
        closed_through: 0,
    };
    let mut response = Sse::new(stream::unfold(connection, Connection::next))
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("chart heartbeat"),
        )
        .into_response();
    response
        .headers_mut()
        .insert("cache-control", "no-store".parse().expect("static header"));
    response
        .headers_mut()
        .insert("x-accel-buffering", "no".parse().expect("static header"));
    response
}

#[cfg(test)]
#[path = "chart_live_tests.rs"]
mod tests;
