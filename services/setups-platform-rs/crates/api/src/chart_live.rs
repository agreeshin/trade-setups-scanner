//! One SSE body owns one bounded display projection and its polling future.
//! No spawned producer, channel queue, shared heads or persistent writes.
use super::{ChartError, ChartState, guard_auth, valid_decimal};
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
use setups_mdclient::{CandlesQuery, ChartLiveMinute, ChartLiveSnapshot, ChartLiveStatus};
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

fn project(
    rows: &BTreeMap<i64, ChartLiveMinute>,
    timeframe: &str,
    now: i64,
) -> Result<Vec<LiveBar>, ChartError> {
    let width = if timeframe == "5m" { 300 } else { 60 };
    let mut groups = BTreeMap::<i64, Vec<&ChartLiveMinute>>::new();
    for row in rows.values() {
        if compare(&row.high, &row.low) == Ordering::Less
            || compare(&row.high, &row.open) == Ordering::Less
            || compare(&row.high, &row.close) == Ordering::Less
            || compare(&row.low, &row.open) == Ordering::Greater
            || compare(&row.low, &row.close) == Ordering::Greater
        {
            return Err(ChartError::source());
        }
        groups
            .entry(row.open_at.div_euclid(width) * width)
            .or_default()
            .push(row);
    }
    let mut bars = Vec::with_capacity(groups.len());
    for (open_at, rows) in groups {
        let first = rows[0];
        let last = rows[rows.len() - 1];
        let mut high = first.high.clone();
        let mut low = first.low.clone();
        let mut volume = "0".to_owned();
        let mut turnover = "0".to_owned();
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
        let complete = rows.len() == width as usize / 60;
        bars.push(LiveBar {
            open_at,
            close_at: open_at + width,
            open: first.open.clone(),
            high,
            low,
            close: last.close.clone(),
            volume: if width == 60 {
                first.volume.clone()
            } else {
                volume
            },
            turnover: if width == 60 {
                first.turnover.clone()
            } else {
                turnover
            },
            confirmed: open_at + width <= now && rows.iter().all(|row| row.confirmed),
            complete,
        });
    }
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
        if reconnect || self.saved_minute != now.div_euclid(60) {
            self.refresh_saved(now).await?;
        }
        let floor = (now.div_euclid(300) * 300 - 300).max(0);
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
        let bars = project(&rows, &self.query.timeframe, now)?;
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
            let width = if self.query.timeframe == "5m" {
                300
            } else {
                60
            };
            self.closed_through = self
                .closed_through
                .max((crate::now_ms() / 1000).div_euclid(width) * width)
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
                || (status == "live" && old_epoch != self.source_epoch);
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
        || !matches!(query.timeframe.as_str(), "1m" | "5m")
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
