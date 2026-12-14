//! Bounded saved-only chart reads and personal workspace presentation. Neither
//! path controls collection, trading, reconstruction or live heads.
#[path = "chart_indicators.rs"]
mod indicators;
#[path = "chart_live.rs"]
mod live;
#[path = "chart_setup_context.rs"]
mod setup_context;
#[path = "chart_workspace.rs"]
mod workspace;
use crate::{SessionAuth, replay::guard_auth};
use axum::extract::{Query, State, rejection::QueryRejection};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing::get};
use chrono::{Datelike, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_mdclient::{
    CandlesQuery, MarketDataClient, MdClientError, TailBatchQuery, TailReadGuardQuery,
    TailReadToken,
};
use sqlx::PgPool;
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;

const MAX_UNIX: i64 = 4_102_444_800;
const MAX_BARS: usize = 1000;
const MAX_RANGE: i64 = 5 * 366 * 86_400;
const TIMEFRAMES: &[&str] = &[
    "1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
];

pub struct ChartState {
    pub auth: Arc<SessionAuth>,
    pub market: MarketDataClient,
    pub pool: PgPool,
    requests: Semaphore,
    live_requests: Arc<Semaphore>,
    indicator_raw_prefix: tokio::sync::Mutex<indicators::source::RawPrefix>,
    indicator_triangles: tokio::sync::Mutex<Option<Arc<indicators::triangles::History>>>,
    indicator_pivot_history: tokio::sync::Mutex<Option<Arc<indicators::compute::PivotHistory>>>,
    indicator_divergence_history: tokio::sync::Mutex<Option<Arc<indicators::compute::DivergenceHistory>>>,
}

impl ChartState {
    pub fn new(auth: Arc<SessionAuth>, market: MarketDataClient, pool: PgPool) -> Self {
        Self {
            auth,
            market,
            pool,
            requests: Semaphore::new(4),
            live_requests: Arc::new(Semaphore::new(32)),
            indicator_raw_prefix: Default::default(),
            indicator_triangles: Default::default(),
            indicator_pivot_history: Default::default(),
            indicator_divergence_history: Default::default(),
        }
    }
}

pub fn chart_router(state: Arc<ChartState>) -> Router {
    Router::new()
        .route("/v1/chart/bars", get(bars))
        .route("/v1/chart/live", get(live::stream))
        .route("/v1/chart/setup-context/{setupId}", get(setup_context::get))
        .route("/v1/chart/indicators", get(indicators::catalog))
        .route(
            "/v1/chart/indicator-requests",
            axum::routing::post(indicators::request)
                .layer(axum::extract::DefaultBodyLimit::max(16 * 1024)),
        )
        .route(
            "/v1/chart/workspace",
            get(workspace::get)
                .patch(workspace::patch)
                .layer(axum::extract::DefaultBodyLimit::max(64 * 1024)),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BarsQuery {
    instrument_id: i64,
    timeframe: String,
    from: Option<i64>,
    to: Option<i64>,
    limit: Option<usize>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChartBar {
    open_at: i64,
    close_at: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    turnover: String,
    complete: bool,
    quality: Value,
}

#[derive(Debug)]
struct ChartError(StatusCode, &'static str);

impl ChartError {
    fn invalid(code: &'static str) -> Self {
        Self(StatusCode::BAD_REQUEST, code)
    }
    fn source() -> Self {
        Self(StatusCode::BAD_GATEWAY, "invalid_market_data")
    }
    fn changed() -> Self {
        Self(StatusCode::CONFLICT, "chart_source_changed")
    }
}

impl IntoResponse for ChartError {
    fn into_response(self) -> Response {
        (
            self.0,
            [("cache-control", "no-store")],
            Json(json!({"error": self.1})),
        )
            .into_response()
    }
}

impl From<MdClientError> for ChartError {
    fn from(error: MdClientError) -> Self {
        // Do not expose upstream bodies, service keys or request URLs.
        match error {
            MdClientError::Http { status: 409, .. } => Self::changed(),
            MdClientError::Http { status: 404, body } if body.contains("instrument_not_found") => {
                Self(StatusCode::NOT_FOUND, "instrument_not_found")
            }
            MdClientError::Decode(_) => Self::source(),
            _ => Self(StatusCode::BAD_GATEWAY, "market_data_unavailable"),
        }
    }
}

/// Containing UTC bucket, including calendar months and Monday-start weeks.
fn bounds(timeframe: &str, at: i64) -> Result<(i64, i64), ChartError> {
    if timeframe == "1M" {
        let date = Utc
            .timestamp_opt(at, 0)
            .single()
            .ok_or_else(ChartError::source)?;
        let open = Utc
            .with_ymd_and_hms(date.year(), date.month(), 1, 0, 0, 0)
            .single()
            .ok_or_else(ChartError::source)?
            .timestamp();
        let (year, month) = if date.month() == 12 {
            (date.year() + 1, 1)
        } else {
            (date.year(), date.month() + 1)
        };
        let end = Utc
            .with_ymd_and_hms(year, month, 1, 0, 0, 0)
            .single()
            .ok_or_else(ChartError::source)?
            .timestamp();
        return Ok((open, end));
    }
    let seconds = match timeframe {
        "1m" => 60,
        "2m" => 120,
        "5m" => 300,
        "10m" => 600,
        "15m" => 900,
        "30m" => 1800,
        "1h" => 3600,
        "2h" => 7200,
        "4h" => 14400,
        "1d" => 86400,
        "1w" => 604800,
        _ => return Err(ChartError::invalid("unsupported_timeframe")),
    };
    let anchor = if timeframe == "1w" { 4 * 86400 } else { 0 };
    let open = (at - anchor).div_euclid(seconds) * seconds + anchor;
    Ok((open, open + seconds))
}

fn normalized_range(query: &BarsQuery, from: i64, to: i64) -> Result<(i64, i64), ChartError> {
    if from < 0 || from >= to || to > MAX_UNIX {
        return Err(ChartError::invalid("invalid_chart_range"));
    }
    let from = bounds(&query.timeframe, from)?.0;
    let to = bounds(&query.timeframe, to - 1)?.1;
    if from < 0 || to > MAX_UNIX || to - from > MAX_RANGE {
        return Err(ChartError::invalid("chart_range_too_large"));
    }
    let limit = query.limit.unwrap_or(MAX_BARS);
    let mut cursor = from;
    for _ in 0..limit {
        cursor = bounds(&query.timeframe, cursor)?.1;
        if cursor == to {
            return Ok((from, to));
        }
    }
    Err(ChartError::invalid("chart_range_too_large"))
}

fn latest_range(
    timeframe: &str,
    raw_close: i64,
    count: usize,
) -> Result<(i64, i64, bool), ChartError> {
    // A raw watermark is not an aggregate watermark. End at the previous fully
    // closed bucket; a lagging materializer can legitimately return no rows.
    let to = bounds(timeframe, raw_close)?.0;
    let mut from = to;
    let mut retained = 0;
    for _ in 0..count {
        if from <= 0 {
            break;
        }
        let previous = bounds(timeframe, from - 1)?.0;
        if previous < 0 || to - previous > MAX_RANGE {
            break;
        }
        from = previous;
        retained += 1;
    }
    Ok((from, to, retained < count && from > 0))
}

fn empty_latest(query: &BarsQuery, checked_at: String, status: &str, anchor: Value) -> Value {
    json!({"instrumentId": query.instrument_id, "timeframe": query.timeframe,
        "mode": "latest", "from": null, "to": null, "bars": [], "readVersion": null,
        "latestAnchor": anchor, "windowLimitReason": null,
        "checkedAt": checked_at, "nextCursor": null,
        "coverage": {"status": status, "missingRanges": []},
        "units": {"price": "quote", "volume": "base", "turnover": "quote", "priceStep": null}})
}

fn subtract_ranges(ranges: &[(i64, i64)], evaluated: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let mut remaining = ranges.to_vec();
    for &(used_from, used_to) in evaluated {
        let mut next = Vec::new();
        for (from, to) in remaining {
            if used_to <= from || used_from >= to {
                next.push((from, to));
                continue;
            }
            if from < used_from {
                next.push((from, used_from));
            }
            if used_to < to {
                next.push((used_to, to));
            }
        }
        remaining = next;
    }
    remaining
}

fn saved_minutes(quality: &Value, field: &str) -> Result<i64, ChartError> {
    quality
        .get(field)
        .and_then(Value::as_i64)
        .filter(|value| *value >= 0)
        .ok_or_else(ChartError::source)
}

fn valid_decimal(value: &str) -> bool {
    if value.is_empty() || value.len() > 260 {
        return false;
    }
    let mut parts = value.split('.');
    let whole = parts.next().unwrap_or_default();
    !whole.is_empty()
        && whole.bytes().all(|b| b.is_ascii_digit())
        && parts.next().is_none_or(|fraction| {
            !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit())
        })
        && parts.next().is_none()
}

fn validate_bar(bar: &ChartBar, timeframe: &str, cursor: i64, to: i64) -> Result<(), ChartError> {
    if bar.open_at < cursor
        || bar.open_at >= to
        || bar.close_at > to
        || bar.close_at > crate::now_ms() / 1000
        || bounds(timeframe, bar.open_at)? != (bar.open_at, bar.close_at)
        || [
            &bar.open,
            &bar.high,
            &bar.low,
            &bar.close,
            &bar.volume,
            &bar.turnover,
        ]
        .iter()
        .any(|value| !valid_decimal(value))
    {
        return Err(ChartError::source());
    }
    Ok(())
}

async fn raw_guard(
    market: &MarketDataClient,
    instrument_id: i64,
    from: i64,
    to: i64,
    previous: Option<TailReadToken>,
) -> Result<(TailReadToken, String), ChartError> {
    let query = TailBatchQuery {
        instrument_ids: vec![instrument_id],
        from_unix: from,
        to_unix: from + 60,
    };
    let guard_query = TailReadGuardQuery {
        instrument_id,
        from_unix: from,
        to_unix: to,
        previous,
    };
    let response = market
        .tail_batch_guarded(&query, std::slice::from_ref(&guard_query))
        .await?;
    let instrument = &response.instruments[0];
    if instrument.status == "not_found" {
        return Err(ChartError(StatusCode::NOT_FOUND, "instrument_not_found"));
    }
    let guard = instrument
        .read_guard
        .as_ref()
        .ok_or_else(ChartError::source)?;
    if let Some(previous) = &guard_query.previous {
        if !guard.validates(previous) {
            return Err(ChartError::changed());
        }
    }
    let token = guard.token.clone().ok_or_else(ChartError::changed)?;
    token.validate()?;
    Ok((token, response.checked_at))
}

async fn read_window(state: &ChartState, query: BarsQuery) -> Result<Value, ChartError> {
    if !(1..=i64::from(i32::MAX)).contains(&query.instrument_id)
        || query
            .limit
            .is_some_and(|limit| !(1..=MAX_BARS).contains(&limit))
    {
        return Err(ChartError::invalid("invalid_chart_request"));
    }
    if !TIMEFRAMES.contains(&query.timeframe.as_str()) {
        return Err(ChartError::invalid("unsupported_timeframe"));
    }
    let latest = query.from.is_none() && query.to.is_none();
    let mut latest_anchor = Value::Null;
    let mut window_limit_reason: Option<&str> = None;
    let (from, to) = match (query.from, query.to) {
        (Some(from), Some(to)) => normalized_range(&query, from, to)?,
        (None, None) => {
            // The bounded tail endpoint uses saved instrument watermarks; the
            // legacy /coverage endpoint scans all raw history and is not used.
            let response = state
                .market
                .tail_batch(&TailBatchQuery {
                    instrument_ids: vec![query.instrument_id],
                    from_unix: 0,
                    to_unix: 60,
                })
                .await?;
            let instrument = &response.instruments[0];
            if instrument.status == "not_found" {
                return Err(ChartError(StatusCode::NOT_FOUND, "instrument_not_found"));
            }
            let Some(last) = instrument.latest_stored_open_time_unix else {
                return Ok(empty_latest(
                    &query,
                    response.checked_at,
                    "no_saved_history",
                    Value::Null,
                ));
            };
            if last < 0 || last % 60 != 0 || last >= MAX_UNIX {
                return Err(ChartError::source());
            }
            let raw_close = last.checked_add(60).ok_or_else(ChartError::source)?;
            if raw_close > crate::now_ms() / 1000 {
                return Err(ChartError::source());
            }
            latest_anchor = json!({"kind": "raw_watermark", "openAt": last, "closeAt": raw_close});
            let (from, to, limited) =
                latest_range(&query.timeframe, raw_close, query.limit.unwrap_or(200))?;
            if from == to {
                return Ok(empty_latest(
                    &query,
                    response.checked_at,
                    "no_closed_bucket",
                    latest_anchor,
                ));
            }
            if limited {
                window_limit_reason = Some("source_range_limit");
            }
            normalized_range(&query, from, to)?
        }
        _ => return Err(ChartError::invalid("from_and_to_required_together")),
    };

    let (bars, version, checked_at, quality) = if query.timeframe == "1m" {
        let (before, _) = raw_guard(&state.market, query.instrument_id, from, to, None).await?;
        let page = state
            .market
            .candles(
                &CandlesQuery {
                    instrument_id: query.instrument_id,
                    from_unix: from,
                    to_unix: to,
                    after_unix: None,
                    limit: Some(MAX_BARS as u32),
                },
                Duration::from_secs(15),
            )
            .await?;
        if page.candles.len() > MAX_BARS || page.next_cursor_unix.is_some() {
            return Err(ChartError::source());
        }
        let bars = page
            .candles
            .into_iter()
            .map(|row| {
                Ok(ChartBar {
                    open_at: row.open_time_unix,
                    close_at: row
                        .open_time_unix
                        .checked_add(60)
                        .ok_or_else(ChartError::source)?,
                    open: row.open,
                    high: row.high,
                    low: row.low,
                    close: row.close,
                    volume: row.volume,
                    turnover: row.quote_turnover,
                    complete: true,
                    quality: json!({"status": "saved"}),
                })
            })
            .collect::<Result<Vec<_>, ChartError>>()?;
        let coverage = state
            .market
            .coverage_range(query.instrument_id, from, to, from, 0, 1)
            .await?;
        if coverage.instrument_id != query.instrument_id
            || coverage.from_unix != from
            || coverage.to_unix != to
            || coverage.expected_minutes != (to - from) / 60
            || coverage.present_minutes != bars.len() as i64
            || coverage.missing_minutes < 0
            || coverage.verified_minutes < 0
            || coverage.present_minutes + coverage.missing_minutes + coverage.verified_minutes
                != coverage.expected_minutes
        {
            return Err(ChartError::source());
        }
        let quality = json!({"missingMinutes": coverage.missing_minutes,
            "noTradeMinutes": coverage.verified_minutes, "incompleteBars": 0,
            "unknownRanges": []});
        let (after, checked_at) =
            raw_guard(&state.market, query.instrument_id, from, to, Some(before)).await?;
        (
            bars,
            json!({"kind": "raw", "epoch": after.epoch, "revision": after.revision}),
            checked_at,
            quality,
        )
    } else {
        let page = state
            .market
            .chart_aggregate_coverage(
                query.instrument_id,
                &query.timeframe,
                from,
                to,
                MAX_BARS as u32,
            )
            .await?;
        if page.candles.len() > MAX_BARS
            || !page.heads.is_empty()
            || page.next_cursor_unix.is_some()
        {
            return Err(ChartError::source());
        }
        page.snapshot.validate()?;
        let mut bars = Vec::with_capacity(page.candles.len());
        let mut evaluated = Vec::with_capacity(page.candles.len());
        let mut missing_minutes = 0_i64;
        let mut no_trade_minutes = 0_i64;
        let mut incomplete_bars = 0_i64;
        let mut cursor = from;
        for row in page.candles {
            if row.instrument_id != query.instrument_id
                || row.timeframe != query.timeframe
                || !row.time_closed
                || row.current
                || bounds(&query.timeframe, row.open_time_unix)?
                    != (row.open_time_unix, row.end_time_unix)
                || row.open_time_unix < cursor
            {
                return Err(ChartError::source());
            }
            cursor = row.end_time_unix;
            let missing = saved_minutes(&row.quality, "missingMinutes")?;
            let no_trade = saved_minutes(&row.quality, "noTradeMinutes")?;
            missing_minutes = missing_minutes
                .checked_add(missing)
                .ok_or_else(ChartError::source)?;
            no_trade_minutes = no_trade_minutes
                .checked_add(no_trade)
                .ok_or_else(ChartError::source)?;
            if !row.real_complete {
                incomplete_bars = incomplete_bars
                    .checked_add(1)
                    .ok_or_else(ChartError::source)?;
            }
            evaluated.push((row.open_time_unix, row.end_time_unix));
            let Some(candle) = row.candle else { continue };
            bars.push(ChartBar {
                open_at: row.open_time_unix,
                close_at: row.end_time_unix,
                open: candle.open,
                high: candle.high,
                low: candle.low,
                close: candle.close,
                volume: candle.volume,
                turnover: candle.quote_turnover,
                complete: row.real_complete,
                quality: row.quality,
            });
        }
        let unknown = subtract_ranges(&[(from, to)], &evaluated)
            .into_iter()
            .map(|(from, to)| json!({"from": from, "to": to}))
            .collect::<Vec<_>>();
        (
            bars,
            json!({"kind": "aggregate", "epoch": page.snapshot.epoch, "revision": page.snapshot.revision}),
            page.checked_at,
            json!({"missingMinutes": missing_minutes, "noTradeMinutes": no_trade_minutes,
                "incompleteBars": incomplete_bars, "unknownRanges": unknown}),
        )
    };
    let mut cursor = from;
    let mut missing = Vec::new();
    for bar in &bars {
        validate_bar(bar, &query.timeframe, cursor, to)?;
        if cursor < bar.open_at {
            missing.push(json!({"from": cursor, "to": bar.open_at}));
        }
        cursor = bar.close_at;
    }
    if cursor < to {
        missing.push(json!({"from": cursor, "to": to}));
    }
    Ok(
        json!({"instrumentId": query.instrument_id, "timeframe": query.timeframe,
        "mode": if latest {"latest"} else {"range"}, "from": from, "to": to, "bars": bars,
        "latestAnchor": latest_anchor, "windowLimitReason": window_limit_reason,
        "readVersion": version, "checkedAt": checked_at, "nextCursor": null,
        "coverage": {"status": "observed_only", "missingRanges": missing,
            "missingMinutes": quality["missingMinutes"], "noTradeMinutes": quality["noTradeMinutes"],
            "incompleteBars": quality["incompleteBars"], "unknownRanges": quality["unknownRanges"]},
        "units": {"price": "quote", "volume": "base", "turnover": "quote", "priceStep": null}}),
    )
}

async fn bars(
    State(state): State<Arc<ChartState>>,
    headers: HeaderMap,
    query: Result<Query<BarsQuery>, QueryRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, false) {
        return response;
    }
    let Ok(Query(query)) = query else {
        return ChartError::invalid("invalid_chart_request").into_response();
    };
    let Ok(_permit) = state.requests.try_acquire() else {
        return ChartError(StatusCode::TOO_MANY_REQUESTS, "chart_busy").into_response();
    };
    match read_window(&state, query).await {
        Ok(value) => ([("cache-control", "no-store")], Json(value)).into_response(),
        Err(error) => {
            if error.0.is_server_error() {
                eprintln!("chart bars failed code={}", error.1);
            }
            error.into_response()
        }
    }
}

#[cfg(test)]
#[path = "chart_tests.rs"]
mod tests;
