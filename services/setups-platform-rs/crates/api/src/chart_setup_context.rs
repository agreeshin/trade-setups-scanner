//! Request-owned saved setup presentation. No candle, indicator, replay, settings
//! or exchange reader is reachable from this operation.
use super::*;
use axum::extract::{Path, rejection::PathRejection};
use chrono::DateTime;
use setups_mdclient::CatalogInstrument;
use sqlx::Row;
use std::collections::HashSet;

const MAX_JSON_BYTES: usize = 64 * 1024;
const MAX_CATALOG: usize = 10_000;

// One setup, one statement/snapshot. Match /v1/setups/{id}/details: the
// authenticated single platform owner can read WATCH/fixed/adaptive rows alike.
// This projection avoids the unbounded JSON read in get_live_setup_full;
// PostgreSQL measures canonical text before returning potentially large JSON.
const SAVED_SETUP: &str = "select close_time, case when \
    coalesce(octet_length(params::text),0)::bigint + coalesce(octet_length(details::text),0) \
    + coalesce(octet_length(recommendation::text),0) + coalesce(octet_length(trade_outcome::text),0) <= 65536 \
    and octet_length(exchange_code) <= 60 and octet_length(category) <= 60 and octet_length(symbol) <= 60 \
    and octet_length(algorithm_id) <= 128 and coalesce(octet_length(algorithm_version),0) <= 128 \
    then jsonb_build_object('exchange',exchange_code,'category',category,'symbol',symbol, \
    'algorithmId',algorithm_id,'algorithmVersion',algorithm_version,'params',params, \
    'details',details,'recommendation',recommendation,'outcome',trade_outcome)::text end as payload \
    from live_setups where id=$1";

fn invalid() -> ChartError {
    ChartError(
        StatusCode::INTERNAL_SERVER_ERROR,
        "invalid_saved_setup_context",
    )
}

fn read_failed() -> ChartError {
    ChartError(StatusCode::INTERNAL_SERVER_ERROR, "chart_setup_read_failed")
}

fn unavailable(reason: &str) -> Value {
    json!({"status":"unavailable","reason":reason})
}

fn available(value: Value) -> Value {
    json!({"status":"available","value":value})
}

fn text(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

fn identity(value: &str) -> bool {
    text(value, 60)
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

// Identity of an already-valid JSON numeric token: sign, nonzero significant
// digits and base-10 exponent. Never expand an exponent into zero padding. Zero
// ignores its sign/exponent, including exponents too large to fit an integer.
fn decimal_identity(raw: &str) -> Option<(bool, String, i32)> {
    if raw.len() > 128 {
        return None;
    }
    let negative = raw.starts_with('-');
    let unsigned = raw.strip_prefix('-').unwrap_or(raw);
    let (mantissa, exponent) = unsigned
        .split_once(['e', 'E'])
        .map_or((unsigned, None), |(m, e)| (m, Some(e)));
    let fractional = mantissa
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some((false, String::new(), 0));
    }
    let trimmed = significant.trim_end_matches('0');
    let exponent = exponent
        .map_or(Some(0), |e| e.parse::<i32>().ok())?
        .checked_sub(i32::try_from(fractional).ok()?)?
        .checked_add(i32::try_from(significant.len() - trimmed.len()).ok()?)?;
    Some((negative, trimmed.to_owned(), exponent))
}

fn browser_exact_number(number: &serde_json::Number) -> bool {
    let raw = number.to_string();
    let Some(original) = decimal_identity(&raw) else {
        return false;
    };
    let Some(binary) = number.as_f64().filter(|n| n.is_finite()) else {
        return false;
    };
    // Use serde_json's shortest round-tripping float formatter, including its
    // ties-to-even choice (std f64 Display can choose a different halfway digit).
    // ECMAScript's fixed/scientific layout differences do not change identity.
    let Some(round_trip) = serde_json::Number::from_f64(binary) else {
        return false;
    };
    Some(original) == decimal_identity(&round_trip.to_string())
}

// Applies to the response-bound saved payload, not a process-wide cache. Depth
// and node budgets are checked before recursive typed decoding/cloning.
fn validate_json(value: &Value, depth: usize, nodes: &mut usize) -> Result<(), ChartError> {
    if depth > 8 || *nodes >= 4096 {
        return Err(invalid());
    }
    *nodes += 1;
    match value {
        Value::String(s) if s.len() > 4096 || s.chars().any(char::is_control) => Err(invalid()),
        Value::Number(n) if !browser_exact_number(n) => Err(invalid()),
        Value::Array(values) => {
            if values.len() > 256 {
                return Err(invalid());
            }
            for value in values {
                validate_json(value, depth + 1, nodes)?;
            }
            Ok(())
        }
        Value::Object(values) => {
            if values.len() > 128 || values.keys().any(|key| !text(key, 128)) {
                return Err(invalid());
            }
            for value in values.values() {
                validate_json(value, depth + 1, nodes)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SavedSetup {
    exchange: String,
    category: String,
    symbol: String,
    algorithm_id: String,
    algorithm_version: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SavedContext {
    version: i32,
    view: Option<SavedView>,
    causes: Option<Vec<SavedCause>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SavedView {
    timeframe: String,
    from: i64,
    to: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SavedCause {
    id: String,
    label: String,
    anchor_at: i64,
    available_at: i64,
    price: String,
    indicator: SavedIndicator,
    end: Option<SavedEnd>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedIndicator {
    id: String,
    version: i32,
    #[serde(rename = "params")]
    _params: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedEnd {
    at: i64,
    price: String,
}

fn price(value: &str) -> bool {
    valid_decimal(value) && value.bytes().any(|b| matches!(b, b'1'..=b'9'))
}

fn context(details: Option<&Value>, signal_at: i64) -> Result<(Value, Value), ChartError> {
    let Some(details) = details.filter(|d| !d.is_null()) else {
        return Ok((unavailable("not_saved"), unavailable("not_saved")));
    };
    let details = details.as_object().ok_or_else(invalid)?;
    let Some(value) = details.get("chartContext").filter(|c| !c.is_null()) else {
        return Ok((unavailable("not_saved"), unavailable("not_saved")));
    };
    validate_json(value, 0, &mut 0)?;
    let causes = value.get("causes").filter(|c| !c.is_null());
    if causes.and_then(Value::as_array).is_some_and(|causes| {
        causes.iter().any(|cause| {
            cause.get("end").is_some_and(Value::is_null)
                || !cause
                    .pointer("/indicator/params")
                    .is_some_and(Value::is_object)
        })
    }) {
        return Err(invalid());
    }
    // Validate typed metadata while preserving opaque params in the original causes.
    let saved = SavedContext::deserialize(value).map_err(|_| invalid())?;
    if saved.version <= 0 {
        return Err(invalid());
    }
    if let Some(view) = &saved.view {
        let query = BarsQuery {
            instrument_id: 1,
            timeframe: view.timeframe.clone(),
            from: Some(view.from),
            to: Some(view.to),
            limit: None,
        };
        if !TIMEFRAMES.contains(&view.timeframe.as_str())
            || view.from > signal_at
            || signal_at >= view.to
            || normalized_range(&query, view.from, view.to).map_err(|_| invalid())?
                != (view.from, view.to)
        {
            return Err(invalid());
        }
    }
    if let Some(causes) = &saved.causes {
        if causes.len() > 64 {
            return Err(invalid());
        }
        let mut ids = HashSet::with_capacity(causes.len());
        for cause in causes {
            if !text(&cause.id, 128)
                || !ids.insert(&cause.id)
                || !text(&cause.label, 256)
                || cause.anchor_at < 0
                || cause.anchor_at > cause.available_at
                || cause.available_at > signal_at
                || !price(&cause.price)
                || !text(&cause.indicator.id, 128)
                || cause.indicator.version <= 0
                || cause.end.as_ref().is_some_and(|end| {
                    end.at < cause.anchor_at || end.at > cause.available_at || !price(&end.price)
                })
            {
                return Err(invalid());
            }
        }
    }
    // Unknown positive versions are unavailable, never interpreted as v1. The
    // enclosing shape and safety budgets must still pass before this soft exit.
    if saved.version != 1 {
        return Ok((
            unavailable("invalid_saved_context"),
            unavailable("invalid_saved_context"),
        ));
    }
    let view = saved
        .view
        .map(|v| available(json!(v)))
        .unwrap_or_else(|| unavailable("not_saved"));
    let causes = causes
        .cloned()
        .map(available)
        .unwrap_or_else(|| unavailable("not_saved"));
    Ok((view, causes))
}

fn saved_object(value: Option<Value>) -> Result<Value, ChartError> {
    match value {
        None | Some(Value::Null) => Ok(unavailable("not_saved")),
        Some(value) if value.is_object() => Ok(available(value)),
        _ => Err(invalid()),
    }
}

// Workspace serde_json enables arbitrary_precision: retain saved JSON numbers
// exactly, rather than routing them through an f64 adapter.
fn decode_payload(raw: &str) -> Result<Value, ChartError> {
    serde_json::from_str(raw).map_err(|_| invalid())
}

fn prepare(mut payload: Value, signal_at: DateTime<Utc>) -> Result<Value, ChartError> {
    let signal = signal_at.timestamp();
    if !(0..=MAX_UNIX).contains(&signal) || signal_at.timestamp_subsec_nanos() != 0 {
        return Err(invalid());
    }
    // A Value -> typed -> Value round trip can normalize or round a Number.
    // Keep saved JSON on the original Value path, and decode only metadata.
    let fields = payload.as_object_mut().ok_or_else(invalid)?;
    let params = fields
        .remove("params")
        .filter(Value::is_object)
        .ok_or_else(invalid)?;
    let details = fields.remove("details");
    let recommendation = fields.remove("recommendation");
    let outcome = fields.remove("outcome");
    let saved: SavedSetup = serde_json::from_value(payload).map_err(|_| invalid())?;
    if [&saved.exchange, &saved.category, &saved.symbol]
        .iter()
        .any(|s| !identity(s))
        || !text(&saved.algorithm_id, 128)
        || saved
            .algorithm_version
            .as_ref()
            .is_some_and(|v| !text(v, 128))
    {
        return Err(invalid());
    }
    let (view, causes) = context(details.as_ref(), signal)?;
    let value = json!({
        "version":1,"instrument":{"exchange":saved.exchange,"category":saved.category,"symbol":saved.symbol},
        "signalAt":signal,"algorithm":{"id":saved.algorithm_id,"version":saved.algorithm_version,"params":params},
        "view":view,"causes":causes,"recommendation":saved_object(recommendation)?,"outcome":saved_object(outcome)?
    });
    // Unrelated details are not part of the public contract and are not decoded
    // as chart causes. Their entire storage size is still bounded by the query.
    validate_json(&value, 0, &mut 0)?;
    Ok(value)
}

fn resolve(catalog: Vec<CatalogInstrument>, instrument: &Value) -> Result<i64, ChartError> {
    if catalog.len() > MAX_CATALOG {
        return Err(ChartError::source());
    }
    let unresolved = || ChartError(StatusCode::BAD_GATEWAY, "chart_setup_instrument_unresolved");
    let mut ids = HashSet::with_capacity(catalog.len());
    let mut found = None;
    for item in catalog {
        if !(1..=i64::from(i32::MAX)).contains(&item.id)
            || [&item.exchange, &item.category, &item.symbol]
                .iter()
                .any(|s| !identity(s))
            || !text(&item.status, 60)
        {
            return Err(ChartError::source());
        }
        if !ids.insert(item.id) {
            return Err(unresolved());
        }
        if item.exchange == instrument["exchange"]
            && item.category == instrument["category"]
            && item.symbol == instrument["symbol"]
            && found.replace(item.id).is_some()
        {
            return Err(unresolved());
        }
    }
    found.ok_or_else(unresolved)
}

async fn read(state: &ChartState, setup_id: i32) -> Result<Value, ChartError> {
    let row = tokio::time::timeout(
        Duration::from_secs(10),
        sqlx::query(SAVED_SETUP)
            .bind(setup_id)
            .fetch_optional(&state.pool),
    )
    .await
    .map_err(|_| read_failed())?
    .map_err(|_| read_failed())?
    .ok_or(ChartError(StatusCode::NOT_FOUND, "setup_not_found"))?;
    let payload: Option<String> = row.try_get("payload").map_err(|_| invalid())?;
    let signal_at: DateTime<Utc> = row.try_get("close_time").map_err(|_| invalid())?;
    let mut response = prepare(decode_payload(&payload.ok_or_else(invalid)?)?, signal_at)?;
    let catalog = state
        .market
        .chart_instruments()
        .await
        .map_err(|error| match error {
            MdClientError::Decode(_) => ChartError::source(),
            _ => ChartError(StatusCode::BAD_GATEWAY, "market_data_unavailable"),
        })?;
    let instrument_id = resolve(catalog, &response["instrument"])?;
    response["setupId"] = json!(setup_id);
    response["instrument"]["instrumentId"] = json!(instrument_id);
    if serde_json::to_vec(&response).map_err(|_| invalid())?.len() > MAX_JSON_BYTES {
        return Err(invalid());
    }
    Ok(response)
}

pub(super) async fn get(
    State(state): State<Arc<ChartState>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    if let Err(mut response) = guard_auth(&state.auth, &headers, false) {
        response
            .headers_mut()
            .insert("cache-control", "no-store".parse().unwrap());
        return response;
    }
    let id = path.ok().and_then(|Path(id)| {
        (!id.starts_with('0') && id.len() <= 10 && id.bytes().all(|b| b.is_ascii_digit()))
            .then(|| id.parse::<i32>().ok())
            .flatten()
            .filter(|id| *id > 0)
    });
    let Some(id) = id else {
        return ChartError::invalid("invalid_setup_id").into_response();
    };
    let Ok(_permit) = state.requests.try_acquire() else {
        return ChartError(StatusCode::TOO_MANY_REQUESTS, "chart_busy").into_response();
    };
    match read(&state, id).await {
        Ok(value) => ([("cache-control", "no-store")], Json(value)).into_response(),
        Err(error) => {
            if error.0.is_server_error() {
                eprintln!("chart setup-context failed code={} setup_id={id}", error.1);
            }
            error.into_response()
        }
    }
}

#[cfg(test)]
#[path = "chart_setup_context_tests.rs"]
mod tests;
