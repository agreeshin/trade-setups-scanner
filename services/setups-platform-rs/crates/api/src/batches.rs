use crate::replay::{ReplayState, batch_dto, guard_auth, parse_id, parse_paging, parse_run_name};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use setups_db::runs::{
    BatchDeleteOutcome, BatchSetupRow, cancel_replay_batch, delete_replay_batch, get_replay_batch,
    get_run_page, get_live_setup_full, live_setups_page, live_setups_search_filtered, live_setups_snapshot, rename_replay_batch,
    replay_batch_result_page, LiveSetupFilter, LiveSetupFull,
};
use setups_db::{settings_get, settings_set};
use std::collections::HashMap;
use std::sync::Arc;

fn error_response(status: StatusCode, code: &str) -> Response {
    (
        status,
        [("cache-control", "no-store")],
        Json(json!({ "error": code })),
    )
        .into_response()
}

fn internal_error() -> Response {
    error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
}

#[allow(clippy::result_large_err)]
fn guard(state: &ReplayState, headers: &HeaderMap, mutation: bool) -> Result<(), Response> {
    guard_auth(&state.auth, headers, mutation)
}

fn csv_cell(value: &str) -> String {
    let mut rest = value.chars().peekable();
    while matches!(rest.peek(), Some(c) if c.is_whitespace() || c.is_control()) {
        rest.next();
    }
    let formula = matches!(rest.peek(), Some('=' | '+' | '@' | '-'));
    let text = if formula || value.starts_with(['\t', '\r', '\n']) {
        format!("'{value}")
    } else {
        value.to_string()
    };
    format!("\"{}\"", text.replace('"', "\"\""))
}

fn csv_value(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => csv_cell(""),
        Some(Value::String(text)) => csv_cell(text),
        Some(Value::Bool(flag)) => csv_cell(if *flag { "true" } else { "false" }),
        Some(Value::Number(number)) => csv_cell(&number.to_string()),
        Some(_) => csv_cell(""),
    }
}

const REPLAY_CSV_HEADER: &str = "signal,exchange,category,symbol,algorithmId,algorithmVersion,openTimeUnix,closeTimeUnix,closePrice,growthPct,volumeLongRatio,volumeShortRatio,overLong,overShort,missingMinutes,params\r\n";
const LIVE_CSV_HEADER: &str = "exchange,category,symbol,algorithmId,algorithmVersion,openTimeUnix,closeTimeUnix,closePrice\r\n";

fn replay_csv_row(
    exchange: &str,
    category: &str,
    symbol: &str,
    setup: &Value,
    fallback_algorithm_id: &str,
    fallback_algorithm_version: Option<&str>,
    fallback_params: &Value,
) -> String {
    let algorithm_id = setup
        .get("algorithmId")
        .and_then(Value::as_str)
        .unwrap_or(fallback_algorithm_id);
    let algorithm_version = setup
        .get("algorithmVersion")
        .and_then(Value::as_str)
        .or(fallback_algorithm_version);
    let params = setup.get("params").unwrap_or(fallback_params);
    let params_json = serde_json::to_string(params).unwrap_or_default();
    let details = setup.get("details");
    [
        csv_cell("WATCH"),
        csv_cell(exchange),
        csv_cell(category),
        csv_cell(symbol),
        csv_cell(algorithm_id),
        csv_value(
            algorithm_version
                .map(|version| Value::from(version.to_string()))
                .as_ref(),
        ),
        csv_value(setup.get("openTimeUnix")),
        csv_value(setup.get("closeTimeUnix")),
        csv_value(setup.get("closePrice")),
        csv_value(details.and_then(|value| value.get("growthPct"))),
        csv_value(details.and_then(|value| value.get("volumeLongRatio"))),
        csv_value(details.and_then(|value| value.get("volumeShortRatio"))),
        csv_value(details.and_then(|value| value.get("overLong"))),
        csv_value(details.and_then(|value| value.get("overShort"))),
        csv_value(details.and_then(|value| value.get("missingMinutes"))),
        csv_cell(&params_json),
    ]
    .join(",")
        + "\r\n"
}

fn batch_setup_dto(row: &BatchSetupRow) -> Value {
    json!({
        "exchange": row.exchange_code,
        "category": row.category,
        "symbol": row.symbol,
        "algorithmId": row.setup.get("algorithmId").cloned().unwrap_or(json!(row.algorithm_id)),
        "algorithmVersion": row
            .setup
            .get("algorithmVersion")
            .cloned()
            .or_else(|| row.algorithm_version.clone().map(Value::String))
            .unwrap_or(Value::Null),
        "params": row.setup.get("params").cloned().unwrap_or_else(|| row.params.clone()),
        "details": row.setup.get("details").cloned().unwrap_or(Value::Null),
        "openTimeUnix": row.setup.get("openTimeUnix").cloned().unwrap_or(Value::Null),
        "closeTimeUnix": row.setup.get("closeTimeUnix").cloned().unwrap_or(Value::Null),
        "closePrice": row.setup.get("closePrice").cloned().unwrap_or(Value::Null),
    })
}

async fn get_batch(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let Some(batch_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    let Some((offset, limit)) = parse_paging(&params, 500) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_query");
    };
    let batch = match get_replay_batch(&state.pool, batch_id).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let Some(batch) = batch else {
        return error_response(StatusCode::NOT_FOUND, "batch not found");
    };
    let (setups, total) = match replay_batch_result_page(&state.pool, batch_id, offset, limit).await
    {
        Ok(Some(page)) => page,
        Ok(None) => return error_response(StatusCode::NOT_FOUND, "batch not found"),
        Err(_) => return internal_error(),
    };
    let setups: Vec<Value> = setups.iter().map(batch_setup_dto).collect();
    let archive=match setups_db::runs::replay_batch_archive(&state.pool,batch_id).await {
        Ok(archive)=>archive,
        Err(_)=>return internal_error(),
    };
    let mut body=json!({
        "offset": offset,
        "limit": limit,
        "total": total,
        "run": batch_dto(&batch),
        "setups": setups,
    });
    if let Some(archive)=archive {body["continuousArchive"]=archive;}
    ([("cache-control","no-store")],Json(body)).into_response()
}

async fn cancel_batch(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Some(batch_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    match setups_db::continuous::is_service_batch(&state.pool,batch_id).await {Ok(true)=>return error_response(StatusCode::CONFLICT,"continuous_owner_stop_required"),Ok(false)=>{},Err(_)=>return internal_error()}
    match cancel_replay_batch(&state.pool, batch_id).await {
        Ok(None) => error_response(StatusCode::NOT_FOUND, "batch not found"),
        Ok(Some((cancelled, cancel_requested))) => {
            Json(json!({ "cancelled": cancelled, "cancelRequested": cancel_requested }))
                .into_response()
        }
        Err(_) => internal_error(),
    }
}

async fn rename_batch(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Some(batch_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    let name = match parse_run_name(&body) {
        Ok(name) => name,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    match rename_replay_batch(&state.pool, batch_id, &name).await {
        Ok(true) => Json(json!({ "ok": true, "name": name })).into_response(),
        Ok(false) => error_response(StatusCode::NOT_FOUND, "batch not found"),
        Err(_) => internal_error(),
    }
}

async fn delete_batch(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Some(batch_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    match delete_replay_batch(&state.pool, batch_id).await {
        Ok(None) => error_response(StatusCode::NOT_FOUND, "batch not found"),
        Ok(Some(BatchDeleteOutcome::Active)) => {
            error_response(StatusCode::CONFLICT, "batch active")
        }
        Ok(Some(BatchDeleteOutcome::Referenced))=>(StatusCode::CONFLICT,[("cache-control","no-store")],Json(json!({"error":"continuous_history_referenced","message":"Stop and drain continuous processes, then use confirmed continuous history cleanup before deleting linked history"}))).into_response(),
        Ok(Some(BatchDeleteOutcome::Deleted {
            runs_deleted,
            quality_intervals_deleted,
        })) => Json(json!({
            "deleted": true,
            "runsDeleted": runs_deleted,
            "qualityIntervalsDeleted": quality_intervals_deleted,
        }))
        .into_response(),
        Err(_) => internal_error(),
    }
}

fn csv_response(body: String, filename: &str, no_store: bool) -> Response {
    let disposition = format!("attachment; filename=\"{filename}\"");
    let mut builder = axum::http::Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/csv; charset=utf-8")
        .header(header::CONTENT_DISPOSITION, disposition);
    if no_store {
        builder = builder
            .header(header::CACHE_CONTROL, "no-store")
            .header("x-accel-buffering", "no");
    }
    builder
        .body(axum::body::Body::from(body))
        .unwrap_or_else(|error| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("{error}") })),
            )
                .into_response()
        })
}

async fn export_batch_csv(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let Some(batch_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    let first = match replay_batch_result_page(&state.pool, batch_id, 0, 500).await {
        Ok(Some(page)) => page,
        Ok(None) => return error_response(StatusCode::NOT_FOUND, "batch not found"),
        Err(_) => return internal_error(),
    };
    let (first_rows, total) = first;
    let mut body = String::from(REPLAY_CSV_HEADER);
    let mut rows = first_rows;
    let mut offset: i64 = 0;
    while offset < total {
        for row in &rows {
            body.push_str(&replay_csv_row(
                &row.exchange_code,
                &row.category,
                &row.symbol,
                &row.setup,
                &row.algorithm_id,
                row.algorithm_version.as_deref(),
                &row.params,
            ));
        }
        offset += 500;
        if offset >= total {
            break;
        }
        match replay_batch_result_page(&state.pool, batch_id, offset, (total - offset).min(500))
            .await
        {
            Ok(Some((next, _))) => rows = next,
            _ => return internal_error(),
        }
    }
    csv_response(body, &format!("replay-batch-{batch_id}.csv"), false)
}

async fn export_run_csv(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let Some(run_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    let first = match get_run_page(&state.pool, run_id, 0, 500).await {
        Ok(Some(page)) => page,
        Ok(None) => return error_response(StatusCode::NOT_FOUND, "run not found"),
        Err(_) => return internal_error(),
    };
    let run = &first.run;
    let total = run.setup_count;
    let mut body = String::from(REPLAY_CSV_HEADER);
    let mut offset: i64 = 0;
    while offset < total {
        let page = if offset == 0 {
            first.setups_page.clone()
        } else {
            match get_run_page(&state.pool, run_id, offset, (total - offset).min(500)).await {
                Ok(Some(page)) => page.setups_page,
                _ => return internal_error(),
            }
        };
        let Some(setups) = page.as_array() else {
            break;
        };
        for setup in setups {
            body.push_str(&replay_csv_row(
                &run.exchange_code,
                &run.category,
                &run.symbol,
                setup,
                &run.algorithm_id,
                Some(&run.algorithm_version),
                &run.params,
            ));
        }
        offset += 500;
    }
    csv_response(body, &format!("replay-{run_id}.csv"), false)
}

async fn export_live_setups_csv(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let snapshot_id = match live_setups_snapshot(&state.pool).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let mut body = String::from(LIVE_CSV_HEADER);
    let mut after: Option<(chrono::DateTime<chrono::Utc>, i64)> = None;
    loop {
        let rows = match live_setups_page(&state.pool, snapshot_id, after, 500).await {
            Ok(value) => value,
            Err(_) => return internal_error(),
        };
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            let line = [
                csv_cell(&row.exchange_code),
                csv_cell(&row.category),
                csv_cell(&row.symbol),
                csv_cell(&row.algorithm_id),
                csv_value(
                    row.algorithm_version
                        .as_ref()
                        .map(|version| Value::from(version.to_string()))
                        .as_ref(),
                ),
                csv_cell(&row.open_time.timestamp().to_string()),
                csv_cell(&row.close_time.timestamp().to_string()),
                csv_cell(&row.close_price),
            ]
            .join(",")
                + "\r\n";
            body.push_str(&line);
        }
        if rows.len() < 500 {
            break;
        }
        let last = rows.last().expect("rows non-empty");
        after = Some((last.close_time, last.id));
    }
    csv_response(body, "live-setups.csv", true)
}

async fn get_notifications_settings(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let stored = settings_get(&state.pool, "notifications")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    let max_age = stored.get("maxAgeSeconds").cloned().unwrap_or(json!(60));
    Json(json!({ "maxAgeSeconds": max_age })).into_response()
}

async fn put_notifications_settings(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: NotificationsBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    if !(1..=86400).contains(&parsed.max_age_seconds) {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    }
    let value = json!({ "maxAgeSeconds": parsed.max_age_seconds });
    if settings_set(&state.pool, "notifications", &value)
        .await
        .is_err()
    {
        return internal_error();
    }
    Json(value).into_response()
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct NotificationsBody {
    max_age_seconds: i64,
}

async fn get_web_analytics_settings(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let value = settings_get(&state.pool, "web-analytics")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    Json(json!({ "settings": value })).into_response()
}

async fn put_web_analytics_settings(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Ok(value) = serde_json::from_str::<Value>(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    if !value.is_object() {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    }
    if settings_set(&state.pool, "web-analytics", &value)
        .await
        .is_err()
    {
        return internal_error();
    }
    Json(json!({ "settings": value })).into_response()
}

async fn get_live_setups(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let offset = match params.get("offset") {
        Some(value) => match value.parse::<i64>() {
            Ok(parsed) if (0..=2_147_483_647).contains(&parsed) => parsed,
            _ => return error_response(StatusCode::BAD_REQUEST, "invalid_query"),
        },
        None => 0,
    };
    let limit = match params.get("limit") {
        Some(value) => match value.parse::<i64>() {
            Ok(parsed) if (1..=500).contains(&parsed) => parsed,
            _ => return error_response(StatusCode::BAD_REQUEST, "invalid_query"),
        },
        None => 500,
    };
    let hide_gate_failed = match params.get("hideGateFailed").map(String::as_str) {
        Some("true") => true,
        None | Some("false") => false,
        _ => return error_response(StatusCode::BAD_REQUEST, "invalid_query"),
    };
    let snapshot_id = match params.get("snapshotId") {
        Some(value) => match value.parse::<i64>() {
            Ok(parsed) if (0..=2_147_483_647).contains(&parsed) => parsed,
            _ => return error_response(StatusCode::BAD_REQUEST, "invalid_query"),
        },
        None => match live_setups_snapshot(&state.pool).await {
            Ok(value) => value,
            Err(_) => return internal_error(),
        },
    };
    let filter = match parse_setup_filter(&params) {
        Ok(filter) => filter,
        Err(response) => return response,
    };
    let (total, rows) =
        match live_setups_search_filtered(&state.pool, snapshot_id, offset, limit, hide_gate_failed, &filter).await {
            Ok(value) => value,
            Err(_) => return internal_error(),
        };
    let setups: Vec<Value> = rows
        .iter()
        .map(live_setup_dto)
        .collect();
    Json(json!({
        "setups": setups,
        "offset": offset,
        "limit": limit,
        "total": total,
        "snapshotId": snapshot_id,
    }))
    .into_response()
}

pub(crate) fn parse_setup_filter(params: &HashMap<String, String>) -> Result<LiveSetupFilter, Response> {
    let invalid = || error_response(StatusCode::BAD_REQUEST, "invalid_query");
    let q = params.get("q").map(String::as_str).unwrap_or("");
    if q.len() > 200 { return Err(invalid()); }
    let q = (!q.trim().is_empty()).then(|| q.trim().to_owned());
    let algorithm_id = match params.get("algorithmId") {
        Some(value) if value.trim().is_empty() || value.len() > 200 => return Err(invalid()),
        value => value.cloned(),
    };
    let time = |key: &str| params.get(key).map(|value| value.parse::<i64>().map_err(|_| invalid())).transpose();
    let from_unix = time("fromUnix")?;
    let to_unix = time("toUnix")?;
    if from_unix.is_some() != to_unix.is_some() || from_unix.zip(to_unix).is_some_and(|(from, to)| from >= to) {
        return Err(invalid());
    }
    let studies = crate::setups_analytics::parse_studies(params.get("studies").map(String::as_str))?;
    let one_per_instrument_minute = match params.get("onePerInstrumentMinute").map(String::as_str) {
        None | Some("false") => false,
        Some("true") => true,
        _ => return Err(error_response(StatusCode::BAD_REQUEST, "invalid_one_per_instrument_minute")),
    };
    Ok(LiveSetupFilter { q, algorithm_id, from_unix, to_unix, studies, one_per_instrument_minute })
}

fn live_setup_dto(row: &LiveSetupFull) -> Value {
            json!({
                "id": row.id,
                "exchange": row.exchange_code,
                "category": row.category,
                "symbol": row.symbol,
                "algorithmId": row.algorithm_id,
                "algorithmVersion": row.algorithm_version,
                "externalName": row.external_name,
                "origin": row.origin,
                "adaptiveSlotId": row.adaptive_slot_id,
                "adaptiveGenerationId": row.adaptive_generation_id,
                "recommendation": row.recommendation,
                "fixedRecommendation": row.fixed_recommendation.as_ref().filter(|_| {
                    row.adaptive_slot_id.is_none() && row.adaptive_generation_id.is_none() && row.recommendation.is_none()
                }),
                "tradeOutcome": row.trade_outcome,
                "openTimeUnix": row.open_time.timestamp(),
                "params": row.params,
                "details": row.details.clone().unwrap_or(Value::Null),
                "closeTimeUnix": row.close_time.timestamp(),
                "closePrice": row.close_price,
            })
}

/// Pure adapter of the saved row to the exact sender formatter. It never
/// creates a delivery job or consults settings, chart sources or market data.
fn setup_telegram_message(row: &LiveSetupFull) -> Result<Value, &'static str> {
    if let Some(recommendation) = &row.recommendation {
        let raw = serde_json::from_value::<setups_domain::SpikeSetup>(json!({
            "algorithmId": row.algorithm_id, "algorithmVersion": row.algorithm_version,
            "openTimeUnix": row.open_time.timestamp(), "closeTimeUnix": row.close_time.timestamp(),
            "closePrice": row.close_price, "params": row.params, "details": row.details,
        })).map_err(|_| "saved_setup_unsupported")?;
        let instrument = setups_worker::adaptive::AdaptiveInstrument {
            exchange: row.exchange_code.clone(), category: row.category.clone(), symbol: row.symbol.clone(),
        };
        let caption = setups_worker::adaptive::recommendation_telegram_caption(&instrument, &raw, recommendation)
            .map_err(|_| "saved_recommendation_unsupported")?;
        Ok(json!({"text": caption.text, "entities": caption.entities}))
    } else {
        let close = row.close_time.timestamp();
        let mut text = setups_worker::telegram::fixed_watch_text(&row.symbol, &row.external_name, &row.exchange_code, close)?;
        if row.adaptive_slot_id.is_none() && row.adaptive_generation_id.is_none()
            && let Some(fixed) = &row.fixed_recommendation
        {
            text = setups_worker::adaptive::fixed_message(text, &json!({"fixedRecommendation":fixed}),
                &row.algorithm_id, close, &row.close_price)?;
        }
        Ok(json!({"text": text, "entities": []}))
    }
}

async fn get_setup_details(State(state): State<Arc<ReplayState>>, headers: HeaderMap, Path(raw): Path<String>) -> Response {
    if let Err(response) = guard(&state, &headers, false) { return response; }
    let id = match raw.parse::<i64>() {
        Ok(id) if (1..=i32::MAX as i64).contains(&id) => id,
        _ => return error_response(StatusCode::BAD_REQUEST, "invalid_query"),
    };
    let row = match get_live_setup_full(&state.pool, id).await {
        Ok(Some(row)) => row,
        Ok(None) => return error_response(StatusCode::NOT_FOUND, "setup_not_found"),
        Err(_) => return internal_error(),
    };
    let (message, reason) = match setup_telegram_message(&row) {
        Ok(message) => (message, None),
        Err(reason) => (Value::Null, Some(reason)),
    };
    // One response-owned record; no page/history cache. Bound even legacy JSON.
    let value = json!({"setup": live_setup_dto(&row), "telegramMessage": message, "reason": reason});
    match serde_json::to_vec(&value) {
        Ok(body) if body.len() <= 1024 * 1024 => ([(header::CONTENT_TYPE, "application/json"), (header::CACHE_CONTROL, "no-store")], body).into_response(),
        _ => error_response(StatusCode::INTERNAL_SERVER_ERROR, "setup_details_size_limit"),
    }
}

pub fn batches_router(state: Arc<ReplayState>) -> Router {
    Router::new()
        .route(
            "/v1/replay-batches/{id}",
            get(get_batch).patch(rename_batch).delete(delete_batch),
        )
        .route(
            "/v1/replay-batches/{id}/cancel",
            axum::routing::post(cancel_batch),
        )
        .route("/v1/replay-batches/{id}/export.csv", get(export_batch_csv))
        .route("/v1/replay-runs/{id}/export.csv", get(export_run_csv))
        .route("/v1/export/setups.csv", get(export_live_setups_csv))
        .route("/v1/setups", get(get_live_setups))
        .route("/v1/setups/{id}/details", get(get_setup_details))
        .route("/v1/live/setups", get(get_live_setups))
        .route(
            "/v1/settings/notifications",
            get(get_notifications_settings).put(put_notifications_settings),
        )
        .route(
            "/v1/settings/web-analytics",
            get(get_web_analytics_settings).put(put_web_analytics_settings),
        )
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn saved_fixture() -> LiveSetupFull {
        let params = serde_json::to_value(setups_domain::AlgorithmParams::default()).unwrap();
        LiveSetupFull { id: 7, exchange_code: "bybit".into(), category: "linear".into(), symbol: "COIN😀USDT".into(),
            algorithm_id: "price_volume_spike".into(), algorithm_version: Some("1.1.1".into()),
            open_time: chrono::DateTime::from_timestamp(86280, 0).unwrap(), close_time: chrono::DateTime::from_timestamp(86340, 0).unwrap(),
            close_price: "0.000000123456789".into(), params: params.clone(), details: None, origin: "continuous".into(),
            adaptive_slot_id: Some(7), adaptive_generation_id: Some(3), trade_outcome: None, external_name: "Saved <name> 😀".into(),
            fixed_recommendation: None,
            recommendation: Some(json!({"direction":"short","tpPct":14,"slPct":4,"rawR":0.32,"meanR":0.21,"robustScore":0.29,
                "timeShiftMinutes":3,"priceChangePct":-1,"clusterEnabled":true,"clusterGapMinutes":480,
                "provenance":{"algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","optimizerVersion":"fixture",
                    "seed":42,"snapshotHash":"fixture","capturedAt":"2026-11-12T00:00:00Z","fromUnix":0,"toUnix":86400,"observationCutoff":86000},
                "studyId":42,"generationId":3,"slotId":7,"ownerId":"admin","externalName":"Saved <name> 😀","params":params,"rawSignalAt":86340,"recommendedEntryAt":86520})) }
    }

    #[test]
    fn setup_details_uses_exact_sender_bytes_and_utf16_entities_for_both_directions() {
        for direction in ["short", "long"] {
            let mut row = saved_fixture();
            row.recommendation.as_mut().unwrap()["direction"] = json!(direction);
            let before = live_setup_dto(&row);
            let raw: setups_domain::SpikeSetup = serde_json::from_value(json!({"algorithmId":row.algorithm_id,"algorithmVersion":row.algorithm_version,
                "openTimeUnix":row.open_time.timestamp(),"closeTimeUnix":row.close_time.timestamp(),"closePrice":row.close_price,"params":row.params,"details":row.details})).unwrap();
            let instrument = setups_worker::adaptive::AdaptiveInstrument {exchange:row.exchange_code.clone(),category:row.category.clone(),symbol:row.symbol.clone()};
            let canonical = setups_worker::adaptive::recommendation_telegram_caption(&instrument,&raw,row.recommendation.as_ref().unwrap()).unwrap();
            let message = setup_telegram_message(&row).unwrap();
            assert_eq!(message["text"], canonical.text);
            assert_eq!(message["entities"], serde_json::to_value(canonical.entities).unwrap());
            assert_eq!(live_setup_dto(&row), before);
            assert!(message["entities"].as_array().unwrap().iter().all(|entity| entity["type"].is_string()));
        }
    }

    #[test]
    fn fixed_setup_details_render_saved_terms_without_adaptive_identity() {
        let mut row = saved_fixture();
        let adaptive = setup_telegram_message(&row).unwrap();
        row.fixed_recommendation = Some(json!({"direction":"long","tpPct":30,"slPct":10,
            "timeShiftMinutes":90,"priceChangePct":0}));
        assert_eq!(setup_telegram_message(&row).unwrap(), adaptive);
        assert_eq!(live_setup_dto(&row)["fixedRecommendation"], Value::Null);
        row.recommendation = None;
        row.adaptive_slot_id = None;
        assert_eq!(live_setup_dto(&row)["fixedRecommendation"], Value::Null);
        row.adaptive_generation_id = None;
        row.origin = "manual".into();
        row.close_price = "100".into();
        let watch = setups_worker::telegram::fixed_watch_text(&row.symbol, &row.external_name,
            &row.exchange_code, row.close_time.timestamp()).unwrap();
        for (id, direction, gate, condition) in [
            ("price_volume_spike", "long", Some(0), "не выше 100,00"),
            ("price_drop_volume_spike", "short", Some(-1), "не ниже 99,00"),
            ("triangles_bullish", "long", Some(1), "не выше 99,00"),
            ("triangles_bearish", "short", Some(1), "не ниже 101,00"),
            ("resistance_short", "short", None, ""),
        ] {
            row.algorithm_id = id.into();
            let fixed = json!({"direction":direction,"tpPct":30,"slPct":10,"timeShiftMinutes":90,"priceChangePct":gate});
            row.fixed_recommendation = Some(fixed.clone());
            let expected = setups_worker::adaptive::fixed_message(watch.clone(), &json!({"fixedRecommendation":fixed}),
                id, row.close_time.timestamp(), &row.close_price).unwrap();
            let message = setup_telegram_message(&row).unwrap();
            assert_eq!(message, json!({"text":expected,"entities":[]}));
            assert!(expected.starts_with(&direction.to_uppercase()) && expected.contains(&row.external_name));
            assert!(expected.contains("TP = 30%, SL = 10%") && expected.contains("01:29:00 UTC (+90 мин)"));
            assert_eq!(expected.contains("Заходить в сделку"), gate.is_some());
            assert!(expected.contains(condition) && !expected.contains("Исследование"));
        }
        row.fixed_recommendation = Some(json!({"direction":"short","tpPct":null,"slPct":null}));
        assert_eq!(setup_telegram_message(&row).unwrap()["text"], watch);
        row.fixed_recommendation.as_mut().unwrap()["tpPct"] = json!(30);
        assert!(setup_telegram_message(&row).is_err());
    }

    #[test]
    fn watch_details_share_the_fixed_sender_text_and_never_invent_conditions() {
        let mut row = saved_fixture(); row.recommendation = None; row.adaptive_slot_id = None;
        let message = setup_telegram_message(&row).unwrap();
        assert_eq!(message["text"], setups_worker::telegram::fixed_watch_text(&row.symbol,&row.external_name,&row.exchange_code,row.close_time.timestamp()).unwrap());
        assert_eq!(message["entities"], json!([]));
        row.recommendation = Some(json!({"direction":"short"}));
        assert!(setup_telegram_message(&row).is_err());
    }

    #[test]
    fn shared_setup_filter_preserves_literal_search_and_explicit_empty_studies() {
        let params = HashMap::from([("q".into(), "  %_  ".into()), ("studies".into(), "".into())]);
        let filter = parse_setup_filter(&params).unwrap();
        assert_eq!(filter.q.as_deref(), Some("%_"));
        assert_eq!(filter.studies, Some(vec![]));
        let mut query = sqlx::QueryBuilder::new("select 1 from live_setups where true");
        setups_db::runs::push_live_setup_filters(&mut query,&filter);
        assert!(query.sql().contains("strpos(lower(concat_ws"));
        assert!(!query.sql().contains("%_"));
        assert!(!query.sql().to_lowercase().contains("like"));
        assert!(parse_setup_filter(&HashMap::from([("q".into(), "x".repeat(201))])).is_err());
        assert!(parse_setup_filter(&HashMap::from([("fromUnix".into(), "1".into())])).is_err());
    }

    #[test]
    fn csv_cell_quotes_and_escapes_formula_prefix() {
        assert_eq!(csv_cell("plain"), "\"plain\"");
        assert_eq!(csv_cell("a\"b"), "\"a\"\"b\"");
        assert_eq!(csv_cell("=1+1"), "\"'=1+1\"");
        assert_eq!(csv_cell("+SUM(A1)"), "\"'+SUM(A1)\"");
        assert_eq!(csv_cell("@cmd"), "\"'@cmd\"");
        assert_eq!(csv_cell("-5"), "\"'-5\"");
        assert_eq!(csv_cell("  =x"), "\"'  =x\"");
        assert_eq!(csv_cell("\ttab"), "\"'\ttab\"");
        assert_eq!(csv_cell("with,comma"), "\"with,comma\"");
        assert_eq!(csv_cell("safe-1"), "\"safe-1\"");
    }

    #[test]
    fn csv_value_handles_null_and_numbers() {
        assert_eq!(csv_value(None), "\"\"");
        assert_eq!(csv_value(Some(&Value::Null)), "\"\"");
        assert_eq!(csv_value(Some(&json!(42))), "\"42\"");
        assert_eq!(csv_value(Some(&json!("x"))), "\"x\"");
        assert_eq!(csv_value(Some(&json!(true))), "\"true\"");
    }
}
