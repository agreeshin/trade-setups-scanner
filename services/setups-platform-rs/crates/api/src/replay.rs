use crate::auth::{SessionAuth, now_ms};
use crate::browser_request;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use setups_db::admission::{
    AdmissionInstrument, QueueError, ReplayAdmissionInput, ReplayAdmissionLimits, ReserveStatus,
    admit_replay_cache_miss, cancel_replay_run, delete_replay_run, purge_replay_runs,
    reserve_replay_runs,
};
use setups_db::runs::{
    BatchSummary, CacheCompletion, ReplayRunFull, cache_clear_all, cache_clear_by_instrument,
    cache_stats, complete_run_from_cache, get_run_full, get_run_intervals, get_run_page,
    list_recent_runs, list_replay_batches, mark_run_instrument_not_found, rename_replay_run,
};
use setups_db::{DbError, cache_lookup, run_query, settings_get, settings_set};
#[cfg(feature = "replay-test-support")]
use setups_detector::replay::ReplayModule;
use setups_analytics::TradeDirection;
use setups_domain::parameter_metadata::{self, AlgorithmDescription, AlgorithmIdentity};
use setups_domain::{
    AlgorithmParams, SPIKE_ALGORITHM_ID, SpikeDropParams, SpikeParams,
};
use setups_domain::triangles::VersionedTrianglesParams;
use setups_mdclient::{ApiCandleSource, MarketDataClient};
use setups_worker::run_one;
use sqlx::postgres::PgPool;
use std::collections::HashMap;
use std::sync::Arc;

mod resistance;

/// Configuration supplies ceilings; each directional claim sizes its own bounded prefix.
pub fn directional_replay_executor(config: &crate::config::OptimizationConfig, limits: ReplayAdmissionLimits) -> setups_worker::DirectionalReplay {
    use crate::optimization::snapshot::resistance::exact::ExactSnapshot;
    use crate::resources::ComputeBudget;
    use std::sync::atomic::Ordering;
    let snapshot = config.max_snapshot_bytes.min(config.max_working_bytes);
    let setups = config.max_setups_per_candidate;
    let bytes = config.max_working_bytes / 16;
    Arc::new(move |pool, run, url, key, stopped| Box::pin(async move {
        let cancel = tokio_util::sync::CancellationToken::new();
        let work = ExactSnapshot::acquire_and_execute_triangle_replay(pool, "admin", run, url, key,
            ComputeBudget::process(), snapshot, setups, bytes, limits, &cancel);
        tokio::pin!(work);
        tokio::select! {
            biased;
            _ = async {
                while !stopped.load(Ordering::SeqCst) {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            } => { cancel.cancel(); work.await }
            outcome = &mut work => outcome,
        }
    }))
}

pub struct ReplayState {
    pub pool: PgPool,
    pub auth: Arc<SessionAuth>,
    pub market_url: String,
    pub market_key: String,
    pub limits: ReplayAdmissionLimits,
}

fn error_response(status: StatusCode, code: &str) -> Response {
    (
        status,
        [("cache-control", "no-store")],
        Json(json!({ "error": code })),
    )
        .into_response()
}

#[allow(clippy::result_large_err)]
pub(crate) fn guard_auth(
    auth: &SessionAuth,
    headers: &HeaderMap,
    mutation: bool,
) -> Result<(), Response> {
    if auth.valid_key(
        headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok()),
    ) {
        return Ok(());
    }
    let cookie = headers.get("cookie").and_then(|value| value.to_str().ok());
    if auth.session_expiry(cookie, now_ms()).is_none() {
        return Err(error_response(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if mutation && !browser_request(headers) {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "invalid_request_origin",
        ));
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn guard(state: &ReplayState, headers: &HeaderMap, mutation: bool) -> Result<(), Response> {
    guard_auth(&state.auth, headers, mutation)
}

fn iso8601(value: &DateTime<Utc>) -> String {
    value.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

fn run_dto(run: &ReplayRunFull) -> Value {
    json!({
        "quality": run.quality.clone(),
        "qualitySourceRunId": run.quality_source_run_id,
        "qualityComputedAt": run.quality_computed_at.as_ref().map(iso8601),
        "id": run.id,
        "name": run.name,
        "exchange": run.exchange_code,
        "category": run.category,
        "symbol": run.symbol,
        "status": run.status,
        "cacheHit": run.cache_hit,
        "setupCount": run.setup_count,
        "warmupMinutes": run.warmup_minutes,
        "processedMinutes": run.processed_minutes,
        "error": run.error.clone(),
        "algorithmId": run.algorithm_id,
        "algorithmVersion": run.algorithm_version,
        "origin":run.origin,
        "continuousGenerationId":run.continuous_generation_id,
        "continuousStudyId":run.continuous_study_id,
        "actualStudyId":run.actual_study_id,"actualRevision":run.actual_revision,"actualJobId":run.actual_job_id,
        "params": run.params.clone(),
        "fromUnix": run.from_ts.timestamp(),
        "toUnix": run.to_ts.timestamp(),
        "createdAt": iso8601(&run.created_at),
    })
}

pub(crate) fn batch_dto(batch: &BatchSummary) -> Value {
    // History distinguishes incomplete batches without changing analytics eligibility.
    let partial = batch.origin == "manual" && batch.active_instruments == 0 && batch.done_instruments > 0
        && (batch.cancelled_instruments > 0 || batch.failed_instruments > 0)
        && parameter_metadata::algorithm_direction(&batch.algorithm_id).is_some();
    json!({
        "id": batch.id,
        "name": batch.name,
        "exchange": batch.exchange_code,
        "category": batch.category,
        "symbol": format!("{} инструментов", batch.instrument_count),
        "status": if partial { "partial" } else { batch.status.as_str() },
        "cacheHit": batch.cache_hit,
        "setupCount": batch.setup_count,
        "warmupMinutes": Value::Null,
        "processedMinutes": Value::Null,
        "error": if batch.failed_instruments > 0 {
            Value::String(format!("Инструментов с ошибкой: {}", batch.failed_instruments))
        } else {
            Value::Null
        },
        "algorithmId": batch.algorithm_id,
        "algorithmVersion": batch.algorithm_version,
        "origin":batch.origin,
        "continuousGenerationId":batch.continuous_generation_id,
        "continuousStudyId":batch.continuous_study_id,
        "actualStudyId":batch.actual_study_id,"actualRevision":batch.actual_revision,"actualJobId":batch.actual_job_id,
        "fromUnix": batch.from_ts.timestamp(),
        "toUnix": batch.to_ts.timestamp(),
        "createdAt": iso8601(&batch.created_at),
        "params": batch.params.clone(),
        "isBatch": true,
        "instrumentCount": batch.instrument_count,
        "activeInstruments": batch.active_instruments,
        "doneInstruments": batch.done_instruments,
        "failedInstruments": batch.failed_instruments,
        "cancelledInstruments": batch.cancelled_instruments,
    })
}

fn failed_stub_dto(run: &ReplayRunFull) -> Value {
    json!({
        "id": run.id,
        "name": run.name,
        "exchange": run.exchange_code,
        "category": run.category,
        "symbol": run.symbol,
        "status": run.status,
        "cacheHit": run.cache_hit,
        "setupCount": 0,
        "warmupMinutes": Value::Null,
        "processedMinutes": Value::Null,
        "error": run.error.clone(),
    })
}

fn setup_dto(setup: &Value, exchange: &str, category: &str, symbol: &str) -> Value {
    json!({
        "exchange": exchange,
        "category": category,
        "symbol": symbol,
        "algorithmId": setup.get("algorithmId").cloned().unwrap_or(Value::Null),
        "algorithmVersion": setup.get("algorithmVersion").cloned().unwrap_or(Value::Null),
        "params": setup.get("params").cloned().unwrap_or(Value::Null),
        "details": setup.get("details").cloned().unwrap_or(Value::Null),
        "openTimeUnix": setup.get("openTimeUnix").cloned().unwrap_or(Value::Null),
        "closeTimeUnix": setup.get("closeTimeUnix").cloned().unwrap_or(Value::Null),
        "closePrice": setup.get("closePrice").cloned().unwrap_or(Value::Null),
    })
}

fn number(value: &str) -> f64 {
    value.parse::<f64>().unwrap_or(f64::NAN)
}

pub fn validate_spike_params(params: &SpikeParams) -> Option<&'static str> {
    validate_algorithm_params(&AlgorithmParams::Spike(params.clone()))
}

pub fn validate_spike_drop_params(params: &SpikeDropParams) -> Option<&'static str> {
    validate_algorithm_params(&AlgorithmParams::SpikeDrop(params.clone()))
}

pub fn validate_algorithm_params(params: &AlgorithmParams) -> Option<&'static str> {
    let window_message = match params {
        AlgorithmParams::Spike(_) => "Окно роста должно быть короче базового окна",
        AlgorithmParams::SpikeDrop(_) => "Окно падения должно быть короче базового окна",
    };
    let price_threshold_invalid = match params {
        AlgorithmParams::Spike(spike) => number(&spike.price_growth_pct) > 1000.0,
        AlgorithmParams::SpikeDrop(drop) => number(&drop.price_drop_pct) > 100.0,
    };
    if price_threshold_invalid
        || number(params.volume_multiplier()) <= 0.0
        || number(params.volume_multiplier()) > 1000.0
        || number(params.max_gap_percent()) > 100.0
    {
        return Some("Порог вне допустимого диапазона");
    }
    if params.baseline_short_days() > params.baseline_long_days() {
        return Some("Короткая база не должна превышать длинную");
    }
    if i64::from(params.window_minutes()) >= i64::from(params.baseline_short_days()) * 1440 {
        return Some(window_message);
    }
    None
}

pub(crate) fn merge_objects(base: &mut Value, overlay: &Value) {
    if let (Some(target), Some(source)) = (base.as_object_mut(), overlay.as_object()) {
        for (key, value) in source {
            target.insert(key.clone(), value.clone());
        }
    }
}

#[derive(Debug, Deserialize)]
struct InstrumentBody {
    exchange: String,
    category: String,
    symbol: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReplayRequestBody {
    instruments: Vec<InstrumentBody>,
    from_unix: i64,
    to_unix: i64,
    algorithm_id: Option<String>,
    algorithm_version: Option<String>,
    params: Option<Value>,
    #[serde(rename = "async")]
    async_run: Option<bool>,
}

struct PreparedReplay {
    identity: AlgorithmIdentity,
    instruments: Vec<AdmissionInstrument>,
    from_unix: i64,
    to_unix: i64,
    params: PreparedReplayParams,
    async_run: bool,
}

enum PreparedReplayParams {
    Numeric(AlgorithmParams),
    #[cfg(feature = "replay-test-support")]
    Module { declaration: &'static ReplayModule, json: Value, warmup_minutes: i64 },
}

#[derive(Clone, Copy)]
pub(crate) enum ReplayAdapter {
    Numeric,
    Resistance,
    #[cfg(feature = "replay-test-support")]
    Module(&'static crate::controls::ModuleRegistration),
}

trait ReplaySelector:
    Fn(&ReplayRequestBody) -> Result<(AlgorithmIdentity, ReplayAdapter), &'static str>
    + Copy + Send + Sync + 'static
{}

impl<T> ReplaySelector for T where T:
    Fn(&ReplayRequestBody) -> Result<(AlgorithmIdentity, ReplayAdapter), &'static str>
    + Copy + Send + Sync + 'static
{}

fn directional_replay(body: &ReplayRequestBody) -> Option<(AlgorithmDescription, TradeDirection)> {
    let id = body.algorithm_id.as_deref()?;
    let identity = parameter_metadata::DIRECTIONAL_ALGORITHMS.into_iter().find(|entry| entry.algorithm_id == id)?;
    let version = body.algorithm_version.as_deref().unwrap_or(identity.version);
    let schema = parameter_metadata::algorithm_description(id, version)?;
    let side = match schema.directional_metadata()?.1 {
        setups_domain::RecommendationDirection::Long => TradeDirection::Long,
        setups_domain::RecommendationDirection::Short => TradeDirection::Short,
    };
    Some((schema, side))
}

fn replay_selection(body: &ReplayRequestBody) -> Result<(AlgorithmIdentity, ReplayAdapter), &'static str> {
    let id = body.algorithm_id.as_deref().unwrap_or(SPIKE_ALGORITHM_ID);
    crate::controls::replay_adapter(id).ok_or(if body.instruments.is_empty() {
        "invalid_body"
    } else {
        "unknown_algorithm"
    })
}

async fn prepare_replay_request(
    pool: &PgPool,
    body: &ReplayRequestBody,
    identity: AlgorithmIdentity,
    adapter: ReplayAdapter,
) -> Result<Result<PreparedReplay, String>, DbError> {
    let AlgorithmIdentity { algorithm_id, version: current_version } = identity;
    let invalid = |message: &str| Ok(Err(message.to_string()));
    if body.instruments.is_empty() {
        return invalid("invalid_body");
    }
    if let Some(version) = &body.algorithm_version
        && version != current_version
    {
        return invalid("algorithm_version_changed_repeat_preflight");
    }
    let registration = setups_domain::parameter_metadata::numeric_parameters(algorithm_id);
    let mut params_value = match adapter {
        ReplayAdapter::Numeric => serde_json::to_value((registration.expect("numeric replay metadata").defaults)()).unwrap_or(Value::Null),
        #[cfg(feature = "replay-test-support")]
        ReplayAdapter::Module(entry) => (entry.replay.defaults)(),
        ReplayAdapter::Resistance => unreachable!("typed replay uses its own preparation"),
    };
    if let Some(stored) = settings_get(pool, &format!("algorithm:{algorithm_id}")).await?
        && let Some(stored_params) = stored.get("params")
    {
        merge_objects(&mut params_value, stored_params);
    }
    if let Some(body_params) = &body.params {
        merge_objects(&mut params_value, body_params);
    }
    let params = match adapter {
        ReplayAdapter::Numeric => {
            let Ok(params) = (registration.expect("numeric replay metadata").decode)(params_value) else {
                return invalid("invalid_params");
            };
            if let Some(error) = validate_algorithm_params(&params) {
                return invalid(error);
            }
            PreparedReplayParams::Numeric(params)
        }
        #[cfg(feature = "replay-test-support")]
        ReplayAdapter::Module(entry) => {
            if let Some(module) = entry.numeric_module() {
                let Ok(params) = serde_json::from_value(params_value.clone()) else { return invalid("invalid_params"); };
                if module.parameters.validate_params(&params).is_err() { return invalid("invalid_params"); }
            }
            let declaration = entry.replay;
            let Ok(warmup_minutes) = (declaration.warmup_minutes)(&params_value) else {
                return invalid("invalid_params");
            };
            PreparedReplayParams::Module { declaration, json: params_value, warmup_minutes }
        }
        ReplayAdapter::Resistance => unreachable!("typed replay uses its own preparation"),
    };
    let range_invalid = body.from_unix < 0
        || body.to_unix > 253_402_300_740
        || body.from_unix >= body.to_unix
        || body.to_unix - body.from_unix > 366 * 86400;
    if range_invalid {
        return invalid("invalid_range_max_366_days");
    }
    Ok(Ok(PreparedReplay {
        identity,
        instruments: body
            .instruments
            .iter()
            .map(|instrument| AdmissionInstrument {
                exchange: instrument.exchange.clone(),
                category: instrument.category.clone(),
                symbol: instrument.symbol.clone(),
            })
            .collect(),
        from_unix: body.from_unix,
        to_unix: body.to_unix,
        params,
        async_run: body.async_run.unwrap_or(false),
    }))
}

fn internal_error() -> Response {
    error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
}

fn admission_error(error: setups_db::admission::ReplayAdmissionError) -> Response {
    let resource = error.resource.as_str();
    (StatusCode::TOO_MANY_REQUESTS, Json(json!({
        "error": format!("resource_limit_exceeded:{resource}:{}:{}", error.requested, error.limit),
        "resource": resource, "requested": error.requested, "limit": error.limit,
    }))).into_response()
}

async fn create_replay_runs(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    body: String,
    select: impl ReplaySelector,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: ReplayRequestBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    if directional_replay(&parsed).is_some() {
        let admitted = match confirm_directional_replay(&state, parsed).await {
            Ok(runs) => runs,
            Err(QueueError::Admission(error)) => return admission_error(error),
            Err(QueueError::Json(code)) => {
                let status = match code.as_str() {
                    "invalid_directional_confirmation" | "invalid_request" => StatusCode::BAD_REQUEST,
                    "instrument_not_found" | "no_usable_data" | "replay_cache_changed_repeat_preflight"
                        | "replay_source_snapshot_changed" | "source_changed_or_unproven" => StatusCode::CONFLICT,
                    "cache_unavailable" => return internal_error(),
                    _ => return error_response(StatusCode::BAD_GATEWAY, "market_data_unavailable"),
                };
                return error_response(status, &code);
            }
            Err(_) => return internal_error(),
        };
        let ids: Vec<_> = admitted.iter().map(|run| run.id as i32).collect();
        return match setups_db::runs::get_admitted_runs(&state.pool, &ids).await {
            Ok(rows) if rows.len() == ids.len() => {
                let runs: Vec<_> = rows.iter().map(run_dto).collect();
                (StatusCode::ACCEPTED, Json(json!({"runs":runs}))).into_response()
            }
            _ => internal_error(),
        };
    }
    let prepared = match select(&parsed) {
        Err(code) => return error_response(StatusCode::BAD_REQUEST, code),
        Ok((_, ReplayAdapter::Resistance)) => return resistance::create(&state, &parsed).await,
        Ok((identity, adapter)) => prepare_replay_request(&state.pool, &parsed, identity, adapter).await,
    };
    let prepared = match prepared {
        Err(_) => return internal_error(),
        Ok(Err(message)) => return error_response(StatusCode::BAD_REQUEST, &message),
        Ok(Ok(value)) => value,
    };
    let initial_status = if prepared.async_run {
        ReserveStatus::Queued
    } else {
        ReserveStatus::Running
    };
    let reservation = match &prepared.params {
        PreparedReplayParams::Numeric(params) => reserve_replay_runs(&state.pool, &ReplayAdmissionInput {
            identity: prepared.identity, instruments: prepared.instruments.clone(),
            from_unix: prepared.from_unix, to_unix: prepared.to_unix, params: params.clone(),
        }, &state.limits, initial_status).await,
        #[cfg(feature = "replay-test-support")]
        PreparedReplayParams::Module { declaration, json, .. } => {
            if !prepared.async_run {
                return error_response(StatusCode::BAD_REQUEST, "fixture_requires_async");
            }
            setups_db::admission::reserve_module_replay_runs(&state.pool, declaration, &prepared.instruments,
                (prepared.from_unix, prepared.to_unix), json, &state.limits).await
        }
    };
    let admitted = match reservation {
            Ok(runs) => runs,
            Err(QueueError::Admission(error)) => return admission_error(error),
            Err(_) => return internal_error(),
        };
    if prepared.async_run {
        let mut runs = Vec::new();
        for run in &admitted {
            match get_run_full(&state.pool, run.id).await {
                Ok(Some(full)) => runs.push(run_dto(&full)),
                _ => runs.push(Value::Null),
            }
        }
        return (StatusCode::ACCEPTED, Json(json!({ "runs": runs }))).into_response();
    }
    let catalog = match MarketDataClient::new(&state.market_url, &state.market_key)
        .instruments()
        .await
    {
        Ok(list) => list
            .into_iter()
            .map(|item| {
                (
                    format!("{}/{}/{}", item.exchange, item.category, item.symbol),
                    item.id,
                )
            })
            .collect::<HashMap<String, i64>>(),
        Err(_) => return internal_error(),
    };
    let mut runs: Vec<Value> = Vec::new();
    for (instrument, run) in prepared.instruments.iter().zip(&admitted) {
        let identity = format!(
            "{}/{}/{}",
            instrument.exchange, instrument.category, instrument.symbol
        );
        let Some(&instrument_id) = catalog.get(&identity) else {
            match mark_run_instrument_not_found(&state.pool, run.id).await {
                Ok(failed) => runs.push(failed_stub_dto(&failed)),
                Err(_) => runs.push(Value::Null),
            }
            continue;
        };
        let cache_query = match run_query(run) {
            Ok(query) => query,
            Err(_) => return internal_error(),
        };
        let cached = cache_lookup(&state.pool, &cache_query)
            .await
            .unwrap_or(None);
        if let Some(cached) = cached {
            let completion = CacheCompletion {
                quality: cached
                    .quality
                    .as_ref()
                    .map(|quality| serde_json::to_value(quality).unwrap_or(Value::Null)),
                quality_source_run_id: cached.quality_source_run_id,
                computed_at: cached.computed_at,
                setups: cached.setups,
                warmup_minutes: cached.warmup_minutes,
                processed_minutes: cached.processed_minutes,
            };
            if complete_run_from_cache(&state.pool, run.id, &completion)
                .await
                .is_ok()
                && let Ok(Some(full)) = get_run_full(&state.pool, run.id).await
            {
                runs.push(run_dto(&full));
                continue;
            }
        }
        if run.cache_hit
            && let Err(error) = admit_replay_cache_miss(&state.pool, run, &state.limits).await
        {
            let message = match error {
                QueueError::Admission(error) => error.to_string(),
                _ => {
                    eprintln!("replay cache miss readmission failed: run_id={}", run.id);
                    "replay_cache_miss_readmission_failed".into()
                }
            };
            if let Err(error) = sqlx::query(
                "update replay_runs set status = case when status = 'cancel_requested' then 'cancelled' else 'failed' end, \
                 error = case when status = 'running' then $2 else error end, updated_at = now() \
                 where id = $1 and status in ('running', 'cancel_requested')",
            ).bind(run.id as i32).bind(message).execute(&state.pool).await {
                eprintln!("replay cache miss failure write failed: run_id={} error={error}", run.id);
                return internal_error();
            }
            match get_run_full(&state.pool, run.id).await {
                Ok(Some(full)) => runs.push(run_dto(&full)),
                _ => runs.push(Value::Null),
            }
            continue;
        }
        let source = ApiCandleSource::new(
            state.market_url.clone(),
            state.market_key.clone(),
            instrument_id,
        );
        let _ = run_one(&state.pool, run, &source).await;
        match get_run_full(&state.pool, run.id).await {
            Ok(Some(full)) => runs.push(run_dto(&full)),
            _ => runs.push(Value::Null),
        }
    }
    (StatusCode::OK, Json(json!({ "runs": runs }))).into_response()
}

async fn list_replay_runs(State(state): State<Arc<ReplayState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let rows = match list_recent_runs(&state.pool, 200).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let batches = match list_replay_batches(&state.pool, 100).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let mut entries: Vec<(String, Value)> = Vec::new();
    for batch in &batches {
        let dto = batch_dto(batch);
        let created = dto
            .get("createdAt")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        entries.push((created, dto));
    }
    for run in &rows {
        let dto = run_dto(run);
        let created = iso8601(&run.created_at);
        entries.push((created, dto));
    }
    entries.sort_by(|a, b| b.0.cmp(&a.0));
    let runs: Vec<Value> = entries.into_iter().take(200).map(|(_, dto)| dto).collect();
    Json(json!({ "runs": runs })).into_response()
}

pub(crate) fn parse_id(value: &str) -> Option<i64> {
    value.parse::<i64>().ok().filter(|id| *id >= 1)
}

pub(crate) fn parse_paging(params: &HashMap<String, String>, limit_max: i64) -> Option<(i64, i64)> {
    let offset = match params.get("offset") {
        Some(value) => value.parse::<i64>().ok()?,
        None => 0,
    };
    let limit = match params.get("limit") {
        Some(value) => value.parse::<i64>().ok()?,
        None => 100,
    };
    if !(0..=9_007_199_254_740_991 - 500).contains(&offset) || !(1..=limit_max).contains(&limit) {
        return None;
    }
    Some((offset, limit))
}

async fn get_replay_run(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let Some(run_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    let Some((offset, limit)) = parse_paging(&params, 500) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_query");
    };
    let Some(page) = get_run_page(&state.pool, run_id, offset, limit)
        .await
        .unwrap_or(None)
    else {
        return error_response(StatusCode::NOT_FOUND, "run not found");
    };
    let run = &page.run;
    let setups: Result<Vec<Value>,()> = page
        .setups_page
        .as_array()
        .map(|values| {
            values
                .iter()
                .map(|setup| {
                    if run.algorithm_id==setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
                        resistance::setup_dto(setup,&run.exchange_code,&run.category,&run.symbol)
                    } else {Ok(setup_dto(setup,&run.exchange_code,&run.category,&run.symbol))}
                })
                .collect()
        })
        .unwrap_or_else(||Ok(Vec::new()));
    let setups=match setups {Ok(setups)=>setups,Err(())=>return error_response(StatusCode::INTERNAL_SERVER_ERROR,"invalid_native_replay_result")};
    Json(json!({
        "offset": offset,
        "limit": limit,
        "total": run.setup_count,
        "run": run_dto(run),
        "setups": setups,
    }))
    .into_response()
}

async fn get_quality_intervals(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let Some(run_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    let Some((offset, limit)) = parse_paging(&params, 500) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_query");
    };
    let Some(snapshot) = get_run_intervals(&state.pool, run_id, offset, limit)
        .await
        .unwrap_or(None)
    else {
        return error_response(StatusCode::NOT_FOUND, "run not found");
    };
    if !snapshot.available {
        return Json(json!({
            "intervals": [],
            "offset": offset,
            "limit": limit,
            "total": 0,
            "available": false,
        }))
        .into_response();
    }
    let intervals: Vec<Value> = snapshot
        .intervals
        .iter()
        .map(|(from, to, reason)| json!({ "fromUnix": from, "toUnix": to, "reason": reason }))
        .collect();
    Json(json!({
        "intervals": intervals,
        "offset": offset,
        "limit": limit,
        "total": snapshot.total,
        "available": true,
    }))
    .into_response()
}

async fn cancel_run(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Some(run_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    match setups_db::continuous::is_service_run(&state.pool, run_id).await {
        Ok(true) => return error_response(StatusCode::CONFLICT, "continuous_owner_stop_required"),
        Ok(false) => {}
        Err(_) => return internal_error(),
    }
    let native:bool=match sqlx::query_scalar("select exists(select 1 from replay_runs where id=$1 and algorithm_id='resistance_short')").bind(run_id as i32).fetch_one(&state.pool).await {
        Ok(native)=>native,Err(_)=>return internal_error(),
    };
    if native {return resistance::cancel(&state,run_id).await;}
    match cancel_replay_run(&state.pool, run_id).await {
        Ok(None) => error_response(StatusCode::NOT_FOUND, "run not found"),
        Ok(Some(run)) => match get_run_full(&state.pool, run.id).await {
            Ok(Some(full)) => Json(json!({ "run": run_dto(&full) })).into_response(),
            _ => internal_error(),
        },
        Err(_) => internal_error(),
    }
}

async fn purge_runs(State(state): State<Arc<ReplayState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    match purge_replay_runs(&state.pool).await {
        Ok(setups_db::admission::PurgeOutcome::Active {
            active,
            queued_cancelled,
            running_cancel_requested,
        }) => (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "active_runs",
                "active": active,
                "queuedCancelled": queued_cancelled,
                "runningCancelRequested": running_cancel_requested,
            })),
        )
            .into_response(),
        Ok(setups_db::admission::PurgeOutcome::Purged {
            runs_deleted,
            batches_deleted,
            cache_deleted,
            quality_intervals_deleted,
        }) => Json(json!({
            "runsDeleted": runs_deleted,
            "batchesDeleted": batches_deleted,
            "cacheDeleted": cache_deleted,
            "qualityIntervalsDeleted": quality_intervals_deleted,
        }))
        .into_response(),
        Err(_) => internal_error(),
    }
}

#[derive(Deserialize)]
struct RenameBody {
    name: String,
}

pub(crate) fn parse_run_name(body: &str) -> Result<String, &'static str> {
    let parsed: RenameBody = serde_json::from_str(body).map_err(|_| "invalid_body")?;
    let name = parsed.name.trim();
    if name.is_empty() {
        return Err("Имя запуска не должно быть пустым");
    }
    if name.chars().count() > 120 {
        return Err("Имя запуска не должно превышать 120 символов");
    }
    Ok(name.to_string())
}

async fn rename_run(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Some(run_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    let name = match parse_run_name(&body) {
        Ok(name) => name,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    match rename_replay_run(&state.pool, run_id, &name).await {
        Ok(true) => Json(json!({ "ok": true, "name": name })).into_response(),
        Ok(false) => error_response(StatusCode::NOT_FOUND, "run not found"),
        Err(_) => internal_error(),
    }
}

async fn delete_run(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Some(run_id) = parse_id(&id) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_id");
    };
    match delete_replay_run(&state.pool, run_id).await {
        Ok(None) => error_response(StatusCode::NOT_FOUND, "run not found"),
        Ok(Some(setups_db::admission::DeleteRunOutcome::Active)) => {
            error_response(StatusCode::CONFLICT, "run active")
        }
        Ok(Some(setups_db::admission::DeleteRunOutcome::Referenced))=>(StatusCode::CONFLICT,[("cache-control","no-store")],Json(json!({"error":"continuous_history_referenced","message":"Stop and drain continuous processes, then use confirmed continuous history cleanup before deleting linked history"}))).into_response(),
        Ok(Some(setups_db::admission::DeleteRunOutcome::Deleted {
            quality_intervals_deleted,
        })) => Json(json!({
            "deleted": true,
            "qualityIntervalsDeleted": quality_intervals_deleted,
        }))
        .into_response(),
        Err(_) => internal_error(),
    }
}

#[derive(Deserialize)]
struct PausedBody {
    paused: bool,
}

async fn get_replay_settings(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let stored = settings_get(&state.pool, "replay").await.unwrap_or(None);
    let paused = stored
        .as_ref()
        .and_then(|value| value.get("paused"))
        .is_some_and(|paused| *paused == Value::Bool(true));
    Json(json!({ "paused": paused })).into_response()
}

async fn put_replay_settings(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: PausedBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    let value = json!({ "paused": parsed.paused });
    if settings_set(&state.pool, "replay", &value).await.is_err() {
        return internal_error();
    }
    Json(value).into_response()
}

async fn cache_stats_handler(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    match cache_stats(&state.pool).await {
        Ok((entries, bytes)) => Json(json!({ "entries": entries, "bytes": bytes })).into_response(),
        Err(_) => internal_error(),
    }
}

async fn clear_instrument_cache(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path((exchange, category, symbol)): Path<(String, String, String)>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    match cache_clear_by_instrument(&state.pool, &exchange, &category, &symbol).await {
        Ok(removed) => Json(json!({ "removed": removed })).into_response(),
        Err(_) => internal_error(),
    }
}

async fn clear_cache_handler(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    match cache_clear_all(&state.pool).await {
        Ok(removed) => Json(json!({ "removed": removed })).into_response(),
        Err(_) => internal_error(),
    }
}

pub fn replay_router(state: Arc<ReplayState>) -> Router {
    replay_router_with_selector(state, replay_selection)
}

#[cfg(feature = "replay-test-support")]
pub fn fixture_replay_router(state: Arc<ReplayState>) -> Router {
    replay_router_with_selector(state, |body: &ReplayRequestBody| {
        if let Some(id) = body.algorithm_id.as_deref()
            && let Some(entry) = crate::controls::ModuleRegistration::find(crate::controls::FIXTURE_MODULES, id)
        {
            return Ok((entry.replay.identity, ReplayAdapter::Module(entry)));
        }
        replay_selection(body)
    })
}

fn replay_router_with_selector(state: Arc<ReplayState>, select: impl ReplaySelector) -> Router {
    Router::new()
        .route(
            "/v1/replay-runs",
            post(move |state, headers, body| create_replay_runs(state, headers, body, select)).get(list_replay_runs),
        )
        .route("/v1/replay-runs/purge", post(purge_runs))
        .route("/v1/replay-preflight", post(move |state, headers, body| preflight_replay(state, headers, body, select)))
        .route(
            "/v1/replay-runs/{id}",
            get(get_replay_run).patch(rename_run).delete(delete_run),
        )
        .route("/v1/replay-runs/{id}/cancel", post(cancel_run))
        .route(
            "/v1/replay-runs/{id}/quality-intervals",
            get(get_quality_intervals),
        )
        .route(
            "/v1/settings/replay",
            get(get_replay_settings).put(put_replay_settings),
        )
        .route("/v1/replay-cache/stats", get(cache_stats_handler))
        .route(
            "/v1/replay-cache/{exchange}/{category}/{symbol}",
            delete(clear_instrument_cache),
        )
        .route("/v1/replay-cache", delete(clear_cache_handler))
        .with_state(state)
}

fn ceil_to_minute(value: i64) -> Option<i64> {
    value.checked_add((60 - value.rem_euclid(60)) % 60)
}

pub(crate) fn validate_coverage(
    coverage: &setups_mdclient::CoverageRangeDto,
    instrument_id: i64,
    from_unix: i64,
    to_unix: i64,
    split_unix: i64,
) -> bool {
    if from_unix >= to_unix || !(from_unix..=to_unix).contains(&split_unix) {
        return false;
    }
    let (Some(from), Some(to), Some(split)) = (
        ceil_to_minute(from_unix),
        ceil_to_minute(to_unix),
        ceil_to_minute(split_unix),
    ) else {
        return false;
    };
    let Some(duration) = to.checked_sub(from) else {
        return false;
    };
    let counters = [
        coverage.expected_minutes,
        coverage.present_minutes,
        coverage.missing_minutes,
        coverage.verified_minutes,
        coverage.warmup_expected_minutes,
        coverage.warmup_present_minutes,
        coverage.signal_expected_minutes,
        coverage.signal_present_minutes,
        coverage.gap_count,
    ];
    if coverage.instrument_id != instrument_id
        || coverage.from_unix != from
        || coverage.to_unix != to
        || coverage.split_unix != split
        || coverage.gaps.len() > 50
        || counters.iter().any(|value| *value < 0)
        || coverage.expected_minutes != duration / 60
        || coverage.present_minutes > coverage.expected_minutes
        || coverage.warmup_expected_minutes != (split - from) / 60
        || coverage.signal_expected_minutes != (to - split) / 60
        || coverage.warmup_present_minutes > coverage.warmup_expected_minutes
        || coverage.signal_present_minutes > coverage.signal_expected_minutes
        || coverage.present_minutes
            != coverage.warmup_present_minutes + coverage.signal_present_minutes
        || coverage.offset != 0
        || coverage.limit != 50
        || coverage.gaps.len() as i64 != coverage.gap_count.min(50)
        || chrono::DateTime::parse_from_rfc3339(&coverage.checked_at).is_err()
    {
        return false;
    }
    // no_trade is not an OHLCV candle. The producer's raw gap page includes
    // both verified no-trade minutes and still-unknown missing minutes.
    let raw_missing = coverage.expected_minutes - coverage.present_minutes;
    let warmup_missing = coverage.warmup_expected_minutes - coverage.warmup_present_minutes;
    let signal_missing = coverage.signal_expected_minutes - coverage.signal_present_minutes;
    if coverage.verified_minutes > raw_missing
        || coverage.missing_minutes != raw_missing - coverage.verified_minutes
        || (coverage.gap_count == 0) != (raw_missing == 0)
        || coverage.gap_count > raw_missing
        || coverage.gap_count > coverage.present_minutes + 1
    {
        return false;
    }
    let mut page_missing = 0;
    let mut page_warmup_missing = 0;
    for (index, gap) in coverage.gaps.iter().enumerate() {
        if gap.from_unix % 60 != 0
            || gap.to_unix % 60 != 0
            || gap.from_unix < from
            || gap.to_unix > to
            || gap.from_unix >= gap.to_unix
            || (index > 0 && gap.from_unix < coverage.gaps[index - 1].to_unix)
        {
            return false;
        }
        page_missing += (gap.to_unix - gap.from_unix) / 60;
        page_warmup_missing += (gap.to_unix.min(split) - gap.from_unix.min(split)) / 60;
    }
    let page_signal_missing = page_missing - page_warmup_missing;
    let remaining_gaps = coverage.gap_count - coverage.gaps.len() as i64;
    page_missing + remaining_gaps <= raw_missing
        && page_warmup_missing <= warmup_missing
        && page_signal_missing <= signal_missing
        && (remaining_gaps > 0
            || (page_missing == raw_missing
                && page_warmup_missing == warmup_missing
                && page_signal_missing == signal_missing))
}

struct PreflightItem {
    exchange: String,
    category: String,
    symbol: String,
    cache_hit: bool,
    status: &'static str,
    computed_at: Option<String>,
    quality: Option<Value>,
    setup_count: Option<i64>,
    coverage: Option<Value>,
    error: Option<&'static str>,
}

enum PreflightOutcome {
    NotFound,
    Ready(setups_mdclient::CoverageRangeDto),
    Invalid,
    Unavailable,
}

fn valid_directional_instrument(input: &InstrumentBody) -> bool {
    [&input.exchange, &input.category, &input.symbol].iter().all(|s| {
        !s.trim().is_empty() && s.len() <= 128 && !s.chars().any(|c| c.is_control() || c == '/')
    })
}

fn directional_warmup_frames(params: &Value, identity: AlgorithmIdentity, side: TradeDirection, from: i64)
    -> Result<Vec<setups_indicators::TriangleWarmupFrame>, &'static str> {
    let frames = match side {
        TradeDirection::Long => VersionedTrianglesParams::<true>::decode(
            identity.algorithm_id, identity.version, params.clone())
            .map_err(|_| "invalid_params")?.indicator_params().warmup_frames(from),
        TradeDirection::Short => VersionedTrianglesParams::<false>::decode(
            identity.algorithm_id, identity.version, params.clone())
            .map_err(|_| "invalid_params")?.indicator_params().warmup_frames(from),
    }
    .map_err(|_| "invalid_params")?;
    Ok(frames)
}

fn directional_required_history(params: &Value, identity: AlgorithmIdentity, side: TradeDirection, from: i64) -> Result<i64, &'static str> {
    let frames = directional_warmup_frames(params, identity, side, from)?;
    frames
        .iter()
        .map(|frame| (from - frame.start_unix).max(0) / 60)
        .max()
        .ok_or("invalid_params")
}

/// Never overlay current settings or accept a client work estimate.
pub(crate) async fn confirm_directional_replay(
    state: &ReplayState, body: ReplayRequestBody,
) -> Result<Vec<setups_db::ReplayRun>, QueueError> {
    use crate::optimization::snapshot::resistance::exact::{DirectionalPreflight, ExactSnapshot};
    use setups_db::admission::DirectionalInput;
    let invalid = || QueueError::Json("invalid_directional_confirmation".into());
    let first = body.instruments.first().ok_or_else(invalid)?;
    let (schema, side) = directional_replay(&body).ok_or_else(invalid)?;
    let identity = schema.identity;
    if body.algorithm_version.as_deref() != Some(identity.version) { return Err(invalid()); }
    if body.async_run != Some(true) || body.instruments.len() > 1000 { return Err(invalid()); }
    let submitted = body.params.ok_or_else(invalid)?;
    let bad_params = || QueueError::Json("invalid_request".into());
    let bounded_start = |params: &Value, from: i64| -> Result<i64, QueueError> {
        let frames = directional_warmup_frames(params, identity, side, from)
            .map_err(|_| QueueError::Json("invalid_directional_warmup".into()))?;
        frames
            .iter()
            .map(|frame| frame.start_unix)
            .min()
            .ok_or_else(|| QueueError::Json("invalid_directional_warmup".into()))
    };
    let params = schema.decode(submitted.clone()).map_err(|_| bad_params())?;
    // JSON.stringify sends integral floats as integers. Restore the typed preview
    // before cache lookup, but never fill missing fields on confirmation.
    let fields = submitted.as_object().ok_or_else(bad_params)?;
    if params.as_object().is_none_or(|typed| typed.len() != fields.len() || typed.iter().any(|(key, value)| {
        fields.get(key).is_none_or(|raw| raw != value && !(value.is_f64() && raw.is_i64()
            && raw.as_i64().is_some_and(|n| n.unsigned_abs() < (1 << 53)) && raw.as_f64() == value.as_f64()))
    })) { return Err(bad_params()); }
    let mut seen = std::collections::HashSet::new();
    let mut instruments = Vec::with_capacity(body.instruments.len());
    let mut targets = Vec::with_capacity(body.instruments.len());
    for input in &body.instruments {
        if !valid_directional_instrument(input) || input.exchange != first.exchange || input.category != first.category
            || !seen.insert(&input.symbol) { return Err(invalid()); }
        instruments.push(setups_optimizer::StudyInstrument {
            exchange: input.exchange.clone(), category: input.category.clone(), symbol: input.symbol.clone(),
        });
        targets.push(AdmissionInstrument {
            exchange: input.exchange.clone(), category: input.category.clone(), symbol: input.symbol.clone(),
        });
    }

    // Retry once if the hit disappeared before the locked recheck. HTTP never owns a queue lock.
    for _ in 0..2 {
        let outcomes = ExactSnapshot::directional_preflights(&state.pool,
            (identity.algorithm_id, identity.version, side), &params, &instruments, body.from_unix..body.to_unix,
            &state.market_url, &state.market_key, &tokio_util::sync::CancellationToken::new())
            .await.map_err(|e| QueueError::Json(e.code.into()))?;
        let mut starts = Vec::with_capacity(outcomes.len());
        for outcome in outcomes {
            starts.push(match outcome.map_err(|e| QueueError::Json(e.code.into()))? {
                DirectionalPreflight::Cached(_) => DirectionalInput::Cached,
                DirectionalPreflight::Ready { .. } => DirectionalInput::Ready(bounded_start(&params, body.from_unix)?),
                DirectionalPreflight::NoUsableData => DirectionalInput::Empty,
            });
        }
        if let Some(runs) = setups_db::admission::reserve_directional_replay(&state.pool, identity, &targets,
            (body.from_unix, body.to_unix), &params, &starts, &state.limits).await? {
            return Ok(runs);
        }
    }
    Err(QueueError::Json("replay_cache_changed_repeat_preflight".into()))
}

async fn directional_preflight(state: &ReplayState, body: &ReplayRequestBody,
    schema: AlgorithmDescription, side: TradeDirection) -> Response {
    use crate::optimization::snapshot::resistance::exact::ExactSnapshot;

    let AlgorithmIdentity { algorithm_id, version } = schema.identity;
    let bad = |code| error_response(StatusCode::BAD_REQUEST, code);
    if !(1..=1000).contains(&body.instruments.len()) { return bad("invalid_body"); }
    if body.algorithm_version.as_deref().is_some_and(|v| v != version) {
        return bad("algorithm_version_changed_repeat_preflight");
    }
    let mut seen = std::collections::HashSet::new();
    let mut instruments = Vec::with_capacity(body.instruments.len());
    for input in &body.instruments {
        if !valid_directional_instrument(input) { return bad("invalid_instrument"); }
        if !seen.insert((&input.exchange, &input.category, &input.symbol)) { return bad("invalid_body"); }
        instruments.push(setups_optimizer::StudyInstrument {
            exchange: input.exchange.clone(), category: input.category.clone(), symbol: input.symbol.clone(),
        });
    }
    let (from, to) = (body.from_unix, body.to_unix);
    let mut params = schema.defaults();
    // Only legacy v1 previews inherit matching fixed settings.
    let stored = if version == "1" {
        let Ok(value) = settings_get(&state.pool, &format!("algorithm:{algorithm_id}")).await else {
            return internal_error();
        };
        value.filter(|v| v.get("algorithmVersion").is_none_or(|version| version == "1"))
    } else { None };
    for overlay in [stored.as_ref().and_then(|v| v.get("params")), body.params.as_ref()].into_iter().flatten() {
        if !overlay.is_object() { return bad("invalid_params"); }
        merge_objects(&mut params, overlay);
    }
    let Ok(params) = schema.decode(params) else {
        return bad("invalid_params");
    };
    let outcomes = match ExactSnapshot::directional_preflights(
        &state.pool, (algorithm_id, version, side), &params, &instruments,
        from..to, &state.market_url, &state.market_key, &tokio_util::sync::CancellationToken::new(),
    ).await {
        Ok(items) => items,
        Err(e) if e.code == "invalid_request" => return bad("invalid_request"),
        Err(_) => return internal_error(),
    };
    let mut results = Vec::with_capacity(instruments.len());
    for (instrument, outcome) in instruments.iter().zip(outcomes) {
        results.push(directional_item(instrument, outcome));
    }
    let first = &instruments[0];
    let required_history = match directional_required_history(&params, schema.identity, side, from) {
        Ok(value) => value,
        Err(code) => return bad(code),
    };
    let can_run = instruments.iter().all(|i| i.exchange == first.exchange && i.category == first.category)
        && results.iter().any(|item| matches!(item["status"].as_str(), Some("cached" | "ready")))
        && results.iter().all(|item| matches!(item["status"].as_str(), Some("cached" | "ready" | "no_usable_data")));
    Json(json!({
        "checkedAt": iso8601(&Utc::now()), "algorithmId": algorithm_id, "algorithmVersion": version,
        "params": params, "fromUnix": from, "toUnix": to, "requiredHistoryMinutes": required_history,
        "requiredHistory": "bounded_saved_frames", "canRun": can_run, "results": results,
        "request": {"instruments": instruments, "algorithmId": algorithm_id, "algorithmVersion": version,
            "params": params, "fromUnix": from, "toUnix": to, "async": true}
    })).into_response()
}

fn directional_item(instrument: &setups_optimizer::StudyInstrument,
    outcome: Result<crate::optimization::snapshot::resistance::exact::DirectionalPreflight, crate::optimization::JobError>) -> Value {
    use crate::optimization::snapshot::resistance::exact::DirectionalPreflight;
    let mut item = json!(instrument);
    item["cacheHit"] = json!(false);
    item["coverage"] = Value::Null;
    item["error"] = Value::Null;
    match outcome {
        Ok(DirectionalPreflight::Cached(hit)) => {
            item["cacheHit"] = json!(true);
            item["status"] = json!("cached");
            item["computedAt"] = json!(iso8601(&hit.computed_at));
            item["quality"] = hit.quality.unwrap_or(Value::Null);
            item["setupCount"] = json!(hit.setup_count);
        }
        Ok(DirectionalPreflight::Ready { canonical_start, warmup_minutes, work_minutes, coverage }) => {
            item["status"] = json!("ready");
            item["coverage"] = json!(coverage);
            item["coverage"]["canonicalStart"] = json!(canonical_start);
            item["warmupMinutes"] = json!(warmup_minutes);
            item["workMinutes"] = json!(work_minutes);
        }
        Ok(DirectionalPreflight::NoUsableData) => item["status"] = json!("no_usable_data"),
        Err(e) => {
            item["status"] = json!(if e.code == "instrument_not_found" { "not_found" } else { "unavailable" });
            item["error"] = json!(e.code);
        }
    }
    item
}

async fn preflight_replay(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    body: String,
    select: impl ReplaySelector,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: ReplayRequestBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    if let Some((schema, side)) = directional_replay(&parsed) {
        return directional_preflight(&state, &parsed, schema, side).await;
    }
    let prepared = match select(&parsed) {
        Err(code) => return error_response(StatusCode::BAD_REQUEST, code),
        Ok((_, ReplayAdapter::Resistance)) => return resistance::preflight(&state, &parsed).await,
        Ok((identity, adapter)) => prepare_replay_request(&state.pool, &parsed, identity, adapter).await,
    };
    let prepared = match prepared {
        Ok(Ok(prepared)) => prepared,
        Ok(Err(message)) => return error_response(StatusCode::BAD_REQUEST, &message),
        Err(_) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
    };
    match run_preflight(&state, &prepared).await {
        Ok(value) => Json(value).into_response(),
        Err(_) => error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
    }
}

async fn run_preflight(state: &ReplayState, prepared: &PreparedReplay) -> Result<Value, DbError> {
    let (params_json, required_history_minutes) = match &prepared.params {
        PreparedReplayParams::Numeric(params) => (serde_json::to_value(params).unwrap_or(Value::Null), i64::from(params.baseline_long_days()) * 1440),
        #[cfg(feature = "replay-test-support")]
        PreparedReplayParams::Module { json, warmup_minutes, .. } => (json.clone(), *warmup_minutes),
    };
    let AlgorithmIdentity { algorithm_id, version: algorithm_version } = prepared.identity;
    let keys: Vec<String> = prepared
        .instruments
        .iter()
        .map(|instrument| match &prepared.params {
            PreparedReplayParams::Numeric(params) => setups_db::canonical_cache_key(&setups_db::CacheQuery {
                exchange_code: instrument.exchange.clone(),
                category: instrument.category.clone(),
                symbol: instrument.symbol.clone(),
                algorithm_id: algorithm_id.into(),
                algorithm_version: algorithm_version.into(),
                params: params.clone(),
                from_unix: prepared.from_unix,
                to_unix: prepared.to_unix,
            }),
            #[cfg(feature = "replay-test-support")]
            PreparedReplayParams::Module { json, .. } => setups_db::module_replay_cache_key(
                (algorithm_id, algorithm_version), (&instrument.exchange, &instrument.category, &instrument.symbol),
                (prepared.from_unix, prepared.to_unix), json.clone(),
            ),
        })
        .collect();
    let cached = setups_db::runs::preflight_cache_metadata(&state.pool, &keys).await?;
    let by_key: HashMap<String, &setups_db::runs::PreflightCacheEntry> = cached
        .iter()
        .map(|entry| (entry.cache_key.clone(), entry))
        .collect();
    let mut items: Vec<PreflightItem> = prepared
        .instruments
        .iter()
        .enumerate()
        .map(|(index, instrument)| {
            let instrument_item =
                |cache_hit, status, computed_at, quality, setup_count, coverage, error| {
                    PreflightItem {
                        exchange: instrument.exchange.clone(),
                        category: instrument.category.clone(),
                        symbol: instrument.symbol.clone(),
                        cache_hit,
                        status,
                        computed_at,
                        quality,
                        setup_count,
                        coverage,
                        error,
                    }
                };
            match by_key.get(&keys[index]) {
                Some(entry) => instrument_item(
                    true,
                    "cached",
                    Some(iso8601(&entry.computed_at)),
                    entry.quality.clone(),
                    Some(entry.setup_count),
                    None,
                    None,
                ),
                None => instrument_item(
                    false,
                    "unavailable",
                    None,
                    None,
                    None,
                    None,
                    Some("market_data_unavailable"),
                ),
            }
        })
        .collect();
    let miss_indices: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(_, item)| !item.cache_hit)
        .map(|(index, _)| index)
        .collect();
    if !miss_indices.is_empty() {
        let catalog_result = MarketDataClient::new(&state.market_url, &state.market_key)
            .instruments()
            .await;
        if let Ok(catalog) = catalog_result {
            let identities: HashMap<(String, String, String), i64> = catalog
                .iter()
                .map(|item| {
                    (
                        (
                            item.exchange.clone(),
                            item.category.clone(),
                            item.symbol.clone(),
                        ),
                        item.id,
                    )
                })
                .collect();
            let from_unix = prepared.from_unix - required_history_minutes * 60;
            let to_unix = prepared.to_unix;
            let split_unix = prepared.from_unix;
            let chunk_count = miss_indices.len().min(4);
            let chunk_size = miss_indices.len().div_ceil(chunk_count);
            let mut handles = Vec::new();
            for chunk in miss_indices.chunks(chunk_size) {
                let market_url = state.market_url.clone();
                let market_key = state.market_key.clone();
                let identities = identities.clone();
                let requests: Vec<(usize, (String, String, String))> = chunk
                    .iter()
                    .map(|&index| {
                        let item = &items[index];
                        (
                            index,
                            (
                                item.exchange.clone(),
                                item.category.clone(),
                                item.symbol.clone(),
                            ),
                        )
                    })
                    .collect();
                handles.push(tokio::spawn(async move {
                    let client = MarketDataClient::new(&market_url, &market_key);
                    let mut outcomes = Vec::new();
                    for (index, identity) in requests {
                        let outcome = match identities.get(&identity) {
                            None => PreflightOutcome::NotFound,
                            Some(&instrument_id) => match client
                                .coverage_range(
                                    instrument_id,
                                    from_unix,
                                    to_unix,
                                    split_unix,
                                    0,
                                    50,
                                )
                                .await
                            {
                                Ok(coverage) => {
                                    if validate_coverage(
                                        &coverage,
                                        instrument_id,
                                        from_unix,
                                        to_unix,
                                        split_unix,
                                    ) {
                                        PreflightOutcome::Ready(coverage)
                                    } else {
                                        PreflightOutcome::Invalid
                                    }
                                }
                                Err(setups_mdclient::MdClientError::Http {
                                    status: 404, ..
                                }) => PreflightOutcome::NotFound,
                                Err(_) => PreflightOutcome::Unavailable,
                            },
                        };
                        outcomes.push((index, outcome));
                    }
                    outcomes
                }));
            }
            for handle in handles {
                let Ok(outcomes) = handle.await else {
                    continue;
                };
                for (index, outcome) in outcomes {
                    let item = &mut items[index];
                    match outcome {
                        PreflightOutcome::NotFound => {
                            item.status = "not_found";
                            item.error = Some("instrument_not_found");
                        }
                        PreflightOutcome::Ready(coverage) => {
                            item.status = "ready";
                            item.coverage =
                                Some(serde_json::to_value(&coverage).unwrap_or(Value::Null));
                            item.error = None;
                        }
                        PreflightOutcome::Invalid => {
                            item.error = Some("invalid_coverage_response");
                        }
                        PreflightOutcome::Unavailable => {}
                    }
                }
            }
        }
    }
    let can_run = items
        .iter()
        .all(|item| item.status == "cached" || item.status == "ready");
    let results: Vec<Value> = items
        .iter()
        .map(|item| {
            let mut value = json!({
                "exchange": item.exchange,
                "category": item.category,
                "symbol": item.symbol,
                "cacheHit": item.cache_hit,
                "status": item.status,
            });
            let object = value.as_object_mut().expect("object literal");
            if let Some(computed_at) = &item.computed_at {
                object.insert("computedAt".into(), json!(computed_at));
            }
            if item.cache_hit {
                object.insert(
                    "quality".into(),
                    item.quality.clone().unwrap_or(Value::Null),
                );
            }
            if let Some(setup_count) = item.setup_count {
                object.insert("setupCount".into(), json!(setup_count));
            }
            if let Some(coverage) = &item.coverage {
                object.insert("coverage".into(), coverage.clone());
            }
            if let Some(error) = item.error {
                object.insert("error".into(), json!(error));
            }
            value
        })
        .collect();
    Ok(json!({
        "checkedAt": iso8601(&Utc::now()),
        "algorithmVersion": algorithm_version,
        "requiredHistoryMinutes": required_history_minutes,
        "canRun": can_run,
        "request": {
            "instruments": prepared.instruments.iter().map(|instrument| json!({
                "exchange": instrument.exchange,
                "category": instrument.category,
                "symbol": instrument.symbol,
            })).collect::<Vec<_>>(),
            "fromUnix": prepared.from_unix,
            "toUnix": prepared.to_unix,
            "algorithmId": algorithm_id,
            "algorithmVersion": algorithm_version,
            "params": params_json,
            "async": true,
        },
        "results": results,
    }))
}

#[cfg(test)]
mod tests {
    #[test]
    fn replay_routes_cover_current_registry_without_legacy_or_unknown_ids() {
        let request = |id: &str| serde_json::from_value::<ReplayRequestBody>(json!({
            "algorithmId":id, "instruments":[{"exchange":"bybit","category":"linear","symbol":"TEST"}],
            "fromUnix":60, "toUnix":120
        })).unwrap();
        let mut seen = std::collections::HashSet::new();
        for identity in parameter_metadata::actual_algorithms() {
            let id = identity.algorithm_id;
            assert!(seen.insert(id));
            let body = request(id);
            if let Some((schema, side)) = directional_replay(&body) {
                assert_eq!(schema.identity, identity);
                assert_eq!(json!(side), json!(parameter_metadata::algorithm_direction(id).unwrap()));
                assert_eq!(schema.decode(schema.defaults()).unwrap(), schema.defaults());
                assert!(replay_selection(&body).is_err());
            } else {
                let (resolved, adapter) = replay_selection(&body).unwrap();
                assert_eq!(resolved, identity);
                if identity == parameter_metadata::RESISTANCE_SHORT_IDENTITY {
                    assert!(matches!(adapter, ReplayAdapter::Resistance));
                } else {
                    assert!(parameter_metadata::numeric_parameters(id).is_some());
                    assert!(matches!(adapter, ReplayAdapter::Numeric));
                }
            }
        }
        assert_eq!(seen.len(), 5);
        for id in ["triangles", "unknown-algorithm", "triangles_bullish@1"] {
            let body = request(id);
            assert!(directional_replay(&body).is_none());
            assert_eq!(replay_selection(&body).err(), Some("unknown_algorithm"));
        }
    }

    #[test]
    fn replay_fixture_preflight_inputs_share_defaults_and_warmup_contract() {
        use setups_detector::replay_test_support::FIXTURE;
        use serde_json::json;

        let mut effective = (FIXTURE.defaults)();
        super::merge_objects(&mut effective, &json!({"warmupMinutes": 6}));
        super::merge_objects(&mut effective, &json!({"warmupMinutes": 7}));
        assert_eq!(effective, (FIXTURE.defaults)());
        assert_eq!((FIXTURE.warmup_minutes)(&effective), Ok(7));
        assert!(super::replay_selection(&serde_json::from_value(json!({
            "algorithmId": FIXTURE.identity.algorithm_id, "algorithmVersion": FIXTURE.identity.version,
            "instruments": [{"exchange":"bybit","category":"linear","symbol":"TEST"}],
            "fromUnix": 60, "toUnix": 121
        })).unwrap()).is_err());
        super::merge_objects(&mut effective, &json!({"warmupMinutes": "7"}));
        assert_eq!((FIXTURE.warmup_minutes)(&effective), Err("invalid_fixture_warmup"));
    }

    #[test]
    fn directional_warmup_uses_the_exact_v1_or_v2_schema_for_both_sides() {
        let from = 1_800_000_000;
        for (id, side) in [
            ("triangles_bullish", TradeDirection::Long),
            ("triangles_bearish", TradeDirection::Short),
        ] {
            let v1 = parameter_metadata::algorithm_description(id, "1").unwrap();
            let v2 = parameter_metadata::algorithm_description(id, "2").unwrap();
            let v1_params = v1.decode(v1.defaults()).unwrap();
            let v2_params = v2.decode(v2.defaults()).unwrap();
            assert!(!directional_warmup_frames(&v1_params, v1.identity, side, from).unwrap().is_empty());
            assert!(!directional_warmup_frames(&v2_params, v2.identity, side, from).unwrap().is_empty());
            assert!(directional_warmup_frames(&v2_params, v1.identity, side, from).is_err());
            assert!(directional_warmup_frames(&v1_params, v2.identity, side, from).is_err());
        }
    }
    use super::*;

    #[test]
    fn run_name_validation_trims_and_counts_unicode_characters() {
        assert_eq!(
            parse_run_name(r#"{"name":"  Мой запуск \t"}"#),
            Ok("Мой запуск".into())
        );
        let name = "Я".repeat(120);
        assert_eq!(
            parse_run_name(&json!({ "name": name }).to_string()),
            Ok(name)
        );
        assert!(parse_run_name(&json!({ "name": "Я".repeat(121) }).to_string()).is_err());
        for body in [
            r#"{"name":" \t\n"}"#,
            r#"{}"#,
            r#"{"name":null}"#,
            r#"{"name":42}"#,
            "not-json",
        ] {
            assert!(parse_run_name(body).is_err());
        }
    }

    fn sample_coverage() -> setups_mdclient::CoverageRangeDto {
        setups_mdclient::CoverageRangeDto {
            instrument_id: 7,
            from_unix: 0,
            to_unix: 600,
            split_unix: 300,
            expected_minutes: 10,
            present_minutes: 8,
            missing_minutes: 2,
            verified_minutes: 0,
            warmup_expected_minutes: 5,
            warmup_present_minutes: 4,
            signal_expected_minutes: 5,
            signal_present_minutes: 4,
            gaps: vec![
                setups_mdclient::CoverageGap {
                    from_unix: 120,
                    to_unix: 180,
                },
                setups_mdclient::CoverageGap {
                    from_unix: 420,
                    to_unix: 480,
                },
            ],
            gap_count: 2,
            offset: 0,
            limit: 50,
            checked_at: "2026-01-01T00:00:00Z".to_string(),
        }
    }

    #[test]
    fn coverage_validation_accepts_consistent_response() {
        let coverage = sample_coverage();
        assert!(validate_coverage(&coverage, 7, 0, 600, 300));
    }

    #[test]
    fn coverage_validation_accepts_verified_no_trade_incident_aggregates() {
        // Actual Nov17 preflight counters for 4STOCK/AGI/HAJIMI and DUOL/FISV/FN.
        // Gap geometry is representative, not a claim about production timestamps.
        for (present, verified, missing, warmup_present, gap_lengths) in [
            (39_421, 5_219, 0, 14_941, vec![5_219]),
            (14_789, 29_460, 391, 0, vec![29_456, 79, 79, 79, 79, 79]),
        ] {
            let from = 1_792_195_200;
            let split = 1_793_404_800;
            let to = 1_794_873_600;
            let mut next = from;
            let gaps: Vec<_> = gap_lengths
                .into_iter()
                .map(|minutes| {
                    let gap = json!({"fromUnix": next, "toUnix": next + minutes * 60});
                    next += (minutes + 1) * 60;
                    gap
                })
                .collect();
            let coverage: setups_mdclient::CoverageRangeDto = serde_json::from_value(json!({
                "instrumentId": 7, "fromUnix": from, "toUnix": to, "splitUnix": split,
                "expectedMinutes": 44_640, "presentMinutes": present,
                "verifiedMinutes": verified, "missingMinutes": missing,
                "warmupExpectedMinutes": 20_160, "warmupPresentMinutes": warmup_present,
                "signalExpectedMinutes": 24_480, "signalPresentMinutes": present - warmup_present,
                "gapCount": gaps.len(), "gaps": gaps, "offset": 0, "limit": 50,
                "checkedAt": "2026-11-17T09:48:00Z"
            }))
            .unwrap();
            assert!(
                validate_coverage(&coverage, 7, from, to, split),
                "valid present={present}, verified={verified}, unknown missing={missing}"
            );
            assert_eq!(
                serde_json::to_value(&coverage).unwrap()["verifiedMinutes"],
                verified,
                "the preflight response must preserve the producer's separate no-trade count"
            );
        }
    }

    #[test]
    fn coverage_validation_rejects_invariant_violations() {
        let mut coverage = sample_coverage();
        coverage.from_unix = 1;
        assert!(!validate_coverage(&coverage, 7, 0, 600, 300));

        let mut coverage = sample_coverage();
        coverage.missing_minutes = 3;
        assert!(!validate_coverage(&coverage, 7, 0, 600, 300));

        let mut coverage = sample_coverage();
        coverage.gaps = vec![
            setups_mdclient::CoverageGap {
                from_unix: 120,
                to_unix: 300,
            },
            setups_mdclient::CoverageGap {
                from_unix: 240,
                to_unix: 360,
            },
        ];
        assert!(!validate_coverage(&coverage, 7, 0, 600, 300));

        let mut coverage = sample_coverage();
        coverage.gap_count = 0;
        assert!(!validate_coverage(&coverage, 7, 0, 600, 300));

        let mut coverage = sample_coverage();
        coverage.instrument_id = 8;
        assert!(!validate_coverage(&coverage, 7, 0, 600, 300));

        let mut coverage = sample_coverage();
        coverage.present_minutes = 9;
        coverage.warmup_present_minutes = 5;
        coverage.signal_present_minutes = 4;
        assert!(!validate_coverage(&coverage, 7, 0, 600, 300));
    }

    #[test]
    fn coverage_validation_keeps_strict_counter_and_raw_gap_accounting() {
        let payload = serde_json::to_value(sample_coverage()).unwrap();
        for field in [
            "expectedMinutes",
            "presentMinutes",
            "missingMinutes",
            "verifiedMinutes",
            "warmupExpectedMinutes",
            "warmupPresentMinutes",
            "signalExpectedMinutes",
            "signalPresentMinutes",
            "gapCount",
        ] {
            let mut changed = payload.clone();
            changed[field] = json!(-1);
            let coverage = serde_json::from_value(changed).unwrap();
            assert!(
                !validate_coverage(&coverage, 7, 0, 600, 300),
                "negative {field}"
            );
        }
        for (field, value) in [
            ("verifiedMinutes", 3),
            ("verifiedMinutes", i64::MAX),
            ("missingMinutes", i64::MAX),
            ("presentMinutes", i64::MAX),
            ("warmupPresentMinutes", i64::MAX),
            ("signalPresentMinutes", i64::MAX),
            ("gapCount", i64::MAX),
            ("offset", 1),
            ("limit", 51),
        ] {
            let mut changed = payload.clone();
            changed[field] = json!(value);
            let coverage = serde_json::from_value(changed).unwrap();
            assert!(
                !validate_coverage(&coverage, 7, 0, 600, 300),
                "invalid {field}={value}"
            );
        }
        let mut missing_field = payload;
        missing_field
            .as_object_mut()
            .unwrap()
            .remove("verifiedMinutes");
        assert!(
            serde_json::from_value::<setups_mdclient::CoverageRangeDto>(missing_field).is_err(),
            "a missing producer counter must not silently default to zero"
        );
        let mut coverage = sample_coverage();
        coverage.verified_minutes = 1;
        coverage.missing_minutes = 1;
        assert!(validate_coverage(&coverage, 7, 0, 600, 300));
        coverage.gaps[0].to_unix += 60;
        assert!(
            !validate_coverage(&coverage, 7, 0, 600, 300),
            "raw gap duration overcount"
        );
        let mut coverage = sample_coverage();
        coverage.warmup_present_minutes = 3;
        coverage.signal_present_minutes = 5;
        assert!(
            !validate_coverage(&coverage, 7, 0, 600, 300),
            "raw gaps contradict warmup/signal partition"
        );
        let mut coverage = sample_coverage();
        coverage.checked_at = "not-a-timestamp".into();
        assert!(!validate_coverage(&coverage, 7, 0, 600, 300));
    }

    #[test]
    fn coverage_validation_accepts_empty_complete_and_paginated_raw_gaps() {
        let mut coverage = sample_coverage();
        coverage.present_minutes = 0;
        coverage.warmup_present_minutes = 0;
        coverage.signal_present_minutes = 0;
        coverage.verified_minutes = 10;
        coverage.missing_minutes = 0;
        coverage.gaps = vec![setups_mdclient::CoverageGap {
            from_unix: 0,
            to_unix: 600,
        }];
        coverage.gap_count = 1;
        assert!(
            validate_coverage(&coverage, 7, 0, 600, 300),
            "entirely verified absence is still one raw gap"
        );
        coverage.verified_minutes = 0;
        coverage.missing_minutes = 10;
        assert!(
            validate_coverage(&coverage, 7, 0, 600, 300),
            "unknown history remains a valid partial preflight"
        );
        coverage.present_minutes = 10;
        coverage.warmup_present_minutes = 5;
        coverage.signal_present_minutes = 5;
        coverage.missing_minutes = 0;
        coverage.gaps.clear();
        coverage.gap_count = 0;
        assert!(validate_coverage(&coverage, 7, 0, 600, 300));
        coverage.to_unix = 12_000;
        coverage.split_unix = 6_000;
        coverage.expected_minutes = 200;
        coverage.present_minutes = 140;
        coverage.verified_minutes = 60;
        coverage.warmup_expected_minutes = 100;
        coverage.warmup_present_minutes = 50;
        coverage.signal_expected_minutes = 100;
        coverage.signal_present_minutes = 90;
        coverage.gaps = (0..50)
            .map(|index| setups_mdclient::CoverageGap {
                from_unix: index * 120,
                to_unix: index * 120 + 60,
            })
            .collect();
        coverage.gap_count = 60;
        assert!(
            validate_coverage(&coverage, 7, 0, 12_000, 6_000),
            "a bounded page need not contain every raw gap"
        );
        coverage.gap_count = 61;
        assert!(
            !validate_coverage(&coverage, 7, 0, 12_000, 6_000),
            "unseen gaps need at least one minute each"
        );
    }

    #[test]
    fn coverage_validation_normalizes_negative_utc_and_rejects_overflow_without_panicking() {
        let mut coverage = sample_coverage();
        coverage.from_unix -= 600;
        coverage.to_unix -= 600;
        coverage.split_unix -= 600;
        for gap in &mut coverage.gaps {
            gap.from_unix -= 600;
            gap.to_unix -= 600;
        }
        assert!(validate_coverage(&coverage, 7, -601, -1, -301));
        for (from, to, split) in [
            (i64::MIN, i64::MAX, 0),
            (i64::MIN, 0, -300),
            (0, i64::MAX, 300),
            (600, 0, 300),
            (0, 600, 601),
        ] {
            assert!(!validate_coverage(&coverage, 7, from, to, split));
        }
    }

    fn params_with(overlay: Value) -> SpikeParams {
        let mut value = serde_json::to_value(SpikeParams::default()).expect("default params");
        merge_objects(&mut value, &overlay);
        serde_json::from_value(value).expect("merged params")
    }

    #[test]
    fn validation_rules_match_ts() {
        assert_eq!(validate_spike_params(&SpikeParams::default()), None);
        assert_eq!(
            validate_spike_params(&params_with(json!({ "priceGrowthPct": "1001" }))),
            Some("Порог вне допустимого диапазона")
        );
        assert_eq!(
            validate_spike_params(&params_with(json!({ "volumeMultiplier": "0" }))),
            Some("Порог вне допустимого диапазона")
        );
        assert_eq!(
            validate_spike_params(&params_with(json!({ "maxGapPercent": "100.5" }))),
            Some("Порог вне допустимого диапазона")
        );
        assert_eq!(
            validate_spike_params(&params_with(json!({
                "baselineShortDays": 90,
                "baselineLongDays": 30
            }))),
            Some("Короткая база не должна превышать длинную")
        );
        assert_eq!(
            validate_spike_params(&params_with(json!({
                "windowMinutes": 1440,
                "baselineShortDays": 1
            }))),
            Some("Окно роста должно быть короче базового окна")
        );
    }

    fn drop_params_with(overlay: Value) -> SpikeDropParams {
        let mut value =
            serde_json::to_value(SpikeDropParams::default()).expect("default drop params");
        merge_objects(&mut value, &overlay);
        serde_json::from_value(value).expect("merged drop params")
    }

    #[test]
    fn drop_validation_rules_mirror_spike_with_100_cap() {
        assert_eq!(
            validate_spike_drop_params(&SpikeDropParams::default()),
            None
        );
        assert_eq!(
            validate_spike_drop_params(&drop_params_with(json!({ "priceDropPct": "100.5" }))),
            Some("Порог вне допустимого диапазона")
        );
        assert_eq!(
            validate_spike_drop_params(&drop_params_with(json!({ "volumeMultiplier": "0" }))),
            Some("Порог вне допустимого диапазона")
        );
        assert_eq!(
            validate_spike_drop_params(&drop_params_with(json!({
                "baselineShortDays": 90,
                "baselineLongDays": 30
            }))),
            Some("Короткая база не должна превышать длинную")
        );
        assert_eq!(
            validate_spike_drop_params(&drop_params_with(json!({
                "windowMinutes": 1440,
                "baselineShortDays": 1
            }))),
            Some("Окно падения должно быть короче базового окна")
        );
    }

    #[test]
    fn merge_overlays_only_provided_fields() {
        let mut base = serde_json::to_value(SpikeParams::default()).expect("default params");
        let before = base.clone();
        merge_objects(&mut base, &json!({ "cooldownMinutes": 42 }));
        assert_eq!(base["cooldownMinutes"], json!(42));
        assert_eq!(base["windowMinutes"], before["windowMinutes"]);
    }
}
