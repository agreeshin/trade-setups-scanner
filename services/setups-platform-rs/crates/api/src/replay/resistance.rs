//! Explicit native manual replay branch; no global strategy registry change.
use super::*;
use setups_db::runs::resistance as db;
use setups_domain::{
    ResistanceShortParams, resistance::RESISTANCE_SHORT_ALGORITHM_VERSION as VERSION,
};
use std::{collections::BTreeSet, sync::atomic::AtomicBool};

struct Prepared {
    instruments: Vec<AdmissionInstrument>,
    params: ResistanceShortParams,
}

pub(super) async fn cancel(state: &ReplayState, id: i64) -> Response {
    if db::cancel(&state.pool, id).await.is_err() {
        return internal_error();
    }
    match get_run_full(&state.pool, id).await {
        Ok(Some(run)) => Json(json!({"run":run_dto(&run)})).into_response(),
        Ok(None) => error_response(StatusCode::NOT_FOUND, "run not found"),
        Err(_) => internal_error(),
    }
}
async fn prepare(pool: &PgPool, body: &ReplayRequestBody) -> Result<Prepared, Response> {
    if body
        .algorithm_version
        .as_deref()
        .is_some_and(|v| v != VERSION)
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "algorithm_version_changed_repeat_preflight",
        ));
    }
    if body.from_unix < 0
        || body.to_unix > 4_102_444_800
        || body.from_unix >= body.to_unix
        || setups_worker::resistance_replay::target(body.to_unix)
            > Utc::now().timestamp().div_euclid(60) * 60
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid_native_closed_range",
        ));
    }
    if body.instruments.is_empty() || body.instruments.len() > 1000 {
        return Err(error_response(StatusCode::BAD_REQUEST, "invalid_body"));
    }
    let mut seen = BTreeSet::new();
    let mut instruments = Vec::new();
    for instrument in &body.instruments {
        if [
            &instrument.exchange,
            &instrument.category,
            &instrument.symbol,
        ]
        .iter()
        .any(|s| s.is_empty() || s.len() > 128 || s.chars().any(|c| c.is_control() || c == '/'))
        {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "invalid_instrument",
            ));
        }
        if seen.insert((
            &instrument.exchange,
            &instrument.category,
            &instrument.symbol,
        )) {
            instruments.push(AdmissionInstrument {
                exchange: instrument.exchange.clone(),
                category: instrument.category.clone(),
                symbol: instrument.symbol.clone(),
            });
        }
    }
    let mut params = json!(ResistanceShortParams::default());
    fn overlay(base: &mut Value, value: &Value) {
        if let (Some(base), Some(value)) = (base.as_object_mut(), value.as_object()) {
            for (key, value) in value {
                if let Some(current) = base.get_mut(key) {
                    if current.is_object() && value.is_object() {
                        overlay(current, value);
                        continue;
                    }
                }
                base.insert(key.clone(), value.clone());
            }
        }
    }
    if let Some(stored) = settings_get(pool, "algorithm:resistance_short")
        .await
        .map_err(|_| internal_error())?
    {
        if let Some(value) = stored.get("params") {
            if !value.is_object() {
                return Err(error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_stored_native_params",
                ));
            }
            overlay(&mut params, value);
        }
    }
    if let Some(value) = &body.params {
        if !value.is_object() {
            return Err(error_response(StatusCode::BAD_REQUEST, "invalid_params"));
        }
        overlay(&mut params, value);
    }
    let params: ResistanceShortParams = serde_json::from_value(params)
        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "invalid_params"))?;
    params
        .validate()
        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "invalid_params"))?;
    Ok(Prepared {
        instruments,
        params,
    })
}
pub(super) async fn create(state: &ReplayState, body: &ReplayRequestBody) -> Response {
    let prepared = match prepare(&state.pool, body).await {
        Ok(p) => p,
        Err(response) => return response,
    };
    let asynchronous = body.async_run.unwrap_or(false);
    let admitted=match db::reserve(&state.pool,&prepared.instruments,body.from_unix,body.to_unix,&prepared.params,&state.limits,
        if asynchronous {ReserveStatus::Queued}else{ReserveStatus::Running}).await {
        Ok(runs)=>runs,
        Err(QueueError::Admission(error))=>return (StatusCode::TOO_MANY_REQUESTS,Json(json!({"error":format!("resource_limit_exceeded:{}:{}:{}",error.resource.as_str(),error.requested,error.limit),"resource":error.resource.as_str(),"requested":error.requested,"limit":error.limit}))).into_response(),
        Err(_)=>return internal_error(),
    };
    if !asynchronous {
        let stopped = AtomicBool::new(false);
        for run in &admitted {
            let _ = setups_worker::resistance_replay::execute_market(
                &state.pool,
                run,
                &state.market_url,
                &state.market_key,
                &stopped,
            )
            .await;
        }
    }
    let mut runs = Vec::with_capacity(admitted.len());
    for run in admitted {
        match get_run_full(&state.pool, run.id).await {
            Ok(Some(run)) => runs.push(run_dto(&run)),
            _ => return internal_error(),
        }
    }
    (
        if asynchronous {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        },
        Json(json!({"runs":runs})),
    )
        .into_response()
}
pub(super) fn setup_dto(
    setup: &Value,
    exchange: &str,
    category: &str,
    symbol: &str,
) -> Result<Value, ()> {
    let mut value = setups_worker::resistance_replay::saved_setup(setup).map_err(|_| ())?;
    let object = value.as_object_mut().ok_or(())?;
    object.insert("exchange".into(), json!(exchange));
    object.insert("category".into(), json!(category));
    object.insert("symbol".into(), json!(symbol));
    Ok(value)
}

pub(super) async fn preflight(state: &ReplayState, body: &ReplayRequestBody) -> Response {
    let prepared = match prepare(&state.pool, body).await {
        Ok(p) => p,
        Err(response) => return response,
    };
    let keys: Vec<_> = prepared
        .instruments
        .iter()
        .map(|i| db::cache_key(i, body.from_unix, body.to_unix, &prepared.params))
        .collect();
    let cached = match setups_db::runs::preflight_cache_metadata(&state.pool, &keys).await {
        Ok(rows) => rows,
        Err(_) => return internal_error(),
    };
    let misses = keys
        .iter()
        .any(|key| !cached.iter().any(|row| row.cache_key == *key));
    let client = MarketDataClient::new(&state.market_url, &state.market_key);
    let catalog = if misses {
        client.instruments().await.ok()
    } else {
        None
    };
    let cutoff = setups_worker::resistance_replay::target(body.to_unix);
    let split = ((body.from_unix + 59).div_euclid(60) * 60 - 60).max(0);
    let mut items = Vec::with_capacity(keys.len());
    for (instrument, key) in prepared.instruments.iter().zip(&keys) {
        let mut item = json!({"exchange":instrument.exchange,"category":instrument.category,"symbol":instrument.symbol,"cacheHit":false,"status":"unavailable","coverage":null,"error":"market_data_unavailable"});
        if let Some(hit) = cached.iter().find(|r| r.cache_key == *key) {
            item["cacheHit"] = json!(true);
            item["status"] = json!("cached");
            item["computedAt"] = json!(iso8601(&hit.computed_at));
            item["quality"] = hit.quality.clone().unwrap_or(Value::Null);
            item["setupCount"] = json!(hit.setup_count);
            item["error"] = Value::Null;
        } else if let Some(catalog) = &catalog {
            if let Some(row) = catalog.iter().find(|i| {
                i.exchange == instrument.exchange
                    && i.category == instrument.category
                    && i.symbol == instrument.symbol
            }) {
                let source = setups_worker::resistance_replay::MarketSource {
                    client: &client,
                    instrument_id: row.id,
                };
                if let Ok(proof) =
                    setups_worker::resistance_replay::capture(&source, row.id, cutoff).await
                {
                    let from = proof.canonical_start.unwrap_or(split).min(split);
                    if from < cutoff {
                        if let Ok(coverage) = client
                            .coverage_range(row.id, from, cutoff, split, 0, 50)
                            .await
                        {
                            if validate_coverage(&coverage, row.id, from, cutoff, split) {
                                item["status"] = json!("ready");
                                item["error"] = Value::Null;
                                item["coverage"] = json!({"fromUnix":from,"toUnix":cutoff,"splitUnix":split,"canonicalStart":proof.canonical_start,
                                    "expectedMinutes":coverage.expected_minutes,"presentMinutes":coverage.present_minutes,"missingMinutes":coverage.missing_minutes,
                                    "verifiedMinutes":coverage.verified_minutes,"gapCount":coverage.gap_count,"gaps":coverage.gaps.iter().map(|g|json!({"fromUnix":g.from_unix,"toUnix":g.to_unix})).collect::<Vec<_>>(),"checkedAt":coverage.checked_at});
                            }
                        }
                    } else {
                        item["status"] = json!("no_usable_data");
                        item["error"] = Value::Null;
                    }
                }
            } else {
                item["status"] = json!("not_found");
                item["error"] = json!("instrument_not_found");
            }
        }
        items.push(item);
    }
    Json(json!({"algorithmId":setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID,"algorithmVersion":VERSION,"params":prepared.params,"fromUnix":body.from_unix,"toUnix":body.to_unix,"requiredHistory":"canonical_saved_prefix","instruments":items})).into_response()
}
