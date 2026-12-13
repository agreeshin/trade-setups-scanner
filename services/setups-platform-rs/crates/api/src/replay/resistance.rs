//! Explicit native manual replay branch; no global strategy registry change.
use super::*;
use futures::{StreamExt, stream};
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
async fn admission_canonical_starts(
    state: &ReplayState,
    prepared: &Prepared,
    body: &ReplayRequestBody,
) -> Result<Vec<Option<i64>>, Response> {
    let keys: Vec<_> = prepared
        .instruments
        .iter()
        .map(|instrument| db::cache_key(instrument, body.from_unix, body.to_unix, &prepared.params))
        .collect();
    let cached = setups_db::runs::preflight_cache_metadata(&state.pool, &keys)
        .await
        .map_err(|_| internal_error())?;
    let cached_keys: std::collections::HashSet<_> =
        cached.into_iter().map(|row| row.cache_key).collect();
    let miss_indices: Vec<_> = keys
        .iter()
        .enumerate()
        .filter(|(_, key)| !cached_keys.contains(*key))
        .map(|(index, _)| index)
        .collect();
    let mut starts = vec![None; prepared.instruments.len()];
    if miss_indices.is_empty() {
        return Ok(starts);
    }
    let client = MarketDataClient::new(&state.market_url, &state.market_key);
    let catalog: HashMap<_, _> = client
        .instruments()
        .await
        .map_err(|_| error_response(StatusCode::SERVICE_UNAVAILABLE, "native_source_unavailable"))?
        .into_iter()
        .map(|row| ((row.exchange, row.category, row.symbol), row.id))
        .collect();
    let cutoff = setups_worker::resistance_replay::target(body.to_unix);
    let captured = stream::iter(miss_indices.into_iter().map(|index| {
        let instrument = prepared.instruments[index].clone();
        let catalog = &catalog;
        let client = &client;
        async move {
            let key = (
                instrument.exchange.clone(),
                instrument.category.clone(),
                instrument.symbol.clone(),
            );
            let instrument_id = catalog
                .get(&key)
                .copied()
                .ok_or_else(|| "instrument_not_found".to_owned())?;
            let source = setups_worker::resistance_replay::MarketSource {
                client,
                instrument_id,
            };
            let proof =
                setups_worker::resistance_replay::capture(&source, instrument_id, cutoff).await?;
            Ok::<_, String>((index, proof.canonical_start))
        }
    }))
    .buffer_unordered(4)
    .collect::<Vec<_>>()
    .await;
    for captured in captured {
        let (index, start) = captured.map_err(|_| {
            error_response(StatusCode::SERVICE_UNAVAILABLE, "native_source_unavailable")
        })?;
        starts[index] = start;
    }
    Ok(starts)
}

pub(super) async fn create(state: &ReplayState, body: &ReplayRequestBody) -> Response {
    let prepared = match prepare(&state.pool, body).await {
        Ok(p) => p,
        Err(response) => return response,
    };
    let canonical_starts = match admission_canonical_starts(state, &prepared, body).await {
        Ok(starts) => starts,
        Err(response) => return response,
    };
    let asynchronous = body.async_run.unwrap_or(false);
    let admitted=match db::reserve(&state.pool,&prepared.instruments,&canonical_starts,body.from_unix,body.to_unix,&prepared.params,&state.limits,
        if asynchronous {ReserveStatus::Queued}else{ReserveStatus::Running}).await {
        Ok(runs)=>runs,
        Err(QueueError::Admission(error))=>return (StatusCode::TOO_MANY_REQUESTS,Json(json!({"error":format!("resource_limit_exceeded:{}:{}:{}",error.resource.as_str(),error.requested,error.limit),"resource":error.resource.as_str(),"requested":error.requested,"limit":error.limit}))).into_response(),
        Err(_)=>return internal_error(),
    };
    if !asynchronous {
        let stopped = AtomicBool::new(false);
        for run in &admitted {
            let _ = setups_worker::resistance_replay::execute_market_admitted(
                &state.pool,
                run,
                &state.market_url,
                &state.market_key,
                &stopped,
                Some(|minutes| Box::pin(crate::resources::ComputeBudget::acquire_replay_page(minutes))),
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
    let cached_by_key: HashMap<_, _> = cached
        .into_iter()
        .map(|row| (row.cache_key.clone(), row))
        .collect();
    let mut items: Vec<Value> = prepared
        .instruments
        .iter()
        .zip(&keys)
        .map(|(instrument, key)| {
            let mut item = json!({"exchange":instrument.exchange,"category":instrument.category,"symbol":instrument.symbol,"cacheHit":false,"status":"unavailable","coverage":null,"error":"market_data_unavailable"});
            if let Some(hit) = cached_by_key.get(key) {
                item["cacheHit"] = json!(true);
                item["status"] = json!("cached");
                item["computedAt"] = json!(iso8601(&hit.computed_at));
                item["quality"] = hit.quality.clone().unwrap_or(Value::Null);
                item["setupCount"] = json!(hit.setup_count);
                item["error"] = Value::Null;
            }
            item
        })
        .collect();
    let miss_indices: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(_, item)| item["cacheHit"] != true)
        .map(|(index, _)| index)
        .collect();
    let client = MarketDataClient::new(&state.market_url, &state.market_key);
    let catalog: Option<HashMap<(String, String, String), i64>> = if miss_indices.is_empty() {
        None
    } else {
        client.instruments().await.ok().map(|rows| {
            rows.into_iter()
                .map(|row| ((row.exchange, row.category, row.symbol), row.id))
                .collect()
        })
    };
    if !miss_indices.is_empty()
        && let Some(catalog) = catalog
    {
        let cutoff = setups_worker::resistance_replay::target(body.to_unix);
        let split = ((body.from_unix + 59).div_euclid(60) * 60 - 60).max(0);
        let chunk_count = miss_indices.len().min(4);
        enum Outcome {
            Unavailable,
            NotFound,
            Invalid,
            NoUsableData,
            Ready(Value),
        }
        let chunk_size = miss_indices.len().div_ceil(chunk_count);
        let mut handles = Vec::new();
        for chunk in miss_indices.chunks(chunk_size) {
            let market_url = state.market_url.clone();
            let market_key = state.market_key.clone();
            let catalog = catalog.clone();
            let requests: Vec<(usize, (String, String, String))> = chunk
                .iter()
                .map(|&index| {
                    let item = &items[index];
                    (
                        index,
                        (
                            item["exchange"].as_str().expect("identity").to_string(),
                            item["category"].as_str().expect("identity").to_string(),
                            item["symbol"].as_str().expect("identity").to_string(),
                        ),
                    )
                })
                .collect();
            handles.push(tokio::spawn(async move {
                let client = MarketDataClient::new(&market_url, &market_key);
                let mut outcomes = Vec::new();
                for (index, identity) in requests {
                    let outcome = match catalog.get(&identity) {
                        None => Outcome::NotFound,
                        Some(&instrument_id) => {
                            let source = setups_worker::resistance_replay::MarketSource {
                                client: &client,
                                instrument_id,
                            };
                            match setups_worker::resistance_replay::capture(
                                &source,
                                instrument_id,
                                cutoff,
                            )
                            .await
                            {
                                Err(_) => Outcome::Unavailable,
                                Ok(proof) => {
                                    let from = proof.canonical_start.unwrap_or(split).min(split);
                                    if from >= cutoff {
                                        outcomes.push((index, Outcome::NoUsableData));
                                        continue;
                                    }
                                    match client
                                        .coverage_range(instrument_id, from, cutoff, split, 0, 50)
                                        .await
                                    {
                                        Ok(coverage)
                                            if validate_coverage(
                                                &coverage,
                                                instrument_id,
                                                from,
                                                cutoff,
                                                split,
                                            ) =>
                                        {
                                            let mut value = serde_json::to_value(&coverage)
                                                .unwrap_or(Value::Null);
                                            value.as_object_mut().expect("coverage object").insert(
                                                "canonicalStart".into(),
                                                json!(proof.canonical_start),
                                            );
                                            outcomes.push((index, Outcome::Ready(value)));
                                            continue;
                                        }
                                        Ok(_) => Outcome::Invalid,
                                        Err(_) => Outcome::Unavailable,
                                    }
                                }
                            }
                        }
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
                    Outcome::NotFound => {
                        item["status"] = json!("not_found");
                        item["error"] = json!("instrument_not_found");
                    }
                    Outcome::Invalid => {
                        item["error"] = json!("invalid_coverage_response");
                    }
                    Outcome::Unavailable => {}
                    Outcome::NoUsableData => {
                        item["status"] = json!("no_usable_data");
                        item["error"] = Value::Null;
                    }
                    Outcome::Ready(coverage) => {
                        item["status"] = json!("ready");
                        item["error"] = Value::Null;
                        item["coverage"] = coverage;
                    }
                }
            }
        }
    }
    let can_run = preflight_items_can_run(&items);
    let request = json!({
        "instruments": prepared.instruments.iter().map(|instrument| json!({
            "exchange": instrument.exchange,
            "category": instrument.category,
            "symbol": instrument.symbol,
        })).collect::<Vec<_>>(),
        "fromUnix": body.from_unix,
        "toUnix": body.to_unix,
        "algorithmId": setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID,
        "algorithmVersion": VERSION,
        "params": prepared.params,
        "async": true,
    });
    Json(json!({
        "checkedAt": iso8601(&Utc::now()),
        "algorithmId": setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID,
        "algorithmVersion": VERSION,
        "params": prepared.params,
        "fromUnix": body.from_unix,
        "toUnix": body.to_unix,
        "requiredHistoryMinutes": Value::Null,
        "requiredHistory": "canonical_saved_prefix",
        "canRun": can_run,
        "request": request,
        "results": items,
    }))
    .into_response()
}

fn preflight_items_can_run(items: &[Value]) -> bool {
    items
        .iter()
        .all(|item| matches!(item["status"].as_str(), Some("cached" | "ready")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preflight_can_run_requires_cached_or_ready_for_every_item() {
        for status in ["cached", "ready"] {
            assert!(preflight_items_can_run(&[json!({"status":status})]));
        }
        for status in ["no_usable_data", "unavailable", "not_found"] {
            assert!(!preflight_items_can_run(&[
                json!({"status":"ready"}),
                json!({"status":status}),
            ]));
        }
    }
}
