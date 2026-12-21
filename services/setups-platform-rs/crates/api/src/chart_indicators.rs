//! Bounded synchronous chart reads with snapshot-qualified in-memory reuse.
#[path = "chart_indicator_catalog.rs"]
mod catalog;
#[path = "chart_indicator_compute.rs"]
pub(super) mod compute;
#[path = "chart_indicator_contract.rs"]
mod contract;
#[path = "chart_indicator_imbalance.rs"]
mod imbalance;
#[path = "chart_indicator_triangles.rs"]
pub(super) mod triangles;
#[path = "chart_indicator_source.rs"]
pub(super) mod source;
use super::{ChartError, ChartState};
use crate::replay::guard_auth;
use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use contract::*;
use std::{sync::Arc, time::Duration};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CatalogQuery {
    triangle_version: Option<u16>,
}

pub(super) async fn catalog(State(state): State<Arc<ChartState>>, headers: HeaderMap, axum::extract::Query(query): axum::extract::Query<CatalogQuery>) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, false) {
        return response;
    }
    let Ok(_permit) = state.requests.try_acquire() else {
        return ChartError(StatusCode::TOO_MANY_REQUESTS, "chart_busy").into_response();
    };
    let version = query.triangle_version.unwrap_or(1);
    if !matches!(version, 1 | 2) {
        return ChartError(StatusCode::BAD_REQUEST, "invalid_indicator_request").into_response();
    }
    ([("cache-control", "no-store")], Json(catalog::catalog(version))).into_response()
}

pub(super) async fn request(
    State(state): State<Arc<ChartState>>,
    headers: HeaderMap,
    body: Result<Json<Request>, JsonRejection>,
) -> Response {
    // Existing platform POST convention guards browser requests even though
    // this operation persists nothing. API keys bypass origin, never auth.
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    let request = match body {
        Ok(Json(request)) => request,
        Err(error) => {
            return ChartError(
                if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::BAD_REQUEST
                },
                "invalid_indicator_request",
            )
            .into_response();
        }
    };
    let request = match request.normalize() {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };
    let Ok(_permit) = state.requests.try_acquire() else {
        return ChartError(StatusCode::TOO_MANY_REQUESTS, "chart_busy").into_response();
    };
    match tokio::time::timeout(Duration::from_secs(30), prepare(&state, request)).await {
        Ok(Ok(response)) => match serde_json::to_vec(&response) {
            Ok(bytes) if bytes.len() <= MAX_RESPONSE_BYTES => (
                [
                    ("cache-control", "no-store"),
                    ("content-type", "application/json"),
                ],
                bytes,
            )
                .into_response(),
            Ok(_) => limit().into_response(),
            Err(_) => ChartError::source().into_response(),
        },
        Ok(Err(error)) => {
            if error.0.is_server_error() {
                eprintln!("chart indicators failed code={}", error.1);
            }
            error.into_response()
        }
        Err(_) => {
            ChartError(StatusCode::GATEWAY_TIMEOUT, "indicator_request_timeout").into_response()
        }
    }
}

async fn prepare(state: &ChartState, request: Request) -> Result<contract::Response, ChartError> {
    let (before, earliest) = source::guard(&state.market, &request.scope, None).await?;
    let instrument = source::instrument(state, request.scope.instrument_id).await?;
    let mut budget = source::Budget::default();
    let mut prepared = Vec::new();
    let mut saved = Vec::new();
    for (index, instance) in request.instances.iter().enumerate() {
        if let Some((params, geometry)) = triangles::saved_params(instance) {
            if request.instances[..index].iter().any(|i| i.compatible(instance)) { continue; }
            let input = triangles::prepare_saved(state, &request.scope, &instrument, earliest, params, geometry, &mut budget).await?;
            saved.push((index, input));
            continue;
        }
        let timeframe = instance.input_timeframe(&request.scope.timeframe);
        if !prepared
            .iter()
            .any(|p: &source::Prepared| p.manifest.timeframe == timeframe)
        {
            prepared.push(
                source::prepare(
                    state,
                    &request.scope,
                    &instrument,
                    earliest,
                    timeframe,
                    &before,
                    &mut budget,
                    request.instances.iter().any(|i| matches!(i, Instance::Triangles { .. } | Instance::Bullish { .. } | Instance::Bearish { .. })),
                )
                .await?,
            );
        }
    }
    for input in &prepared {
        if input.manifest.timeframe != "1m" {
            source::validate_aggregate(state, &request.scope, input).await?;
        }
    }
    for (index, (snapshot, _)) in &saved {
        let (params, _) = triangles::saved_params(&request.instances[*index]).unwrap();
        setups_worker::triangle_frames::validate_indicator_frames(&state.market, instrument.id, params, snapshot)
            .await.map_err(|_| ChartError::changed())?;
    }
    let (after, after_earliest) =
        source::guard(&state.market, &request.scope, Some(before)).await?;
    if earliest != after_earliest {
        return Err(ChartError::changed());
    }
    let mut results: Vec<ResultInstance> = Vec::new();
    let mut output_items = 0;
    for (index, instance) in request.instances.iter().enumerate() {
        let mut result =
            if let Some(previous) = results.iter().find(|r| r.instance.compatible(instance)) {
                previous.clone()
            } else if let Some((_, (snapshot, manifest))) = saved.iter().find(|(i, _)| *i == index) {
                triangles::calculate_saved(instance, &request.scope, snapshot, manifest).await?
            } else {
                let input = prepared
                    .iter()
                    .find(|p| {
                        p.manifest.timeframe == instance.input_timeframe(&request.scope.timeframe)
                    })
                    .expect("each requested timeframe prepared once");
                compute::calculate(state, instance, &request.scope, input).await?
            };
        result.instance = instance.clone();
        result.outputs = match instance {
            Instance::Pivot { .. } => vec![
                OutputReadiness {
                    name: "rays",
                    quality: result.quality.clone(),
                },
                OutputReadiness {
                    name: "ray-events",
                    quality: result.quality.clone(),
                },
            ],
            Instance::Rsi { .. } => vec![
                OutputReadiness {
                    name: "rsi",
                    quality: result.quality.clone(),
                },
                OutputReadiness {
                    name: "divergences",
                    quality: Readiness::Unavailable {
                        reason: "not_implemented",
                    },
                },
                OutputReadiness {
                    name: "bollinger-bands",
                    quality: Readiness::Unavailable {
                        reason: "not_implemented",
                    },
                },
            ],
            Instance::Divergence { .. } => vec![OutputReadiness {
                name: "zones",
                quality: result.quality.clone(),
            }],
            Instance::Triangles { .. } | Instance::Bullish { .. } | Instance::Bearish { .. } => vec![OutputReadiness {
                name: "triangles",
                quality: result.quality.clone(),
            }],
            Instance::Imbalance { .. } => vec![OutputReadiness {
                name: "imbalance-segments",
                quality: result.quality.clone(),
            }],
        };
        output_items += result.values.len()
            + result.events.len()
            + result.objects.len()
            + result.triangles.iter().flatten().map(|t| 1 + t.figure.touches.len() + usize::from(t.figure.pole.is_some())).sum::<usize>()
            + result.zones.as_ref().map_or(0, Vec::len)
            + result.imbalance_segments.as_ref().map_or(0, Vec::len);
        if output_items > MAX_OUTPUT_ITEMS {
            return Err(limit());
        }
        results.push(result);
    }
    Ok(contract::Response {
        status: "complete",
        scope: request.scope,
        computed_at: crate::now_ms() / 1000,
        raw_guard: after,
        manifests: prepared.into_iter().map(|p| p.manifest).chain(saved.into_iter().map(|(_, (_, m))| m)).collect(),
        instances: results,
        next_cursor: None,
    })
}

#[cfg(test)]
#[path = "chart_indicator_tests.rs"]
mod tests;
