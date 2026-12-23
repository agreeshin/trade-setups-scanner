//! Server-owned optimizer lifecycle, isolated from ordinary replay and analytics.
pub(crate) mod snapshot;
pub(crate) mod manual_runtime;
mod manual_frozen;
pub mod manual_resistance_request;

use crate::{
    auth::SessionAuth, config::OptimizationConfig,
    controls::{ManualAdmission, ManualStudyFormat, manual_algorithm_version, manual_study_format, optimization_descriptors, resolve_manual},
    replay::guard_auth,
};
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Path, Query, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_db::optimization::{self as db, Admission, StudyRecord};
use setups_optimizer::{
    CancelToken, StudyEvent, StudyOutcome, StudyPhase, StudyProgress, StudyRequest, StudyUpdate,
    TerminationReason,
};
use sqlx::{Connection, PgPool};
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

const POLL: Duration = Duration::from_millis(100);
const MAX_EVENTS: usize = 64;
const MAX_DRAFT_BODY_BYTES: usize = 262_144;

pub struct OptimizationState {
    pub pool: PgPool,
    pub auth: Arc<SessionAuth>,
    pub config: OptimizationConfig,
    pub notify: Arc<Notify>,
    pub available: Arc<AtomicBool>,
}

pub struct OptimizationHandle {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
    pub notify: Arc<Notify>,
    pub available: Arc<AtomicBool>,
}

impl OptimizationHandle {
    pub async fn stop(self) {
        self.available.store(false, Ordering::SeqCst);
        self.stop.cancel();
        if let Err(error) = self.task.await {
            eprintln!("optimization runtime join failed: {error}");
        }
    }
}

pub fn optimization_router(state: Arc<OptimizationState>) -> Router {
    let max_body = state.config.max_request_bytes;
    Router::new()
        .route(
            "/v1/optimization-studies",
            post(create_study).get(list_studies),
        )
        .route(
            "/v1/optimization-studies/{id}",
            get(get_study).delete(delete_study),
        )
        .route("/v1/optimization-studies/{id}/cancel", post(cancel_study))
        .route("/v1/optimization-studies/{id}/pause",post(pause_study))
        .route("/v1/optimization-studies/{id}/play",post(play_study))
        .route("/v1/optimization-studies/{id}/presentation.png",get(presentation_png))
        .route(
            "/v1/optimization-drafts/{algorithm}",
            get(get_draft)
                .put(put_draft)
                .layer(DefaultBodyLimit::max(MAX_DRAFT_BODY_BYTES)),
        )
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state)
}

fn response(status: StatusCode, body: Value) -> Response {
    (status, [("cache-control", "no-store")], Json(body)).into_response()
}

fn record_response(status: StatusCode, record: StudyRecord) -> Response {
    record_response_with_pair(status, record, None)
}

fn record_response_with_pair(
    status: StatusCode,
    record: StudyRecord,
    recommended_pair: Option<db::RecommendedPair>,
) -> Response {
    record_response_with_presentation(status,record,recommended_pair,setups_db::study_presentation::unavailable("study_presentation_not_initialized"))
}
fn record_response_with_presentation(
    status:StatusCode,record:StudyRecord,recommended_pair:Option<db::RecommendedPair>,current_presentation:Value,
) -> Response {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct StudyResponse {
        #[serde(flatten)]
        record: StudyRecord,
        forecast_best: Option<db::ForecastBestPair>,
        recommended_pair: Option<db::RecommendedPair>,
        current_presentation: Value,
    }
    let forecast_best = db::forecast_best_pair(record.result.as_ref(), &record.spec);
    (status, [("cache-control", "no-store")], Json(StudyResponse { record, forecast_best, recommended_pair,current_presentation })).into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PresentationQuery {revision:i64}
async fn presentation_png(
    State(state):State<Arc<OptimizationState>>,headers:HeaderMap,Path(id):Path<i64>,
    query:Result<Query<PresentationQuery>,QueryRejection>,
) -> Response {
    if let Err(error)=guard_auth(&state.auth,&headers,false) {return error;}
    let Ok(Query(query))=query else{return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_query"}));};
    if id<=0 || query.revision<=0 {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_query"}));}
    match setups_db::study_presentation::png(&state.pool,"admin",id,query.revision).await {
        Ok(setups_db::study_presentation::Png::Available(png))=>([("content-type","image/png"),("cache-control","no-store")],png).into_response(),
        Ok(setups_db::study_presentation::Png::Changed)=>response(StatusCode::CONFLICT,json!({"error":"study_presentation_revision_changed"})),
        Ok(setups_db::study_presentation::Png::Unavailable)=>response(StatusCode::NOT_FOUND,json!({"error":"study_presentation_unavailable"})),
        Err(error)=>internal_error("get_presentation_png",error),
    }
}

fn internal_error(operation: &str, error: impl std::fmt::Display) -> Response {
    eprintln!("optimization {operation} failed: {error}");
    response(
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({"error":"internal_error"}),
    )
}

fn history_algorithm(id: &str) -> bool {
    manual_algorithm_version(id).is_some() || triangle_direction(id).is_some()
}

pub(crate) fn triangle_direction(id: &str) -> Option<&'static str> {
    use setups_domain::RecommendationDirection;
    setups_domain::parameter_metadata::algorithm_direction(id).map(|direction| match direction {
        RecommendationDirection::Long => "long",
        RecommendationDirection::Short => "short",
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DraftQuery {
    algorithm_version: Option<String>,
}

fn draft_key(id: &str, version: Option<&str>) -> Option<String> {
    let key = format!("optimization-draft:{id}");
    if triangle_direction(id).is_some() {
        let version = version.unwrap_or("1");
        setups_domain::parameter_metadata::algorithm_description(id, version)?;
        return Some(if version == "1" { key } else { format!("{key}@{version}") });
    }
    let current = manual_algorithm_version(id)?;
    version.is_none_or(|v| v == current).then_some(key)
}

fn valid_directional_draft(id: &str, version: &str, direction: &str, value: &Value) -> bool {
    let Some(shared) = value.get("shared") else { return true };
    if !shared.is_object() || shared.get("scope").is_some_and(|scope| {
        !scope.is_object() || scope.get("direction").is_some_and(|d| d != direction)
    }) {
        return false;
    }
    let Some(domains) = shared.get("algorithmDomains") else { return true };
    let Some(schema) = setups_domain::parameter_metadata::algorithm_description(id, version) else { return false };
    let defaults = schema.defaults();
    domains.as_object().is_some_and(|map| map.keys().all(|key| defaults.get(key).is_some()))
}

#[cfg(test)]
mod native_readside_history_tests {
    #[test]
    fn directional_drafts_and_history_match_manual_versions() {
        use serde_json::json;
        for (id, direction, own, other) in [
            ("triangles_bullish", "long", "bullishAscending", "bearishAscending"),
            ("triangles_bearish", "short", "bearishAscending", "bullishAscending"),
        ] {
            assert_eq!(super::triangle_direction(id), Some(direction));
            assert!(super::history_algorithm(id));
            assert_eq!(super::manual_algorithm_version(id), Some("1"));
            let legacy = format!("optimization-draft:{id}");
            assert_eq!(super::draft_key(id, None), Some(legacy.clone()));
            assert_eq!(super::draft_key(id, Some("1")), Some(legacy.clone()));
            assert_eq!(super::draft_key(id, Some("2")), Some(format!("{legacy}@2")));
            assert!(super::draft_key(id, Some("3")).is_none());
            let valid = |version: &str, d: &str, key: &str| super::valid_directional_draft(id, version, direction, &json!({"shared":{
                "scope":{"direction":d}, "algorithmDomains":{key:{"baseline":"false"},"touchAtr":{"baseline":"0."}}
            }}));
            for version in ["1", "2"] {
                assert!(valid(version, direction, own));
                assert!(!valid(version, if direction == "long" { "short" } else { "long" }, own));
                for key in [other, "bullish", "bearish", "direction"] { assert!(!valid(version, direction, key)); }
                for key in ["multiScale", "useWicks", "minAmplitudePct", "minWaveTransitions", "minQuality"] {
                    assert_eq!(valid(version, direction, key), version == "2");
                }
            }
        }
        assert!(super::triangle_direction("triangles").is_none());
        assert!(!super::history_algorithm("triangles_bullish@1"));
    }

    #[test]
    fn history_accepts_manual_triangles_without_global_registration() {
        assert!(super::history_algorithm("triangles"));
        assert!(crate::controls::algorithm_version("triangles").is_none());
    }

    #[test]
    fn native_http_admission_uses_catalog_version_without_numeric_registry() {
        let native = setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID;
        assert!(super::history_algorithm(native));
        assert_eq!(crate::controls::algorithm_version(native), Some(setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION));
        assert!(crate::controls::algorithm_ids().any(|id| id == native));
        assert!(crate::controls::optimization_descriptors(native).is_none());
        assert_eq!(super::manual_study_format(native), Some(super::ManualStudyFormat::ResistanceV1));
        assert!(!super::history_algorithm("unknown-algorithm"));
        for id in crate::controls::algorithm_ids() { assert!(super::history_algorithm(id)); }
        for id in [setups_domain::SPIKE_ALGORITHM_ID, setups_domain::SPIKE_DROP_ALGORITHM_ID] {
            assert!(super::optimization_descriptors(id).is_some());
            assert_eq!(super::manual_study_format(id), Some(super::ManualStudyFormat::Numeric));
        }
        assert!(super::optimization_descriptors("unknown-algorithm").is_none());
        assert_eq!(super::manual_study_format("unknown-algorithm"), None);
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DraftBody {
    value: serde_json::Map<String, Value>,
}

async fn get_draft(
    State(state): State<Arc<OptimizationState>>,
    headers: HeaderMap,
    Path(algorithm): Path<String>,
    query: Result<Query<DraftQuery>, QueryRejection>,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, false) {
        return error;
    }
    let Ok(Query(query)) = query else { return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_query"})); };
    let Some(key) = draft_key(&algorithm, query.algorithm_version.as_deref()) else {
        return response(StatusCode::BAD_REQUEST, json!({"error":"unknown_algorithm"}));
    };
    match setups_db::settings_get(&state.pool, &key).await {
        Ok(value) => response(
            StatusCode::OK,
            json!({"algorithmId":algorithm,"value":value}),
        ),
        Err(error) => internal_error("get_draft", error),
    }
}

async fn put_draft(
    State(state): State<Arc<OptimizationState>>,
    headers: HeaderMap,
    Path(algorithm): Path<String>,
    query: Result<Query<DraftQuery>, QueryRejection>,
    body: Result<Json<DraftBody>, JsonRejection>,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, true) {
        return error;
    }
    let direction = triangle_direction(&algorithm);
    let Ok(Query(query)) = query else { return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_query"})); };
    let Some(key) = draft_key(&algorithm, query.algorithm_version.as_deref()) else {
        return response(StatusCode::BAD_REQUEST, json!({"error":"unknown_algorithm"}));
    };
    let value = match body {
        Ok(Json(body)) => Value::Object(body.value),
        Err(error) if error.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return response(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({"error":"body_too_large"}),
            );
        }
        Err(_) => return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_body"})),
    };
    if direction.is_some_and(|d| !valid_directional_draft(&algorithm, query.algorithm_version.as_deref().unwrap_or("1"), d, &value)) {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_directional_draft"}));
    }
    // Drafts carry string-valued form numbers (not the submitted recipe DTO).
    // Reject unknown/new methods at both supported shape boundaries without
    // rewriting old saved draft bytes or coercing draft values to a study.
    for forecast in [value.get("forecast"), value.pointer("/shared/scope/forecast")].into_iter().flatten().filter(|value| !value.is_null()) {
        if !matches!(forecast.get("method").and_then(Value::as_str), Some("trend" | "decayed_probability")) {
            return response(StatusCode::BAD_REQUEST, json!({"error":"unsupported_study_forecast"}));
        }
    }
    // Replace only this algorithm's draft atomically; never merge the shared UI settings.
    match setups_db::settings_set(&state.pool, &key, &value).await {
        Ok(()) => response(
            StatusCode::OK,
            json!({"algorithmId":algorithm,"value":value}),
        ),
        Err(error) => internal_error("put_draft", error),
    }
}

fn initial_progress(spec: &StudyRequest) -> StudyProgress {
    StudyProgress {
        phase: StudyPhase::Acquiring,
        evaluated_candidates: 0,
        scorable_candidates: 0,
        max_trials: spec.max_trials,
        elapsed_seconds: 0.0,
        best_score: None,
    }
}

fn resource_error(resource: &str, limit: usize, requested: usize) -> Response {
    response(
        StatusCode::TOO_MANY_REQUESTS,
        json!({"error":"resource_limit","resource":resource,"limit":limit,"requested":requested}),
    )
}

async fn create_study(
    State(state): State<Arc<OptimizationState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, true) {
        return error;
    }
    let key=match headers.get("idempotency-key") {
        None=>None,
        Some(value)=>match value.to_str() {
            Ok(value) if db::manual::valid_key(value)=>Some(value),
            _=>return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_idempotency_key"})),
        }
    };
    // Select the native wire decoder before legacy numeric-domain admission.
    // The full typed mapper still owns all request validation and normalization.
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Identity { algorithm_id: String, algorithm_version: String }
    let Ok(identity) = serde_json::from_str::<Identity>(&body) else {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_body"}));
    };
    let registration = resolve_manual(&identity.algorithm_id);
    let (algorithm_id, normalized, progress) = if let Some((registered, ManualAdmission::ResistanceV1(decode))) = registration {
        let current = registered.version;
        if identity.algorithm_version != current {
            return response(StatusCode::CONFLICT, json!({"error":"algorithm_version_changed","algorithmVersion":current}));
        }
        // Match the native executor's hard limits; the mapper intersects every
        // applicable ceiling with the trusted server config, never request JSON.
        let admitted = match decode(
            body.as_bytes(), &state.config, state.config.manual_resistance_limits(),
        ) {
            Ok(admitted) => admitted,
            Err(setups_optimizer::StudyError::ResourceLimit { resource, limit, requested }) => {
                return resource_error(&resource, limit, requested);
            }
            Err(error) => return response(StatusCode::BAD_REQUEST,
                json!({"error":"invalid_request","message":error.to_string().chars().take(300).collect::<String>()})),
        };
        let normalized = admitted.into_normalized_spec();
        let progress = StudyProgress {
            phase: StudyPhase::Acquiring, evaluated_candidates: 0, scorable_candidates: 0,
            max_trials: normalized["maxTrials"].as_u64().expect("typed native maxTrials") as usize,
            elapsed_seconds: 0.0, best_score: None,
        };
        (identity.algorithm_id, normalized, json!(progress))
    } else {
    let mut spec: StudyRequest = match serde_json::from_str(&body) {
        Ok(spec) => spec,
        Err(_) => return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_body"})),
    };
    let Some((registered, handler)) = registration else {
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":"unknown_algorithm"}),
        );
    };
    let current = registered.version;
    if current != spec.algorithm_version && !(matches!(handler, ManualAdmission::Triangles(_)) && supported_triangle_version(&spec)) {
        return response(
            StatusCode::CONFLICT,
            json!({"error":"algorithm_version_changed","algorithmVersion":current}),
        );
    }
    if spec.instruments.len() > state.config.max_instruments {
        return resource_error(
            "instruments",
            state.config.max_instruments,
            spec.instruments.len(),
        );
    }
    let domain_values = spec
        .algorithm_search
        .values()
        .chain(spec.analytics_search.values())
        .map(Vec::len)
        .sum::<usize>();
    if domain_values > state.config.max_domain_values {
        return resource_error(
            "domain_values",
            state.config.max_domain_values,
            domain_values,
        );
    }
    let validation = match handler {
        ManualAdmission::Triangles(admit) => admit(&mut spec),
        ManualAdmission::Numeric(module) => module.parameters.validate(&spec),
        ManualAdmission::Unsupported | ManualAdmission::ResistanceV1(_) =>
            return response(StatusCode::BAD_REQUEST, json!({"error":"unsupported_manual_algorithm"})),
    };
    if let Err(error) = validation {
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":"invalid_request","message":error.to_string()}),
        );
    }
    // Only new admissions receive serde defaults (including minSetupsPerDay).
    // Detail returns persisted raw spec/result JSON, preserving legacy meaning;
    // list projects the same raw spec without loading the full result/events.
    let normalized = match serde_json::to_value(&spec) {
        Ok(value) => value,
        Err(error) => return internal_error("serialize_spec", error),
    };
    (spec.algorithm_id.clone(), normalized, json!(initial_progress(&spec)))
    };
    if let Some(key)=key {
        match db::manual::receipt(&state.pool,"admin",key,&normalized).await {
            Ok(Some(Admission::Created(record)))=>return record_response(StatusCode::ACCEPTED,*record),
            Ok(Some(Admission::IdempotencyConflict))=>return response(StatusCode::CONFLICT,json!({"error":"idempotency_key_conflict"})),
            Ok(None)=>{},
            Ok(Some(_))=>unreachable!("receipt cannot perform admission"),
            Err(error)=>return internal_error("idempotency_receipt",error),
        }
    }
    if !state.available.load(Ordering::SeqCst) {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"optimization_runtime_unavailable"}),
        );
    }
    match db::runtime_owned(&state.pool).await {
        Ok(true) => {}
        Ok(false) => {
            return response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"optimization_runtime_unavailable"}),
            );
        }
        Err(error) => {
            eprintln!("optimization admission ownership check failed: {error}");
            return response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"optimization_runtime_unavailable"}),
            );
        }
    }
    match db::manual::create(
        &state.pool,
        "admin",
        &algorithm_id,
        &normalized,
        &progress,
        key,
        &state.config.manual,
    )
    .await
    {
        Ok(Admission::Created(record)) => {
            state.notify.notify_one();
            record_response(StatusCode::ACCEPTED, *record)
        }
        Ok(Admission::Busy(id)) => response(
            StatusCode::CONFLICT,
            json!({"error":"study_active","activeStudyId":id}),
        ),
        Ok(Admission::IdempotencyConflict)=>response(StatusCode::CONFLICT,json!({"error":"idempotency_key_conflict"})),
        Ok(Admission::Resource{resource,limit,requested})=>resource_error(resource,limit as usize,requested as usize),
        Err(error) => internal_error("create", error),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListQuery {
    algorithm_id: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn list_studies(
    State(state): State<Arc<OptimizationState>>,
    headers: HeaderMap,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, false) {
        return error;
    }
    let Ok(Query(query)) = query else {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_query"}));
    };
    let limit = query.limit.unwrap_or(20);
    let offset = query.offset.unwrap_or(0);
    if !(1..=100).contains(&limit)
        || offset < 0
        || query
            .algorithm_id
            .as_deref()
            .is_some_and(|id| !history_algorithm(id))
    {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_query"}));
    }
    match db::list(&state.pool, query.algorithm_id.as_deref(), limit, offset).await {
        Ok(mut page) => {
            if let Err(error) = crate::study_actual_summary::enrich(&state.pool, "admin", &mut page).await {
                return internal_error("list_actual_summary", error);
            }
            ([("cache-control", "no-store")], Json(page)).into_response()
        }
        Err(error) => internal_error("list", error),
    }
}

async fn get_study(
    State(state): State<Arc<OptimizationState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, false) {
        return error;
    }
    if id < 1 {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_id"}));
    }
    match db::get(&state.pool, id).await {
        Ok(Some(record)) => match db::get_recommended_pair(&state.pool, &record).await {
            Ok(pair) => match setups_db::study_presentation::summary(&state.pool,"admin",id).await {
                Ok(current)=>record_response_with_presentation(StatusCode::OK,record,pair,current),
                Err(error)=>internal_error("get_current_presentation",error),
            },
            Err(error) => internal_error("get_recommended_pair", error),
        },
        Ok(None) => response(StatusCode::NOT_FOUND, json!({"error":"not_found"})),
        Err(error) => internal_error("get", error),
    }
}

async fn delete_study(
    State(state): State<Arc<OptimizationState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, true) {
        return error;
    }
    if id < 1 {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_id"}));
    }
    match db::delete(&state.pool, id).await {
        Ok(Some(db::DeleteStudyOutcome::Deleted)) => {
            response(StatusCode::OK, json!({"deleted":true,"id":id}))
        }
        Ok(Some(db::DeleteStudyOutcome::Active)) => {
            response(StatusCode::CONFLICT, json!({"error":"study_active"}))
        }
        Ok(Some(db::DeleteStudyOutcome::Referenced)) => response(
            StatusCode::CONFLICT,
            json!({"error":"continuous_history_referenced","message":"Stop and drain continuous processes, then use confirmed continuous history cleanup before deleting linked history"}),
        ),
        Ok(None) => response(StatusCode::NOT_FOUND, json!({"error":"not_found"})),
        Err(error) => internal_error("delete", error),
    }
}

async fn cancel_study(
    State(state): State<Arc<OptimizationState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, true) {
        return error;
    }
    if id < 1 {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_id"}));
    }
    match db::cancel(&state.pool, id).await {
        Ok(Some((record, accepted))) => {
            if record.origin == "continuous" {
                return response(
                    StatusCode::CONFLICT,
                    json!({"error":"continuous_owner_stop_required"}),
                );
            }
            state.notify.notify_one();
            record_response(
                if accepted {
                    StatusCode::ACCEPTED
                } else {
                    StatusCode::OK
                },
                record,
            )
        }
        Ok(None) => response(StatusCode::NOT_FOUND, json!({"error":"not_found"})),
        Err(error) => internal_error("cancel", error),
    }
}

#[derive(Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct ManualCommand { expected_control_revision:i64 }
async fn manual_command(state:Arc<OptimizationState>,headers:HeaderMap,id:i64,body:Result<Json<ManualCommand>,JsonRejection>,play:bool)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    let Ok(Json(command))=body else{return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_body"}));};
    if id<1 || command.expected_control_revision<1 {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_request"}));}
    match db::manual::control(&state.pool,"admin",id,command.expected_control_revision,play).await {
        Ok(db::manual::Control::Changed(record))=>{state.notify.notify_one();record_response(StatusCode::ACCEPTED,*record)},
        Ok(db::manual::Control::Missing)=>response(StatusCode::NOT_FOUND,json!({"error":"not_found"})),
        Ok(db::manual::Control::Stale)=>response(StatusCode::CONFLICT,json!({"error":"study_control_changed"})),
        Ok(db::manual::Control::Invalid)=>response(StatusCode::CONFLICT,json!({"error":"invalid_study_transition"})),
        Err(error)=>internal_error("manual_control",error),
    }
}
async fn pause_study(State(state):State<Arc<OptimizationState>>,headers:HeaderMap,Path(id):Path<i64>,body:Result<Json<ManualCommand>,JsonRejection>)->Response {
    manual_command(state,headers,id,body,false).await
}
async fn play_study(State(state):State<Arc<OptimizationState>>,headers:HeaderMap,Path(id):Path<i64>,body:Result<Json<ManualCommand>,JsonRejection>)->Response {
    manual_command(state,headers,id,body,true).await
}

/// Owns one advisory-locked connection for the runtime lifetime. Detaching it
/// ensures dropping the owner closes the socket rather than leaking a session
/// lock back into the general connection pool.
pub async fn start_optimization_runtime(
    pool: PgPool,
    market_url: String,
    market_key: String,
    config: OptimizationConfig,
) -> Result<OptimizationHandle, String> {
    let mut owner = pool.acquire().await.map_err(|e| e.to_string())?.detach();
    let acquired: bool = sqlx::query_scalar("select pg_try_advisory_lock($1)")
        .bind(db::RUNTIME_LOCK)
        .fetch_one(&mut owner)
        .await
        .map_err(|e| e.to_string())?;
    if !acquired {
        let _ = owner.close().await;
        return Err("optimization_runtime_already_owned".into());
    }
    let interrupted = db::interrupt(&pool).await.map_err(|e| e.to_string())?;
    if interrupted > 0 {
        println!("optimization restart recovery: interrupted={interrupted}");
    }
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let notify = Arc::new(Notify::new());
    let wake = notify.clone();
    let available = Arc::new(AtomicBool::new(true));
    let healthy = available.clone();
    let task = tokio::spawn(async move {
        let mut owns_lock = true;
        // One bounded settlement future, not an unbounded task queue. Poll it
        // concurrently with research and the lock-owner watchdog: a paused
        // study's terminal outage must not stall another active CPU future.
        let settlements=manual_runtime::settle_stops(&pool,&config,&stopped,&healthy);
        tokio::pin!(settlements);
        let mut settlements_done=false;
        loop {
            if stopped.is_cancelled() {
                break;
            }
            // Detect loss of the lock-owning connection before admitting work.
            if let Err(error) = owner.ping().await {
                healthy.store(false, Ordering::SeqCst);
                stopped.cancel();
                eprintln!("optimization runtime ownership lost: {error}");
                break;
            }
            healthy.store(true, Ordering::SeqCst);
            if setups_domain::live_priority::active() {
                tokio::select! { _=stopped.cancelled()=>{}, _=tokio::time::sleep(Duration::from_millis(200))=>{} }
                continue;
            }
            match db::manual::claim(&pool,Some(&json!(config))).await {
                Ok(Some(record)) => {
                    let execution = manual_runtime::execute(
                        &pool,
                        record,
                        &market_url,
                        &market_key,
                        &config,
                        &stopped,
                        &healthy,
                    );
                    tokio::pin!(execution);
                    let mut monitor = tokio::time::interval(Duration::from_millis(250));
                    monitor.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        tokio::select! {
                            _=&mut execution=>break,
                            _=&mut settlements,if !settlements_done=>{settlements_done=true;},
                            _=monitor.tick()=>{
                                if !matches!(tokio::time::timeout(Duration::from_secs(1),owner.ping()).await,Ok(Ok(()))) {
                                    // Lease loss is a failure, not an explicit user Stop.
                                    healthy.store(false,Ordering::SeqCst);
                                    owns_lock=false;
                                    stopped.cancel();
                                    execution.await;
                                    break;
                                }
                            }
                        }
                    }
                }
                Ok(None) => tokio::select! {
                    _=&mut settlements,if !settlements_done=>{settlements_done=true;},
                    _ = stopped.cancelled() => {},
                    _ = wake.notified() => {},
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {},
                },
                Err(error) => {
                    healthy.store(false, Ordering::SeqCst);
                    eprintln!("optimization claim failed: {error}");
                    tokio::select! { _ = stopped.cancelled() => {}, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                }
            }
        }
        if !settlements_done {settlements.await;}
        healthy.store(false, Ordering::SeqCst);
        if stopped.is_cancelled()
            && owns_lock
            && !matches!(
                tokio::time::timeout(Duration::from_secs(1), db::interrupt(&pool)).await,
                Ok(Ok(_))
            )
        {
            eprintln!("optimization shutdown metadata unavailable; startup recovery required");
        }
        let _ = owner.close().await;
    });
    Ok(OptimizationHandle {
        stop,
        task,
        notify,
        available,
    })
}

#[derive(Clone)]
struct Latest {
    progress: StudyProgress,
    events: VecDeque<StudyEvent>,
}

impl Latest {
    fn event(&mut self, kind: &str, message: &str) {
        if self.events.len() == MAX_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(StudyEvent {
            at: chrono::Utc::now().to_rfc3339(),
            kind: bounded_text(kind, 64),
            message: bounded_text(message, 400),
        });
    }
    fn merge(&mut self, update: StudyUpdate, elapsed: f64) {
        self.progress = update.progress;
        self.progress.elapsed_seconds += elapsed;
        // Full incumbents never enter the watch channel or persistent progress.
        // The core retains and returns the latest fully completed winner.
        if let Some(event) = update.event {
            self.event(&event.kind, &event.message);
        }
    }
}

fn bounded_text(text: &str, max_bytes: usize) -> String {
    let mut output = String::new();
    for c in text.chars().map(|c| if c.is_control() { ' ' } else { c }) {
        if output.len() + c.len_utf8() > max_bytes {
            break;
        }
        output.push(c);
    }
    output
}

async fn persist(pool: &PgPool, id: i64, latest: &Latest) -> Result<(), String> {
    db::save_progress(pool, id, &json!(latest.progress), &json!(latest.events))
        .await
        .map_err(|e| e.to_string())
}

async fn execute(
    pool: &PgPool,
    record: StudyRecord,
    market_url: &str,
    market_key: &str,
    config: &OptimizationConfig,
    stop: &CancellationToken,
    available: &AtomicBool,
) {
    let id = record.id;
    let started = Instant::now();
    println!("optimization study start: id={id}");
    let spec: StudyRequest = match serde_json::from_value(record.spec) {
        Ok(value) => value,
        Err(error) => {
            let error = json!({"code":"invalid_persisted_spec","message":error.to_string().chars().take(300).collect::<String>()});
            finish_retry(
                pool,
                TerminalPayload {
                    id,
                    status: "failed",
                    progress: record.progress,
                    result: None,
                    archive:None,
                    error: Some(error),
                    events: record.events,
                },
                stop,
                available,
            )
            .await;
            return;
        }
    };
    let mut latest = Latest {
        progress: initial_progress(&spec),
        events: VecDeque::new(),
    };
    latest.event("acquiring", "Фиксация свечей и пропусков исследования");
    let outcome = execute_inner(
        pool,
        id,
        &spec,
        market_url,
        market_key,
        config,
        stop,
        started,
        &mut latest,
    )
    .await;
    latest.progress.phase = StudyPhase::Cleanup;
    latest.progress.elapsed_seconds = started.elapsed().as_secs_f64();
    // execute_inner has joined CPU work and released all raw input before the
    // terminal update releases the unique active-study slot.
    let (status, result, error,archive) = match outcome {
        Ok((mut outcome,archive)) => {
            let cancelled = outcome.reason == TerminationReason::Cancelled;
            outcome.progress = latest.progress.clone();
            let status = if cancelled { "cancelled" } else { "completed" };
            latest.event(
                status,
                if cancelled {
                    "Исследование остановлено; сохранён только завершённый результат"
                } else {
                    "Исследование завершено"
                },
            );
            (status, Some(json!(outcome)), None,archive)
        }
        Err(error) => {
            eprintln!("optimization study failed: id={id} code={}", error.code);
            latest.event("failed", &error.message);
            (
                "failed",
                None,
                Some(json!({"code":error.code,"message":error.message})),
                None,
            )
        }
    };
    drop(spec);
    finish_retry(
        pool,
        TerminalPayload {
            id,
            status,
            progress: json!(latest.progress),
            result,
            archive,
            error,
            events: json!(latest.events),
        },
        stop,
        available,
    )
    .await;
    println!(
        "optimization study resources released: id={id} elapsedSeconds={:.3}",
        started.elapsed().as_secs_f64()
    );
}

struct TerminalPayload {
    id: i64,
    status: &'static str,
    progress: Value,
    result: Option<Value>,
    archive:Option<setups_db::study_display::ManualArchive>,
    error: Option<Value>,
    events: Value,
}

async fn finish_retry(
    pool: &PgPool,
    mut payload: TerminalPayload,
    stop: &CancellationToken,
    available: &AtomicBool,
) {
    // All raw snapshot/CPU references have been released. A transient DB outage
    // retains exactly one bounded terminal payload, never an input or trial log.
    if payload.result.as_ref().is_some_and(|value| {
        serde_json::to_vec(value).map_or(true, |bytes| bytes.len() > 8 * 1024 * 1024)
    }) {
        payload.status = "failed";
        payload.result = None;
        payload.archive=None;
        payload.error = Some(
            json!({"code":"resource_limit","message":"Итог исследования превышает допустимый размер"}),
        );
    }
    let mut failures = 0u64;
    let mut shutdown_deadline = None;
    loop {
        if stop.is_cancelled() {
            payload.status = "failed";
            payload.result = None;
            payload.archive=None;
            payload.error = Some(
                json!({"code":"interrupted_by_restart","message":"Исследование прервано остановкой сервера"}),
            );
            payload.events = json!([{ "at":chrono::Utc::now().to_rfc3339(),"kind":"failed","message":"Исследование прервано остановкой сервера" }]);
            shutdown_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + Duration::from_secs(2));
        }
        let finish = db::finish_with_original_archive(
            pool,
            payload.id,
            payload.status,
            &payload.progress,
            payload.result.as_ref(),
            payload.error.as_ref(),
            &payload.events,
            payload.archive.as_ref(),
        );
        let result = if let Some(deadline) = shutdown_deadline {
            match tokio::time::timeout_at(deadline, finish).await {
                Ok(result) => result,
                Err(_) => {
                    eprintln!(
                        "optimization shutdown terminal persistence deferred to startup: id={}",
                        payload.id
                    );
                    return;
                }
            }
        } else {
            tokio::select! {result=finish=>result,_=stop.cancelled()=>continue}
        };
        match result {
            Ok(()) => return,
            Err(error) => {
                if settle_archive_failure(&mut payload,&error) {continue;}
                available.store(false, Ordering::SeqCst);
                if failures.is_multiple_of(60) {
                    eprintln!(
                        "optimization terminal persistence retry: id={} failures={failures} {error}",
                        payload.id
                    );
                }
                failures = failures.saturating_add(1);
                if shutdown_deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
                {
                    eprintln!(
                        "optimization shutdown terminal persistence deferred to startup: id={}",
                        payload.id
                    );
                    return;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

fn settle_archive_failure(payload:&mut TerminalPayload,error:&setups_db::DbError)->bool {
    if payload.archive.is_none() || setups_db::continuous::recovery::is_transient(error) {return false;}
    // Database availability/trigger failures are not evidence that the paired
    // scientific archive is invalid. Only explicit archive validation/quota
    // failures may discard it; all other failures retain the retry payload.
    if !matches!(error,setups_db::DbError::Json(message) if message.starts_with("study_display_")) {return false;}
    // Drop the bounded archive exactly once. Only the small visible failure
    // continues through DB availability retry; immutable/quota errors do not.
    let message:String=error.to_string().chars().take(400).map(|c|if c.is_control(){' '}else{c}).collect();
    eprintln!("optimization original archive failed: id={} code=original_archive_persistence_failed {message}",payload.id);
    payload.status="failed";payload.result=None;payload.archive=None;
    payload.error=Some(json!({"code":"original_archive_persistence_failed","message":message}));
    true
}

#[derive(Debug)]
pub(crate) struct JobError {
    pub(crate) code: &'static str,
    pub(crate) message: String,
    manual_output_budget_failure: Option<Box<setups_optimizer::ResistanceManualOutputBudgetFailure>>,
    manual_visit_failure: Option<Box<setups_optimizer::ResistanceManualVisitFailure>>,
}
impl JobError {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into().chars().take(500).collect(),
            manual_output_budget_failure: None,
            manual_visit_failure: None,
        }
    }
}

fn empty_outcome(latest: &Latest, reason: TerminationReason) -> StudyOutcome {
    StudyOutcome {
        progress: latest.progress.clone(),
        best: None,
        reason,
        baseline: None,
        invalid_proposals: 0,
        detector_passes: 0,
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_inner(
    pool: &PgPool,
    id: i64,
    spec: &StudyRequest,
    market_url: &str,
    market_key: &str,
    config: &OptimizationConfig,
    stop: &CancellationToken,
    started: Instant,
    latest: &mut Latest,
) -> Result<(StudyOutcome,Option<setups_db::study_display::ManualArchive>), JobError> {
    let deadline = tokio::time::Instant::from_std(started) + Duration::from_secs(spec.max_seconds);
    persist(pool, id, latest)
        .await
        .map_err(|e| JobError::new("database_error", e))?;
    let input = {
        let acquisition = snapshot::acquire(spec, market_url, market_key, config);
        tokio::pin!(acquisition);
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(JobError::new("interrupted_by_restart","Исследование прервано остановкой сервера")),
                _ = tokio::time::sleep_until(deadline) => return Ok((empty_outcome(latest,TerminationReason::TimeBudget),None)),
                result = &mut acquisition => break result?,
                _ = tokio::time::sleep(POLL) => {
                    if db::cancellation_requested(pool,id).await.map_err(|e| JobError::new("database_error",e.to_string()))? {
                        return Ok((empty_outcome(latest,TerminationReason::Cancelled),None));
                    }
                    latest.progress.elapsed_seconds = started.elapsed().as_secs_f64();
                }
            }
        }
    };
    latest.event(
        "snapshot_ready",
        "Неизменный снимок подготовлен; запуск поиска",
    );
    let acquisition_elapsed = started.elapsed().as_secs_f64();
    let cancel = Arc::new(CancelToken::new());
    let cpu_cancel = cancel.clone();
    let deadline_cancel = cancel.clone();
    let shutdown = stop.clone();
    let watchdog = tokio::spawn(async move {
        tokio::select! { _=tokio::time::sleep_until(deadline)=>{}, _=shutdown.cancelled()=>{} }
        deadline_cancel.cancel();
    });
    let cpu_spec = spec.clone();
    let limits = config.study_limits();
    let mut callback_state = latest.clone();
    let (sender, mut receiver) = watch::channel(callback_state.clone());
    let mut cpu = tokio::task::spawn_blocking(move || {
        // All merging happens synchronously on the evaluator thread BEFORE
        // publication. A slow DB writer can skip snapshots, not events.
        setups_optimizer::run_study_with_original_minutes(&cpu_spec, &input, &limits, &cpu_cancel, move |update| {
            callback_state.merge(update, acquisition_elapsed);
            sender.send_replace(callback_state.clone());
        })
    });
    let mut forced_reason = None;
    let mut persistence_error = None;
    let mut tick = tokio::time::interval(POLL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_saved = Instant::now();
    let result = loop {
        tokio::select! {
            result = &mut cpu => break result,
            _ = tick.tick() => {
                *latest = receiver.borrow_and_update().clone();
                latest.progress.elapsed_seconds = started.elapsed().as_secs_f64();
                if forced_reason.is_none() {
                    if stop.is_cancelled() {
                        forced_reason = Some(TerminationReason::Cancelled);
                    } else {
                        match db::cancellation_requested(pool,id).await {
                            Ok(true) => forced_reason = Some(TerminationReason::Cancelled),
                            Ok(false) => if tokio::time::Instant::now() >= deadline { forced_reason = Some(TerminationReason::TimeBudget); },
                            Err(error) => { persistence_error = Some(error.to_string()); cancel.cancel(); }
                        }
                    }
                    if forced_reason.is_some() { cancel.cancel(); }
                }
                if last_saved.elapsed() >= Duration::from_millis(500) && persistence_error.is_none() {
                    if let Err(error) = persist(pool,id,latest).await { persistence_error=Some(error); cancel.cancel(); }
                    last_saved=Instant::now();
                }
            }
        }
    };
    watchdog.abort();
    let _ = watchdog.await;
    *latest = receiver.borrow().clone();
    if stop.is_cancelled() {
        return Err(JobError::new(
            "interrupted_by_restart",
            "Исследование прервано остановкой сервера",
        ));
    }
    if let Some(error) = persistence_error {
        return Err(JobError::new("database_error", error));
    }
    let (mut outcome,archive) = result.map_err(|_| JobError::new("worker_failed","Вычислительная задача завершилась с ошибкой"))?
        .map_err(|error| match error {
            setups_optimizer::StudyError::ResourceLimit { .. } => JobError::new("resource_limit",format!("{error}. Уменьшите область исследования или увеличьте соответствующий OPTIMIZATION_* лимит.")),
            _ => JobError::new("evaluation_failed",error.to_string()),
        })?;
    latest.progress = outcome.progress.clone();
    if forced_reason.is_none() && tokio::time::Instant::now() >= deadline {
        forced_reason = Some(TerminationReason::TimeBudget);
    }
    if let Some(reason) = forced_reason {
        outcome.reason = reason;
        if let Some(best) = &mut outcome.best {
            best.partial = reason == TerminationReason::Cancelled;
        }
    }
    let archive=archive.map(|archive|setups_db::study_display::ManualArchive {
        observation_cutoff:archive.observation_cutoff,tp_pct:archive.minutes.tp_pct,sl_pct:archive.minutes.sl_pct,
        model_daily:archive.minutes.model_daily,
        kernel:archive.minutes.evaluator,minutes:archive.minutes.points.into_iter().map(|p|setups_db::study_display::OriginalMinute {
            signal_close_unix:p.signal_close_unix,sum_r:p.sum_r,closed_count:p.closed_count,tp_count:p.tp_count,sl_count:p.sl_count,
        }).collect(),
    });
    if outcome.best.is_some() && archive.is_none() {
        return Err(JobError::new("original_archive_missing","Завершённый победитель не содержит исходного временного архива"));
    }
    Ok((outcome,archive))
}

fn supported_triangle_version(spec: &StudyRequest) -> bool {
    setups_domain::triangles::manual_triangle_version(&spec.algorithm_id, &spec.algorithm_version).is_some()
}

#[cfg(test)]
#[path = "optimization/native_http_admission_tests.rs"]
mod native_http_admission_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn detail_response_keeps_recommendation_and_forecast_comparison_separate() {
        let at = chrono::DateTime::from_timestamp(1_794_096_000, 0).unwrap();
        let record = StudyRecord {
            id: 58,
            status: "completed".into(),
            spec: json!({"trendMode":"blend"}),
            progress: json!({}),
            result: Some(json!({"best":{"trendMode":"blend","matrix":[
                {"tpPct":18,"slPct":6,"forecastRiskExpectancy":1.08,"meanRiskExpectancy":0.53}
            ]}})),
            error: None,
            created_at: at,
            updated_at: at,
            events: json!([]),
            origin: "continuous".into(),
            owner_id: "admin".into(),
            continuous_generation_id: Some(54),
            continuous_slot_id: Some(7),
            manual_control: None,
        };
        let recommended = db::RecommendedPair {
            tp_pct: 20.0,
            sl_pct: 6.0,
            mean_r: 0.421875,
            forecast_r: Some(0.9923253),
            decision_r: Some(0.8211902),
            adaptive_accepted: Some(true),
        };
        let response = record_response_with_pair(StatusCode::OK, record, Some(recommended));
        assert_eq!(response.headers()["cache-control"], "no-store");
        let bytes = axum::body::to_bytes(response.into_body(), 16_384).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["recommendedPair"], json!(recommended));
        assert_eq!(body["forecastBest"], json!({"tpPct":18.0,"slPct":6.0,"forecastR":1.08,"meanR":0.53}));
        assert!(body["result"].get("selectedCell").is_none(), "old scientific result need not contain selectedCell");
    }

    fn terminal_archive() -> TerminalPayload {
        TerminalPayload{id:1,status:"completed",progress:json!({}),result:Some(json!({"best":{"score":1.0}})),error:None,events:json!([]),
            archive:Some(setups_db::study_display::ManualArchive{observation_cutoff:120,tp_pct:8.0,sl_pct:4.0,kernel:"original-manual-close-1".into(),model_daily:None,
                minutes:vec![setups_db::study_display::OriginalMinute{signal_close_unix:60,sum_r:2.0,closed_count:1,tp_count:1,sl_count:0}]})}
    }

    #[test]
    fn permanent_archive_quota_and_invariant_errors_settle_once_and_release_payload() {
        for code in ["study_display_ledger_resource_limit","study_display_manual_count_mismatch","study_display_immutable_ledger_conflict"] {
            let mut payload=terminal_archive();
            let error=setups_db::DbError::Json(code.into());
            assert!(settle_archive_failure(&mut payload,&error));
            assert_eq!(payload.status,"failed");assert!(payload.archive.is_none());assert!(payload.result.is_none());
            assert_eq!(payload.error.as_ref().unwrap()["code"],"original_archive_persistence_failed");
            assert!(payload.error.as_ref().unwrap()["message"].as_str().unwrap().contains(code));
            assert!(!settle_archive_failure(&mut payload,&error),"permanent archive cannot re-enter the archive retry path");
        }
    }

    #[test]
    fn transient_archive_database_error_keeps_the_same_bounded_retry_payload() {
        let mut payload=terminal_archive();let pointer=payload.archive.as_ref().unwrap().minutes.as_ptr();
        assert!(!settle_archive_failure(&mut payload,&setups_db::DbError::Sqlx(sqlx::Error::PoolClosed)));
        assert_eq!(payload.status,"completed");assert_eq!(payload.archive.as_ref().unwrap().minutes.as_ptr(),pointer);
        assert!(payload.result.is_some());assert!(payload.error.is_none());
    }

    #[test]
    fn synchronous_callback_merge_keeps_bounded_events_when_watch_is_overwritten() {
        let progress = StudyProgress {
            phase: StudyPhase::Initial,
            evaluated_candidates: 0,
            scorable_candidates: 0,
            max_trials: 100,
            elapsed_seconds: 0.0,
            best_score: None,
        };
        let mut state = Latest {
            progress: progress.clone(),
            events: VecDeque::new(),
        };
        let (sender, receiver) = watch::channel(state.clone());
        for i in 0..100 {
            let mut progress = progress.clone();
            progress.best_score = Some(i as f64);
            progress.evaluated_candidates = i;
            state.merge(
                StudyUpdate {
                    progress,
                    incumbent: None,
                    event: Some(StudyEvent {
                        at: String::new(),
                        kind: "incumbent".into(),
                        message: format!("{i}{}", "x".repeat(1000)),
                    }),
                },
                2.0,
            );
            sender.send_replace(state.clone());
        }
        let latest = receiver.borrow();
        assert_eq!(latest.progress.best_score, Some(99.0));
        assert_eq!(latest.events.len(), MAX_EVENTS);
        assert!(
            latest
                .events
                .iter()
                .all(|event| event.message.chars().count() <= 400)
        );
        assert!(latest.events.back().unwrap().message.starts_with("99"));
        assert_eq!(latest.progress.elapsed_seconds, 2.0);
        let value = json!(latest.progress);
        assert!(value.get("bestScore").is_some());
        assert!(value.get("incumbent").is_none());
    }
}
