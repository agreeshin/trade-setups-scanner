//! Durable manual/automatic post-start diagnostics. No live outcome or replay cache.
pub mod display;
pub mod legacy;
pub mod legacy_cli;
pub mod legacy_runtime;
pub(crate) mod model;
mod projection;
mod runtime;
#[cfg(test)]
pub(crate) use runtime::tests::source as test_source;
use crate::replay::{ReplayState, guard_auth};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
pub use runtime::{ActualHandle, start_actual_runtime};
#[cfg(test)]
pub(crate) use runtime::{schedule_ticket, start_lost_ack_fixture};
#[cfg(test)]
pub(crate) async fn fixture_actual_owner(state: &ReplayState) -> sqlx::PgConnection {
    runtime::connect_owner(state).await.unwrap().unwrap()
}
#[cfg(feature = "replay-test-support")]
pub use runtime::{start_actual_runtime_with_fixture, start_actual_runtime_with_modules};
use serde::Deserialize;
use serde_json::{Value, json};
use setups_db::study_actual as db;
use std::{collections::HashMap, sync::Arc};

fn reply(status: StatusCode, value: Value) -> Response {
    (status, [("cache-control", "no-store")], Json(value)).into_response()
}
fn error(status: StatusCode, code: &str) -> Response {
    reply(status, json!({"error":code}))
}

#[cfg(feature = "replay-test-support")]
pub async fn admit_actual_fixture(
    state: &ReplayState, owner: &str, study: i64, cutoff: i64, allowed: model::ActualFixtures,
) -> Result<db::Admission, &'static str> {
    let (source, work) = model::fixture_source(&state.pool, study, owner, cutoff, allowed).await?;
    db::admit(&state.pool, db::Request {
        owner, study, job: &format!("{:032x}", rand::random::<u128>()),
        start: source.execution_started_at, cutoff, source: &json!(source),
        identity: &source.source_identity, work, limits: &state.limits,
    }).await.map_err(|_| "study_actual_storage_unavailable")
}
pub fn study_actual_router(state: Arc<ReplayState>) -> Router {
    Router::new()
        .route("/v1/optimization-studies/{id}/actual", get(detail))
        .route(
            "/v1/optimization-studies/actual/continuous",
            get(continuous_get).put(continuous_put),
        )
        .route(
            "/v1/optimization-studies/{id}/actual/refresh",
            post(refresh),
        )
        .route("/v1/optimization-studies/{id}/actual/setups", get(setups))
        .layer(DefaultBodyLimit::max(256))
        .with_state(state)
}

pub fn dto(row: &Value) -> Value {
    let completed = row["status"] == "completed";
    let totals = &row["totals"];
    let extra = json!({"studyId":row["study_id"],"jobId":row["job_id"],"revision":row["revision"],"status":row["status"],"stage":row["stage"],
        "eligibility":{"eligible":true,"reason":null},"sourceIdentity":row["source_identity"],"source":row["sourceFacts"],"executionStartedAt":row["execution_started_at"],"fromUnix":row["sourceFacts"]["researchPeriodEndUnix"].as_i64().or_else(||row["execution_started_at"].as_str().and_then(|s|chrono::DateTime::parse_from_rfc3339(s).ok()).map(|s|s.timestamp())),
        "observedThroughUnix":row["observed_through_unix"],"requestedAt":row["requested_at"],"startedAt":row["started_at"],"completedAt":row["completed_at"],
        "replayBatchId":if completed {row["batch_id"].clone()}else{Value::Null},"progress":row["progress"],"counts":if completed{totals.clone()}else{Value::Null},
        "meanR":if completed{totals["meanR"].clone()}else{Value::Null},"error":row["error"],"report":if completed{row["report"].clone()}else{Value::Null}});
    let mut value = extra;
    value
        .as_object_mut()
        .unwrap()
        .extend(db::compact_summary(row).as_object().unwrap().clone());
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;
    #[tokio::test]
    async fn every_actual_route_authenticates_before_any_database_or_market_read() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/unused_test")
            .unwrap();
        let app = study_actual_router(Arc::new(ReplayState {
            pool,
            auth: Arc::new(crate::SessionAuth::new(&["fixture-key".into()])),
            market_url: "http://127.0.0.1:1".into(),
            market_key: "fixture".into(),
            limits: Default::default(),
        }));
        for (method, url) in [
            ("GET", "/v1/optimization-studies/1/actual"),
            ("POST", "/v1/optimization-studies/1/actual/refresh"),
            ("GET", "/v1/optimization-studies/1/actual/setups?revision=1"),
            (
                "GET",
                "/v1/optimization-studies/1/actual/setups?revision=1&hideGateFailed=false",
            ),
            (
                "GET",
                "/v1/optimization-studies/1/actual/setups?revision=1&hideGateFailed=invalid",
            ),
            (
                "GET",
                "/v1/optimization-studies/actual/continuous?algorithmId=price_volume_spike",
            ),
            (
                "PUT",
                "/v1/optimization-studies/actual/continuous?algorithmId=price_volume_spike",
            ),
        ] {
            let response = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(url)
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{url}");
        }
    }

    #[tokio::test]
    async fn setups_query_is_strict_and_rejected_before_any_database_read() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/unused_test")
            .unwrap();
        let app = study_actual_router(Arc::new(ReplayState {
            pool,
            auth: Arc::new(crate::SessionAuth::new(&["fixture-key".into()])),
            market_url: "http://127.0.0.1:1".into(),
            market_key: "fixture".into(),
            limits: Default::default(),
        }));
        for query in [
            "",
            "revision=0",
            "revision=-1",
            "revision=1&offset=-1",
            "revision=1&limit=0",
            "revision=1&limit=101",
            "revision=1&limit=bad",
            "revision=1&revision=2",
            "revision=1&ownerId=foreign",
            "revision=1&hideGateFailed=true&hideGateFailed=false",
            "revision=1&hide_gate_failed=false",
            "revision=9223372036854775808",
        ]
        .into_iter()
        .map(str::to_owned)
        .chain(
            [
                "", "1", "0", "TRUE", "False", "yes", "null", "%20true", "false%20",
            ]
            .into_iter()
            .map(|value| format!("revision=1&hideGateFailed={value}")),
        ) {
            let response = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .uri(format!("/v1/optimization-studies/1/actual/setups?{query}"))
                        .header("x-api-key", "fixture-key")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
            let body = http_body_util::BodyExt::collect(response.into_body())
                .await
                .unwrap()
                .to_bytes();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["error"],
                "invalid_query"
            );
        }
        for (query, expected) in [
            ("revision=1", true),
            ("revision=1&hideGateFailed=true", true),
            ("revision=1&hideGateFailed=false", false),
        ] {
            let Query(parsed) =
                Query::<SetupsQuery>::try_from_uri(&format!("/?{query}").parse().unwrap()).unwrap();
            assert_eq!(parsed.hide_gate_failed, expected);
            assert_eq!((parsed.revision, parsed.offset, parsed.limit), (1, 0, 50));
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContinuousQuery {
    algorithm_id: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContinuousPut {
    enabled: bool,
    from_date: String,
    revision: i64,
    time_zone: Option<String>,
}
type ContinuousQueryResult =
    Result<Query<ContinuousQuery>, axum::extract::rejection::QueryRejection>;
async fn continuous_get(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    query: ContinuousQueryResult,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, false) {
        return e;
    }
    let Ok(Query(q)) = query else {
        return error(StatusCode::BAD_REQUEST, "invalid_query");
    };
    if !db::continuous::valid_algorithm(&q.algorithm_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_algorithm_id");
    }
    match db::continuous::state(&state.pool, "admin", &q.algorithm_id).await {
        Ok(v) => reply(StatusCode::OK, v),
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "study_actual_storage_unavailable",
        ),
    }
}
async fn continuous_put(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    query: ContinuousQueryResult,
    body: Result<Json<ContinuousPut>, axum::extract::rejection::JsonRejection>,
) -> Response {
    // HTTP principal remains the existing single admin; persistence is owner-aware.
    if let Err(e) = guard_auth(&state.auth, &headers, true) {
        return e;
    }
    let Ok(Query(q)) = query else {
        return error(StatusCode::BAD_REQUEST, "invalid_query");
    };
    let Ok(Json(b)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid_body");
    };
    if !db::continuous::valid_algorithm(&q.algorithm_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_algorithm_id");
    }
    if b.revision <= 0 {
        return error(StatusCode::BAD_REQUEST, "invalid_revision");
    }
    if b.enabled && !db::continuous::automatic_supported(&q.algorithm_id) {
        return error(
            StatusCode::CONFLICT,
            "study_actual_native_refresh_unsupported",
        );
    }
    let zone = match b.time_zone {
        Some(zone) => zone,
        None => match db::continuous::ensure(&state.pool, "admin", &q.algorithm_id).await {
            Ok(s) => s.time_zone,
            Err(_) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "study_actual_storage_unavailable",
                );
            }
        },
    };
    match db::continuous::configure(
        &state.pool,
        "admin",
        &q.algorithm_id,
        b.revision,
        b.enabled,
        &b.from_date,
        &zone,
    )
    .await
    {
        Ok(db::continuous::Configure::Saved(_)) => {
            match db::continuous::state(&state.pool, "admin", &q.algorithm_id).await {
                Ok(v) => reply(StatusCode::OK, v),
                Err(_) => error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "study_actual_storage_unavailable",
                ),
            }
        }
        Ok(db::continuous::Configure::Conflict(current)) => reply(
            StatusCode::CONFLICT,
            json!({"error":"study_actual_configuration_changed","current":current}),
        ),
        Ok(db::continuous::Configure::Unsupported) => error(
            StatusCode::CONFLICT,
            "study_actual_native_refresh_unsupported",
        ),
        Ok(db::continuous::Configure::Invalid(code)) => error(StatusCode::BAD_REQUEST, code),
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "study_actual_storage_unavailable",
        ),
    }
}
async fn owns(state: &ReplayState, id: i64) -> Result<(), Response> {
    // Authorization is scalar; do not decode an unbounded study before the
    // original reader's owner-scoped snapshot and byte guards can run.
    match sqlx::query_scalar::<_,bool>("select exists(select 1 from optimization_studies where id=$1 and owner_id=$2)")
        .bind(id).bind("admin").fetch_one(&state.pool).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(error(StatusCode::NOT_FOUND, "study_not_found")),
        Err(_) => Err(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "study_actual_storage_unavailable",
        )),
    }
}
async fn detail(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, false) {
        return e;
    }
    if let Err(e) = owns(&state, id).await {
        return e;
    }
    if let Some(zone) = query.get("timeZone") {
        return match display::detail(&state.pool, "admin", id, zone).await {
            Ok(value) => reply(StatusCode::OK, value),
            Err("invalid_time_zone") => error(StatusCode::BAD_REQUEST, "invalid_time_zone"),
            Err(reason) => error(StatusCode::INTERNAL_SERVER_ERROR, reason),
        };
    }
    match db::get(&state.pool, "admin", id).await {
        Ok(Some(row)) => reply(StatusCode::OK, dto(&row)),
        Ok(None) => {
            let eligibility = match model::source(
                &state.pool,
                id,
                "admin",
                chrono::Utc::now().timestamp().div_euclid(60) * 60,
            )
            .await
            {
                Ok(_) => json!({"eligible":true,"reason":null}),
                Err(reason) => json!({"eligible":false,"reason":reason}),
            };
            reply(
                StatusCode::OK,
                json!({"studyId":id,"eligibility":eligibility,"jobId":null,"revision":0,"status":"not_calculated","stage":null,"executionStartedAt":null,"fromUnix":null,"observedThroughUnix":null,"requestedAt":null,"startedAt":null,"completedAt":null,"replayBatchId":null,"progress":{},"counts":null,"meanR":null,"lastSetupAt":null,"error":null,"report":null}),
            )
        }
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "study_actual_storage_unavailable",
        ),
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

#[derive(Debug)]
enum PreparationError {
    Ineligible(&'static str),
    Resource,
    Market(&'static str),
    Timeout,
}

async fn prepare_source(
    state: &ReplayState, owner: &str, id: i64, cutoff: i64,
) -> Result<(model::Source, i64), PreparationError> {
    use PreparationError::*;
    let (source, work) = model::source_with_work(&state.pool, id, owner, cutoff).await.map_err(Ineligible)?;
    if source.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
        let _permit = crate::resources::ComputeBudget::process().try_acquire(1, 64 << 20, 0).ok_or(Resource)?;
        return prepare_canonical_source(source, cutoff, &state.market_url, &state.market_key).await;
    }
    if crate::optimization::triangle_direction(&source.algorithm_id).is_none() {
        return Ok((source, work));
    }
    let _permit = crate::resources::ComputeBudget::process().try_acquire(1, 64 << 20, 0).ok_or(Resource)?;
    let (artifact, _, identity) = crate::study_presentation::original(
        &state.pool, owner, id, &model::OriginalSource::from(&source),
    ).await.map_err(Ineligible)?;
    let original = &artifact.source;
    if identity != source.source_identity || original.study_id != id.to_string()
        || original.provenance.algorithm_id != source.algorithm_id
        || original.provenance.algorithm_version != source.algorithm_version
        || original.provenance.to_unix != source.replay_start().map_err(Ineligible)?.timestamp()
        || json!(original.direction) != json!(source.direction)
        || original.tp_pct != source.tp_pct || original.sl_pct != source.sl_pct
    {
        return Err(Ineligible("study_actual_source_invalid"));
    }
    if original.provenance.observation_cutoff > cutoff {
        return Err(Ineligible("combined_cutoff_invalid"));
    }
    drop(artifact);
    prepare_canonical_source(source, cutoff, &state.market_url, &state.market_key).await
}

async fn prepare_canonical_source(
    mut source: model::Source, cutoff: i64, url: &str, key: &str,
) -> Result<(model::Source, i64), PreparationError> {
    use PreparationError::*;
    if source.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
        runtime::validate_resistance_source(&source, cutoff).map_err(Ineligible)?;
        if cutoff <= 0 || cutoff % 60 != 0 { return Err(Ineligible("study_actual_source_invalid")); }
    }
    let inputs = crate::optimization::snapshot::exact::actual_prefixes(
        &source.instruments, cutoff, url, key,
    );
    source.canonical_inputs = tokio::time::timeout(std::time::Duration::from_secs(15), inputs).await
        .map_err(|_| Timeout)?.map_err(|e| Market(e.code))?;
    let work = source.canonical_work(cutoff).map_err(Ineligible)?;
    Ok((source, work))
}

#[cfg(test)]
#[tokio::test]
async fn resistance_preparation_uses_each_history_origin_and_rejects_future_history() {
    use axum::{Router, routing::{get, post}};
    use setups_domain::resistance::{RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION};
    let mut source = runtime::tests::source();
    source.algorithm_id = RESISTANCE_SHORT_ALGORITHM_ID.into();
    source.algorithm_version = RESISTANCE_SHORT_ALGORITHM_VERSION.into();
    source.params = serde_json::Value::Null;
    source.native_params = Some(Default::default());
    source.research_period_end_unix = Some(600);
    let mut second = source.instruments[0].clone();
    second.symbol = "SECOND".into();
    source.instruments.push(second);
    let app = Router::new().route("/v1/instruments", get(|| async { Json(json!({"instruments":[
        {"id":42,"exchange":"fixture","category":"linear","symbol":"FIX","status":"active"},
        {"id":43,"exchange":"fixture","category":"linear","symbol":"SECOND","status":"active"}
    ]})) })).route("/v1/candles/tail-batch", post(|Json(body): Json<serde_json::Value>| async move {
        let id = &body["readGuards"][0]["instrumentId"];
        Json(json!({"checkedAt":"2026-12-15T00:00:00Z","instruments":[{
            "instrumentId":id,"status":"known","earliestStoredOpenTimeUnix":if id == 42 { 60 } else { 720 },
            "candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
            "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (prepared, work) = prepare_canonical_source(source.clone(), 1200, &url, "fixture").await.unwrap();
    assert_eq!(prepared.canonical_inputs, [(42, 60), (43, 720)]);
    assert_eq!(work, 19 + 8);
    assert_eq!(prepared.native_params, source.native_params);
    assert!(matches!(prepare_canonical_source(source, 660, &url, "fixture").await, Err(PreparationError::Market(_))));
    server.abort();
}

async fn refresh(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    #[cfg(test)] clock: Option<axum::Extension<chrono::DateTime<chrono::Utc>>>,
    body: Result<Json<Empty>, axum::extract::rejection::JsonRejection>,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, true) {
        return e;
    }
    if let Err(e) = owns(&state, id).await {
        return e;
    }
    if body.is_err() {
        return error(StatusCode::BAD_REQUEST, "invalid_body");
    }
    // Read-only busy reconciliation before potentially expensive provenance loading.
    if let Ok(Some(row)) = db::get(&state.pool, "admin", id).await {
        if matches!(row["status"].as_str(), Some("queued" | "running")) {
            return reply(
                StatusCode::CONFLICT,
                json!({"error":"study_actual_busy","actual":dto(&row)}),
            );
        }
    }
    let now = chrono::Utc::now();
    #[cfg(test)]
    let now = clock.map_or(now, |at|at.0);
    let cutoff = now.timestamp().div_euclid(60) * 60;
    let (source, work) = match prepare_source(&state, "admin", id, cutoff).await {
        Ok(v) => v,
        Err(PreparationError::Resource) => return error(StatusCode::TOO_MANY_REQUESTS, "resource_limit"),
        Err(PreparationError::Timeout) => return error(StatusCode::SERVICE_UNAVAILABLE, "market_data_unavailable"),
        Err(PreparationError::Ineligible(reason) | PreparationError::Market(reason)) => {
            return reply(
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({"error":"study_actual_ineligible","reason":reason}),
            );
        }
    };
    let job = format!("{:032x}", rand::random::<u128>());
    let value = json!(source);
    match db::admit(
        &state.pool,
        db::Request {
            owner: "admin",
            study: id,
            job: &job,
            start: source.execution_started_at,
            cutoff,
            source: &value,
            identity: &source.source_identity,
            work,
            limits: &state.limits,
        },
    )
    .await
    {
        Ok(db::Admission::Created(row)) => reply(StatusCode::ACCEPTED, dto(&row)),
        Ok(db::Admission::Busy(row)) => reply(
            StatusCode::CONFLICT,
            json!({"error":"study_actual_busy","actual":dto(&row)}),
        ),
        Ok(db::Admission::Resource) => error(StatusCode::TOO_MANY_REQUESTS, "resource_limit"),
        Ok(db::Admission::SourceChanged) => {
            error(StatusCode::CONFLICT, "study_actual_source_changed")
        }
        Ok(db::Admission::Deferred) => {
            error(StatusCode::CONFLICT, "study_actual_admission_changed")
        }
        Err(e) => {
            eprintln!(
                "study_actual outcome=error stage=admission error_class=storage study_id={id} cause={e}"
            );
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "study_actual_storage_unavailable",
            )
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SetupsQuery {
    revision: i64,
    #[serde(default)]
    offset: i64,
    #[serde(default = "default_page_limit")]
    limit: i64,
    #[serde(default = "default_hide_gate_failed")]
    hide_gate_failed: bool,
}
fn default_page_limit() -> i64 {
    50
}
fn default_hide_gate_failed() -> bool {
    true
}
async fn setups(
    State(state): State<Arc<ReplayState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    query: Result<Query<SetupsQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, false) {
        return e;
    }
    let Ok(Query(q)) = query else {
        return error(StatusCode::BAD_REQUEST, "invalid_query");
    };
    let SetupsQuery {
        revision,
        offset,
        limit,
        hide_gate_failed,
    } = q;
    if revision <= 0 || offset < 0 || !(1..=100).contains(&limit) {
        return error(StatusCode::BAD_REQUEST, "invalid_query");
    }
    if let Err(e) = owns(&state, id).await {
        return e;
    }
    // Job identity, filtered count and rows all belong to the same published snapshot.
    match db::filtered_page(
        &state.pool,
        "admin",
        id,
        revision,
        offset,
        limit,
        hide_gate_failed,
    )
    .await
    {
        Ok(Some(page)) => reply(
            StatusCode::OK,
            json!({"studyId":id,"jobId":page.job_id,"revision":revision,"retrospective":true,"total":page.total,"limit":limit,"offset":offset,"setups":page.setups}),
        ),
        Ok(None) => error(StatusCode::CONFLICT, "study_actual_revision_changed"),
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "study_actual_storage_unavailable",
        ),
    }
}
