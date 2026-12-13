use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
    http::{Request, StatusCode},
    routing::get,
};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{Value, json};
use setups_api::{
    SessionAuth,
    config::OptimizationConfig,
    optimization::{OptimizationState, optimization_router, start_optimization_runtime},
};
use setups_db::optimization::{self as db, Admission};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use std::{
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tower::ServiceExt;
#[path="optimization/manual.rs"]
mod manual_tests;
#[path="optimization/manual_recovery_faults.rs"]
mod manual_recovery_faults;

fn spec() -> Value {
    json!({"algorithmId":"price_volume_spike","algorithmVersion":"1.1.1",
        "algorithmParams":{"priceGrowthPct":"1","windowMinutes":1,"baselineLongDays":1,"baselineShortDays":1,"volumeMultiplier":"0.1","cooldownMinutes":0,"maxGapPercent":"1","maxConsecutiveGapMinutes":5,"requiredRecentMinutes":1},
        "algorithmSearch":{},"analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},"analyticsSearch":{},
        "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],
        "fromUnix":172800,"toUnix":173400,"direction":"long","tpLevels":[4],"slLevels":[4],"horizonMinutes":60,"maxTrials":1,"maxSeconds":30,"seed":42})
}

fn app(pool: PgPool, config: OptimizationConfig) -> Router {
    app_with_health(
        pool,
        config,
        Arc::new(std::sync::atomic::AtomicBool::new(true)),
    )
}
fn app_with_health(
    pool: PgPool,
    config: OptimizationConfig,
    available: Arc<std::sync::atomic::AtomicBool>,
) -> Router {
    optimization_router(Arc::new(OptimizationState {
        pool,
        config,
        auth: Arc::new(SessionAuth::new(&["test-key".into()])),
        notify: Arc::new(tokio::sync::Notify::new()),
        available,
    }))
}

async fn request(app: &Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    request_raw(app, method, path, body.to_string()).await
}

async fn request_raw(app: &Router, method: &str, path: &str, body: String) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("x-api-key", "test-key")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn sum_web_recipe_is_rejected_before_new_study_or_draft_database_admission() {
    let pool = PgPoolOptions::new().connect_lazy("postgres://unused:unused@127.0.0.1:1/unused_test").unwrap();
    let app = app(pool, OptimizationConfig::default());
    let recipe=json!({"method":"trend_sum_r","version":1,"bendDays":"linear"});
    for mode in ["mean","forecast","blend"] {
        let mut body=spec();body["forecast"]=recipe.clone();body["trendMode"]=json!(mode);
        let (status,error)=request(&app,"POST","/v1/optimization-studies",body).await;
        assert_eq!(status,StatusCode::BAD_REQUEST);assert_eq!(error["error"],"invalid_request");
        assert!(error["message"].as_str().unwrap().contains("WrongMethod"));
    }
    for method in ["trend_sum_r","unknown"] {
        for value in [json!({"forecast":{"method":method,"version":1,"bendDays":"linear"}}),
            json!({"version":1,"shared":{"scope":{"forecast":{"method":method,"version":1,"bendDays":"linear"}}}})] {
            let (status,error)=request(&app,"PUT","/v1/optimization-drafts/price_volume_spike",json!({"value":value})).await;
            assert_eq!(status,StatusCode::BAD_REQUEST);assert_eq!(error["error"],"unsupported_study_forecast");
        }
    }
}

#[tokio::test]
async fn routes_validate_without_database_access() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused_test")
        .unwrap();
    let app = app(pool, OptimizationConfig::default());
    for (field, value) in [
        ("algorithmId", json!("missing")),
        ("fromUnix", json!(172801)),
        ("maxTrials", json!(4097)),
        ("maxSeconds", json!(0)),
        ("setupMaturity", json!(0.15)),
        ("tpLevels", json!([4, 4])),
        ("algorithmSearch", json!({"priceDropPct":["4"]})),
        ("analyticsSearch", json!({"setupMaturity":[0.5]})),
    ] {
        let mut body = spec();
        body[field] = value;
        assert_eq!(
            request(&app, "POST", "/v1/optimization-studies", body)
                .await
                .0,
            StatusCode::BAD_REQUEST,
            "{field}"
        );
    }
    let mut body = spec();
    body["algorithmVersion"] = json!("old");
    assert_eq!(
        request(&app, "POST", "/v1/optimization-studies", body)
            .await
            .0,
        StatusCode::CONFLICT
    );
    for query in [
        "limit=0",
        "limit=101",
        "offset=-1",
        "offset=1.5",
        "offset=abc",
        "offset=9223372036854775808",
        "algorithmId=missing",
        "unexpected=1",
    ] {
        let (status, error) = request(
            &app,
            "GET",
            &format!("/v1/optimization-studies?{query}"),
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        assert_eq!(error, json!({"error":"invalid_query"}));
    }
    for method in ["GET", "DELETE"] {
        for id in [0, -1] {
            let (status, error) = request(
                &app,
                method,
                &format!("/v1/optimization-studies/{id}"),
                Value::Null,
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(error, json!({"error":"invalid_id"}));
        }
    }
}

#[tokio::test]
async fn frequency_gate_validation_precedes_runtime_admission() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused_test")
        .unwrap();
    let app = app_with_health(
        pool,
        OptimizationConfig::default(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    for value in [
        None,
        Some(json!(0)),
        Some(json!(0.6)),
        Some(json!(4)),
        Some(json!(f64::MAX)),
    ] {
        let mut body = spec();
        if let Some(value) = value {
            body["minSetupsPerDay"] = value;
        }
        let (status, error) = request(&app, "POST", "/v1/optimization-studies", body).await;
        // Valid requests reach the health boundary without touching the lazy DB.
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error["error"], "optimization_runtime_unavailable");
    }
    for value in [
        json!(-1),
        json!(-0.1),
        Value::Null,
        json!("NaN"),
        json!("Infinity"),
    ] {
        let mut body = spec();
        body["minSetupsPerDay"] = value.clone();
        let (status, error) = request(&app, "POST", "/v1/optimization-studies", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
        assert_eq!(
            error["error"],
            if value.is_number() {
                "invalid_request"
            } else {
                "invalid_body"
            }
        );
    }
    for literal in ["NaN", "Infinity", "-Infinity", "1e999"] {
        let mut body = spec().to_string();
        assert_eq!(body.pop(), Some('}'));
        body.push_str(&format!(",\"minSetupsPerDay\":{literal}}}"));
        let (status, error) = request_raw(&app, "POST", "/v1/optimization-studies", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{literal}");
        assert_eq!(error["error"], "invalid_body");
    }
}

#[tokio::test]
async fn all_routes_require_auth_and_cookie_mutations_require_origin_guard() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused_test")
        .unwrap();
    let auth = Arc::new(SessionAuth::new(&["test-key".into()]));
    let token = match auth.post_session(Some("test-key"), setups_api::now_ms()) {
        setups_api::auth::PostSessionResult::Issued { token, .. } => token,
        _ => panic!("session"),
    };
    let app = optimization_router(Arc::new(OptimizationState {
        pool,
        auth,
        config: OptimizationConfig::default(),
        notify: Arc::new(tokio::sync::Notify::new()),
        available: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    }));
    for (method, path) in [
        ("POST", "/v1/optimization-studies"),
        ("GET", "/v1/optimization-studies"),
        ("GET", "/v1/optimization-studies/1"),
        ("DELETE", "/v1/optimization-studies/1"),
        ("POST", "/v1/optimization-studies/1/cancel"),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .body(Body::from(spec().to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        if matches!(method, "POST" | "DELETE") {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .header("cookie", format!("platform_session={token}"))
                        .body(Body::from(spec().to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
    }
}

struct TestDb {
    admin: PgPool,
    pool: PgPool,
    name: String,
}

#[tokio::test]
async fn optimization_drafts_require_auth_and_cookie_mutation_origin_guard() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused_test")
        .unwrap();
    let auth = Arc::new(SessionAuth::new(&["test-key".into()]));
    let token = match auth.post_session(Some("test-key"), setups_api::now_ms()) {
        setups_api::auth::PostSessionResult::Issued { token, .. } => token,
        _ => panic!("session"),
    };
    let router = optimization_router(Arc::new(OptimizationState {
        pool,
        auth,
        config: OptimizationConfig::default(),
        notify: Arc::new(tokio::sync::Notify::new()),
        available: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    }));
    for method in ["GET", "PUT"] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri("/v1/optimization-drafts/price_volume_spike")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"value":{}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()["cache-control"], "no-store");
    }
    for valid_origin in [false, true] {
        let mut request = Request::builder()
            .method("PUT")
            .uri("/v1/optimization-drafts/missing")
            .header("content-type", "application/json")
            .header("cookie", format!("platform_session={token}"));
        if valid_origin {
            request = request
                .header("x-platform-request", "1")
                .header("origin", "http://localhost")
                .header("host", "localhost");
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::from(r#"{"value":{}}"#)).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            if valid_origin {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::FORBIDDEN
            }
        );
        assert_eq!(response.headers()["cache-control"], "no-store");
    }
    // A read-only cookie request does not need the mutation-origin headers.
    let response = router
        .oneshot(
            Request::builder()
                .uri("/v1/optimization-drafts/missing")
                .header("cookie", format!("platform_session={token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn optimization_drafts_validate_algorithm_object_and_body_limit_before_database() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused_test")
        .unwrap();
    let router = app(pool, OptimizationConfig::default());
    for algorithm in ["missing", "ui", "optimization-draft:price_volume_spike"] {
        for method in ["GET", "PUT"] {
            assert_eq!(
                request(
                    &router,
                    method,
                    &format!("/v1/optimization-drafts/{algorithm}"),
                    json!({"value":{}})
                )
                .await,
                (
                    StatusCode::BAD_REQUEST,
                    json!({"error":"unknown_algorithm"})
                )
            );
        }
    }
    for body in [
        json!(null),
        json!({}),
        json!({"value":null}),
        json!({"value":[]}),
        json!({"value":"draft"}),
        json!({"value":42}),
        json!({"value":{},"unexpected":true}),
    ] {
        assert_eq!(
            request(
                &router,
                "PUT",
                "/v1/optimization-drafts/price_volume_spike",
                body
            )
            .await,
            (StatusCode::BAD_REQUEST, json!({"error":"invalid_body"}))
        );
    }
    assert_eq!(
        request_raw(
            &router,
            "PUT",
            "/v1/optimization-drafts/price_volume_spike",
            "{".into()
        )
        .await,
        (StatusCode::BAD_REQUEST, json!({"error":"invalid_body"}))
    );
    assert_eq!(
        request(
            &router,
            "PUT",
            "/v1/optimization-drafts/price_volume_spike",
            json!({"value":{"padding":"x".repeat(262_144)}})
        )
        .await,
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            json!({"error":"body_too_large"})
        )
    );
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn optimization_drafts_round_trip_full_universe_and_isolate_algorithm_and_ui_settings() {
    let database = TestDb::new().await;
    let ui = json!({"replay":{"symbols":"BTCUSDT"},"sidebar":{"expanded":true},"unrelated":42});
    setups_db::settings_set(&database.pool, "ui", &ui)
        .await
        .unwrap();
    // Draft capacity and persistence are independent of optimizer admission and request limits.
    let router = app_with_health(
        database.pool.clone(),
        OptimizationConfig {
            max_request_bytes: 1024,
            ..Default::default()
        },
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    for algorithm in ["price_volume_spike", "price_drop_volume_spike"] {
        assert_eq!(
            request(
                &router,
                "GET",
                &format!("/v1/optimization-drafts/{algorithm}"),
                Value::Null
            )
            .await,
            (
                StatusCode::OK,
                json!({"algorithmId":algorithm,"value":null})
            )
        );
    }
    let draft = json!({"instruments":(0..822).map(|index|json!({"exchange":"bybit","category":"linear","symbol":format!("COIN{index}USDT")})).collect::<Vec<_>>(),
        "algorithmSearch":{"baselineLongDays":[14,30,60]},"manual":{"from":"2026-10-01"},"continuous":{"lookbackDays":30},"notes":"юникод"});
    let body = json!({"value":draft});
    assert!(body.to_string().len() > 16 * 1024);
    assert!(body.to_string().len() < 262_144);
    let path = "/v1/optimization-drafts/price_volume_spike";
    let expected = json!({"algorithmId":"price_volume_spike","value":draft});
    assert_eq!(
        request(&router, "PUT", path, body).await,
        (StatusCode::OK, expected.clone())
    );
    assert_eq!(
        request(&router, "GET", path, Value::Null).await,
        (StatusCode::OK, expected)
    );
    let other = json!({"algorithmId":"price_drop_volume_spike","value":{"sentinel":"other"}});
    assert_eq!(
        request(
            &router,
            "PUT",
            "/v1/optimization-drafts/price_drop_volume_spike",
            json!({"value":{"sentinel":"other"}})
        )
        .await,
        (StatusCode::OK, other.clone())
    );
    assert_eq!(
        request(
            &router,
            "GET",
            "/v1/optimization-drafts/price_drop_volume_spike",
            Value::Null
        )
        .await,
        (StatusCode::OK, other)
    );
    assert_eq!(
        setups_db::settings_get(&database.pool, "optimization-draft:price_volume_spike")
            .await
            .unwrap(),
        Some(draft)
    );
    assert_eq!(
        setups_db::settings_get(&database.pool, "ui").await.unwrap(),
        Some(ui)
    );
    let overhead = json!({"value":{"padding":""}}).to_string().len();
    let boundary_value = json!({"padding":"x".repeat(262_144 - overhead)});
    let boundary_body = json!({"value":boundary_value}).to_string();
    assert_eq!(boundary_body.len(), 262_144);
    assert_eq!(
        request_raw(&router, "PUT", path, boundary_body.clone()).await,
        (
            StatusCode::OK,
            json!({"algorithmId":"price_volume_spike","value":boundary_value})
        )
    );
    assert_eq!(
        request_raw(&router, "PUT", path, format!("{boundary_body} ")).await,
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            json!({"error":"body_too_large"})
        )
    );
    assert_eq!(
        request(&router, "GET", path, Value::Null).await,
        (
            StatusCode::OK,
            json!({"algorithmId":"price_volume_spike","value":boundary_value})
        )
    );
    // A PUT is a replacement, not a stale read/merge of a shared document.
    let replacement = json!({"algorithmId":"price_volume_spike","value":{}});
    assert_eq!(
        request(&router, "PUT", path, json!({"value":{}})).await,
        (StatusCode::OK, replacement.clone())
    );
    assert_eq!(
        request(&router, "GET", path, Value::Null).await,
        (StatusCode::OK, replacement)
    );
    assert_eq!(
        setups_db::settings_get(&database.pool, "optimization-draft:price_drop_volume_spike")
            .await
            .unwrap(),
        Some(json!({"sentinel":"other"}))
    );
    database.cleanup().await;
}
impl TestDb {
    async fn new() -> Self {
        let options = PgConnectOptions::from_str(
            &std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL required"),
        )
        .unwrap();
        assert!(options.get_database().unwrap().ends_with("_test"));
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options.clone())
            .await
            .unwrap();
        let name = format!(
            "optimization_test_{}_{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        );
        sqlx::query(&format!("create database {name}"))
            .execute(&admin)
            .await
            .unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(6)
            .connect_with(options.database(&name))
            .await
            .unwrap();
        let baseline = include_str!("../../db/migrations/0010_baseline.sql")
            .lines()
            .filter(|line| {
                !line.starts_with('\\')
                    && !line.starts_with("SET transaction_timeout")
                    && !line.contains("set_config('search_path'")
            })
            .collect::<Vec<_>>()
            .join("\n");
        sqlx::raw_sql(&baseline).execute(&pool).await.unwrap();
        sqlx::raw_sql("set search_path to public; create table kysely_migration (name varchar(255) primary key, timestamp varchar(255) not null); insert into kysely_migration values ('0009_legacy','legacy')").execute(&pool).await.unwrap();
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        Self { admin, pool, name }
    }
    async fn cleanup(self) {
        self.pool.close().await;
        sqlx::query(&format!("drop database {} with (force)", self.name))
            .execute(&self.admin)
            .await
            .unwrap();
        self.admin.close().await;
    }
}

async fn wait_for(
    pool: &PgPool,
    id: i64,
    predicate: impl Fn(&db::StudyRecord) -> bool,
) -> db::StudyRecord {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let row = db::get(pool, id).await.unwrap().unwrap();
            if predicate(&row) {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("study transition timeout")
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn frequency_gate_admission_persists_default_and_explicit_values() {
    let db = TestDb::new().await;
    // Exercise real admission without starting a worker that could claim the row.
    let mut owner = db.pool.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(db::RUNTIME_LOCK)
        .execute(&mut *owner)
        .await
        .unwrap();
    let router = app(db.pool.clone(), OptimizationConfig::default());
    for (value, expected) in [(None, 4.0), (Some(0.0), 0.0), (Some(0.6), 0.6)] {
        let mut body = spec();
        assert!(body.get("minSetupsPerDay").is_none());
        if let Some(value) = value {
            body["minSetupsPerDay"] = json!(value);
        }
        let (status, created) = request(&router, "POST", "/v1/optimization-studies", body).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{created}");
        assert_eq!(created["spec"]["minSetupsPerDay"].as_f64(), Some(expected));
        let id = created["id"].as_i64().unwrap();
        let persisted = db::get(&db.pool, id).await.unwrap().unwrap();
        assert_eq!(persisted.spec, created["spec"]);
        for path in [
            format!("/v1/optimization-studies/{id}"),
            "/v1/optimization-studies?algorithmId=price_volume_spike".into(),
        ] {
            let (status, response) = request(&router, "GET", &path, Value::Null).await;
            assert_eq!(status, StatusCode::OK);
            let record = if path.contains('?') {
                &response["studies"][0]
            } else {
                &response
            };
            assert_eq!(record["id"], id);
            assert_eq!(record["spec"], created["spec"]);
        }
        let (status, cancelled) = request(
            &router,
            "POST",
            &format!("/v1/optimization-studies/{id}/cancel"),
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(cancelled["status"], "cancelled");
    }
    let mut body = spec();
    body["minSetupsPerDay"] = json!(-1);
    assert_eq!(
        request(&router, "POST", "/v1/optimization-studies", body)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let count: i64 = sqlx::query_scalar("select count(*) from optimization_studies")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 3, "invalid frequency must not create a study");
    owner.rollback().await.unwrap();
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn frequency_gate_legacy_running_and_completed_records_remain_raw() {
    let db = TestDb::new().await;
    let router = app(db.pool.clone(), OptimizationConfig::default());
    let mut legacy_spec = spec();
    legacy_spec["toUnix"] = json!(172800 + 10 * 86400);
    assert!(legacy_spec.get("minSetupsPerDay").is_none());
    let progress = json!({"phase":"initial","evaluatedCandidates":1,"scorableCandidates":1,"maxTrials":1,"elapsedSeconds":1,"bestScore":1});
    let created = match db::create(&db.pool, "price_volume_spike", &legacy_spec, &progress)
        .await
        .unwrap()
    {
        Admission::Created(row) => row,
        _ => panic!("fresh legacy fixture must be admitted"),
    };
    let id = created.id;
    db::claim(&db.pool).await.unwrap().unwrap();
    // Six selected setups over ten days would fail the new default gate. A
    // historical score/result must nevertheless remain exactly as recorded.
    let support = json!({"score":1,"setupCount":6,"selectedSetupCount":6,"evaluatedMinutes":14400,"warmupMinutes":1440});
    let legacy_result = json!({
        "progress":progress,"reason":"trial_budget","invalidProposals":0,"detectorPasses":1,
        "baseline":support,
        "best":{
            "score":1,"partial":false,"params":legacy_spec["algorithmParams"],
            "analytics":{"clusterEnabled":false,"clusterGapMinutes":null,"timeShiftMinutes":0,"priceChangePct":null,"setupMaturity":null,"horizonMinutes":60},
            "matrix":[{"tpPct":4,"slPct":4,"riskExpectancy":1,"avgMovePct":4,"closedCount":6,"tpCount":6,"slCount":0,"unclosedCount":0,"noDataCount":0,"priceChangeFilteredCount":0}],
            "provenance":{"optimizerVersion":"legacy","seed":42,"snapshotHash":"legacy","capturedAt":"2026-11-11T00:00:00Z"},
            "conclusions":[],"support":support,"trialIndex":0
        }
    });
    for completed in [false, true] {
        if completed {
            db::finish(
                &db.pool,
                id,
                "completed",
                &progress,
                Some(&legacy_result),
                None,
                &json!([]),
            )
            .await
            .unwrap();
        }
        let before = db::get(&db.pool, id).await.unwrap().unwrap();
        for path in [
            format!("/v1/optimization-studies/{id}"),
            "/v1/optimization-studies?algorithmId=price_volume_spike".into(),
        ] {
            let (status, response) = request(&router, "GET", &path, Value::Null).await;
            assert_eq!(status, StatusCode::OK);
            let record = if path.contains('?') {
                &response["studies"][0]
            } else {
                &response
            };
            if path.contains('?') {
                assert_eq!(
                    record,
                    &json!({
                        "id":before.id,"status":before.status,"spec":before.spec,
                        "progress":before.progress,"error":before.error,
                        "createdAt":before.created_at,"updatedAt":before.updated_at,"bestScore":1.0,"forecastBest":null,
                        "origin":"manual","ownerId":"admin","continuousGenerationId":null,"continuousSlotId":null,
                        "manualControl":before.manual_control,"actual":record["actual"]
                    })
                );
            } else {
                let mut expected = json!(before);
                expected["forecastBest"] = Value::Null;
                assert_eq!(record, &expected);
            }
            assert_eq!(record["spec"], legacy_spec);
            assert!(record["spec"].get("minSetupsPerDay").is_none());
            if completed && !path.contains('?') {
                assert_eq!(record["result"], legacy_result);
                for support in [
                    &record["result"]["baseline"],
                    &record["result"]["best"]["support"],
                ] {
                    assert!(support.get("avgSetupsPerDay").is_none());
                    assert!(support.get("requiredSetupCount").is_none());
                }
            }
        }
        let after = db::get(&db.pool, id).await.unwrap().unwrap();
        assert_eq!(
            json!(after),
            json!(before),
            "GET must not rewrite a legacy row"
        );
    }
    db.cleanup().await;
}

async fn insert_history_study(
    pool: &PgPool,
    algorithm: &str,
    status: &str,
    score: Option<f64>,
    progress_score: Option<f64>,
) -> i64 {
    let mut body = spec();
    body["algorithmId"] = json!(algorithm);
    let progress = json!({"phase":"initial","evaluatedCandidates":1,"scorableCandidates":1,"maxTrials":1,"elapsedSeconds":1,"bestScore":progress_score});
    let result = matches!(status, "completed" | "cancelled").then(|| {
        json!({"best":score.map(|score|json!({"score":score,"matrix":[{"payload":"matrix-marker".repeat(5000)}]}))})
    });
    let error = (status == "failed").then(|| json!({"code":"fixture","message":"history error"}));
    sqlx::query_scalar("insert into optimization_studies (algorithm_id,status,spec,progress,result,error,events,manual_execution_reserved) values ($1,$2,$3,$4,$5,$6,$7,$2::text in ('running','pausing','cancel_requested')) returning id")
        .bind(algorithm).bind(status).bind(body).bind(progress).bind(result).bind(error)
        .bind(json!([{"at":"fixture","kind":"fixture","message":"event-marker".repeat(100)}]))
        .fetch_one(pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn history_list_is_paginated_filtered_ordered_and_compact() {
    let db = TestDb::new().await;
    let router = app(db.pool.clone(), OptimizationConfig::default());
    let (_, empty) = request(&router, "GET", "/v1/optimization-studies", Value::Null).await;
    assert_eq!(empty, json!({"studies":[],"total":0,"limit":20,"offset":0}));
    let spike = "price_volume_spike";
    let active = insert_history_study(&db.pool, spike, "queued", None, Some(0.75)).await;
    let completed = insert_history_study(&db.pool, spike, "completed", Some(5.0), Some(99.0)).await;
    let cancelled = insert_history_study(&db.pool, spike, "cancelled", Some(0.0), Some(99.0)).await;
    let failed = insert_history_study(&db.pool, spike, "failed", None, Some(99.0)).await;
    let drop = insert_history_study(
        &db.pool,
        "price_drop_volume_spike",
        "completed",
        Some(-1.0),
        None,
    )
    .await;
    let (status, page) = request(&router, "GET", "/v1/optimization-studies", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page.as_object().unwrap().len(), 4);
    assert_eq!(page["total"], 5);
    assert_eq!(page["limit"], 20);
    assert_eq!(page["offset"], 0);
    let summaries = page["studies"].as_array().unwrap();
    assert_eq!(
        summaries
            .iter()
            .map(|s| s["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [active, drop, failed, cancelled, completed]
    );
    for summary in summaries {
        assert_eq!(summary.as_object().unwrap().len(), 16);
        assert!(summary["actual"].is_object());assert!(summary["manualControl"].is_object());
        for field in [
            "id",
            "status",
            "spec",
            "progress",
            "error",
            "createdAt",
            "updatedAt",
            "bestScore",
            "forecastBest",
            "currentPresentation",
        ] {
            assert!(summary.get(field).is_some(), "{field}");
        }
        assert!(summary.get("result").is_none());
        assert!(summary.get("events").is_none());
    }
    assert_eq!(summaries[0]["bestScore"].as_f64(), Some(0.75));
    assert_eq!(summaries[1]["bestScore"].as_f64(), Some(-1.0));
    assert!(
        summaries[2]["bestScore"].is_null(),
        "a failed study must not expose a stale progress winner"
    );
    assert_eq!(summaries[3]["bestScore"].as_f64(), Some(0.0));
    assert_eq!(summaries[4]["bestScore"].as_f64(), Some(5.0));
    assert!(serde_json::to_vec(&page).unwrap().len() < 10_000);
    let (status, detail) = request(
        &router,
        "GET",
        &format!("/v1/optimization-studies/{completed}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(detail["result"]["best"]["matrix"].is_array());
    assert!(detail["events"].is_array());
    assert!(serde_json::to_vec(&detail).unwrap().len() > 50_000);
    for (query, total, offset, ids) in [
        ("limit=2&offset=1", 5, 1, vec![drop, failed]),
        (
            "algorithmId=price_volume_spike&limit=2",
            4,
            0,
            vec![active, failed],
        ),
        (
            "algorithmId=price_volume_spike&limit=2&offset=2",
            4,
            2,
            vec![cancelled, completed],
        ),
        (
            "algorithmId=price_drop_volume_spike&limit=2",
            1,
            0,
            vec![drop],
        ),
        (
            "algorithmId=price_volume_spike&limit=2&offset=99",
            4,
            99,
            vec![],
        ),
    ] {
        let (status, page) = request(
            &router,
            "GET",
            &format!("/v1/optimization-studies?{query}"),
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["total"], total);
        assert_eq!(page["offset"], offset);
        assert_eq!(page["limit"], 2);
        assert_eq!(
            page["studies"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s["id"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            ids
        );
    }
    for status in ["queued", "running", "cancel_requested"] {
        sqlx::query("update optimization_studies set status=$2,manual_execution_reserved=$2::text in ('running','pausing','cancel_requested') where id=$1")
            .bind(active)
            .bind(status)
            .execute(&db.pool)
            .await
            .unwrap();
        let page = db::list(&db.pool, Some(spike), 100, 0).await.unwrap();
        assert_eq!(page.studies[0].id, active);
        assert_eq!(page.studies[0].best_score, Some(0.75));
    }
    sqlx::query("update optimization_studies set progress=progress-'bestScore' where id=$1")
        .bind(active)
        .execute(&db.pool)
        .await
        .unwrap();
    let page = db::list(&db.pool, None, 100, 0).await.unwrap();
    assert!(page.studies[0].best_score.is_none());
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn forecast_best_summary_and_detail_project_the_same_frozen_pair_without_writes() {
    let database = TestDb::new().await;
    let router = app(database.pool.clone(), OptimizationConfig::default());
    let cell = |forecast, mean, tp| json!({"tpPct":tp,"slPct":4,"riskExpectancy":99,
        "meanRiskExpectancy":mean,"forecastRiskExpectancy":forecast});
    let cases = [
        (json!({"trendMode":"blend"}), json!({"trendMode":"blend","score":99,"matrix":[cell(0.3,9.0,4),cell(0.30001,-0.7,6)]}),
            json!({"forecastR":0.30001,"meanR":-0.7,"tpPct":6.0,"slPct":4.0})),
        (json!({}), json!({"score":1,"trendMode":"forecast","matrix":[{"tpPct":4,"slPct":6,"riskExpectancy":0.5,"meanRiskExpectancy":-0.3}]}),
            json!({"forecastR":0.5,"meanR":-0.3,"tpPct":4.0,"slPct":6.0})),
        (json!({"trendMode":"forecast"}), json!({"score":1,"matrix":[{"tpPct":4,"slPct":6,"riskExpectancy":0,"meanRiskExpectancy":-0.3}]}),
            json!({"forecastR":0.0,"meanR":-0.3,"tpPct":4.0,"slPct":6.0})),
        (json!({}), json!({"score":1,"matrix":[cell(-0.8,2.0,4),cell(-0.2,-3.0,6),cell(-0.2,7.0,8)]}),
            json!({"forecastR":-0.2,"meanR":-3.0,"tpPct":6.0,"slPct":4.0})),
        (json!({}), json!({"score":1,"matrix":[{"tpPct":4,"slPct":4,"riskExpectancy":1}]}), Value::Null),
        (json!({"trendMode":"forecast"}), json!({"score":1,"trendMode":"mean","matrix":[{"tpPct":4,"slPct":4,"riskExpectancy":1,"meanRiskExpectancy":1}]}), Value::Null),
        (json!({"trendMode":"blend"}), json!({"score":1,"matrix":[{"tpPct":4,"slPct":4,"riskExpectancy":1,"meanRiskExpectancy":1}]}), Value::Null),
        (json!({}), json!({"score":1,"trendMode":"forecast","matrix":[{"tpPct":4,"slPct":4,"riskExpectancy":1,"meanRiskExpectancy":1,"forecastRiskExpectancy":null}]}), Value::Null),
        (json!({}), json!({"score":1,"matrix":[{"tpPct":4,"slPct":4,"forecastRiskExpectancy":1}]}), Value::Null),
        (json!({}), json!({"score":1,"matrix":[]}), Value::Null),
        (json!({}), json!({"score":1,"matrix":null}), Value::Null),
        (json!({}), Value::Null, Value::Null),
    ];
    for (index, (settings, best, expected)) in cases.into_iter().enumerate() {
        let mut saved_spec = spec();
        saved_spec.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
        let saved_result = json!({"best":best});
        let id: i64 = sqlx::query_scalar("insert into optimization_studies (algorithm_id,status,spec,progress,result,origin) values ('price_volume_spike',$1,$2,$3,$4,$5) returning id")
            .bind(if index % 2 == 0 { "completed" } else { "cancelled" })
            .bind(&saved_spec).bind(json!({"bestScore":88})).bind(&saved_result)
            .bind(if index % 2 == 0 { "manual" } else { "continuous" })
            .fetch_one(&database.pool).await.unwrap();
        let before = db::get(&database.pool, id).await.unwrap().unwrap();
        let (status, detail) = request(&router,"GET",&format!("/v1/optimization-studies/{id}"),Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["forecastBest"], expected, "detail case {index}");
        assert_eq!(detail["result"], saved_result);
        let (status, page) = request(&router,"GET","/v1/optimization-studies?limit=1",Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["studies"][0]["id"], id);
        assert_eq!(page["studies"][0]["forecastBest"], expected, "summary case {index}");
        assert!(page["studies"][0].get("result").is_none());
        assert!(page["studies"][0].get("events").is_none());
        assert_eq!(json!(db::get(&database.pool,id).await.unwrap().unwrap()), json!(before));
    }
    database.cleanup().await;
}

async fn adjacent_history_snapshot(pool: &PgPool) -> Value {
    let mut snapshot = serde_json::Map::new();
    for table in [
        "settings",
        "replay_batches",
        "replay_runs",
        "replay_quality_intervals",
        "replay_cache",
        "analytics_selection_cache",
        "analytics_matrix_cache",
        "analytics_trades_cache",
        "live_setups",
        "instrument_lists",
    ] {
        let rows: Value=sqlx::query_scalar(&format!("select coalesce(jsonb_agg(to_jsonb(t) order by to_jsonb(t)::text),'[]'::jsonb) from {table} t")).fetch_one(pool).await.unwrap();
        assert!(
            !rows.as_array().unwrap().is_empty(),
            "{table} must contain preserved sentinel data"
        );
        snapshot.insert(table.into(), rows);
    }
    Value::Object(snapshot)
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn history_delete_rejects_active_removes_terminal_and_preserves_adjacent_data() {
    let db = TestDb::new().await;
    sqlx::raw_sql("insert into settings (key,value) values ('history-sentinel','{\"keep\":true}');
        insert into replay_batches (exchange_code,category,algorithm_id,algorithm_version,params,from_ts,to_ts,instrument_count) values ('bybit','linear','price_volume_spike','1.1.1','{}',to_timestamp(60),to_timestamp(120),1);
        insert into replay_runs (batch_id,exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status,setups) select id,'bybit','linear','BTCUSDT',to_timestamp(60),to_timestamp(120),'price_volume_spike','1.1.1','{}','done','[]' from replay_batches;
        insert into replay_quality_intervals (run_id,from_unix,to_unix,reason) select id,60,120,'missing' from replay_runs;
        insert into replay_cache (cache_key,exchange_code,category,symbol,algorithm_id,algorithm_version,params,from_ts,to_ts,setups,warmup_minutes,processed_minutes) values ('sentinel','bybit','linear','BTCUSDT','price_volume_spike','1.1.1','{}',to_timestamp(60),to_timestamp(120),'[]',1,1);
        insert into analytics_selection_cache (scope_key,maturity_tenths,month_key,algorithm_version,result_json) values ('sentinel',0,'all',1,'{}');
        insert into analytics_matrix_cache (scope_key,direction,maturity_tenths,month_key,tp_pct,sl_pct,horizon_minutes,time_shift_minutes,price_change_ppm,algorithm_version,result_json) values ('sentinel','long',0,'all',4,4,60,0,0,1,'{}');
        insert into analytics_trades_cache (scope_key,direction,maturity_tenths,exchange_code,category,symbol,close_time_unix,tp_pct,sl_pct,horizon_minutes,time_shift_minutes,price_change_ppm,algorithm_version,result_json) values ('sentinel','long',0,'bybit','linear','BTCUSDT',120,4,4,60,0,0,1,'{}');
        insert into live_setups (exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price) values ('bybit','linear','BTCUSDT','price_volume_spike','1.1.1','{}',to_timestamp(60),to_timestamp(120),'100');
        insert into instrument_lists (list_type,exchange_code,category,symbol) values ('live','bybit','linear','BTCUSDT');")
        .execute(&db.pool).await.unwrap();
    let before = adjacent_history_snapshot(&db.pool).await;
    let auth = Arc::new(SessionAuth::new(&["test-key".into()]));
    let token = match auth.post_session(Some("test-key"), setups_api::now_ms()) {
        setups_api::auth::PostSessionResult::Issued { token, .. } => token,
        _ => panic!("session"),
    };
    let router = optimization_router(Arc::new(OptimizationState {
        pool: db.pool.clone(),
        auth,
        config: OptimizationConfig::default(),
        notify: Arc::new(tokio::sync::Notify::new()),
        available: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    }));
    let survivor =
        insert_history_study(&db.pool, "price_volume_spike", "completed", Some(7.0), None).await;
    let survivor_before = db::get(&db.pool, survivor).await.unwrap().unwrap();
    for status in ["completed", "cancelled", "failed"] {
        let id =
            insert_history_study(&db.pool, "price_volume_spike", status, Some(1.0), None).await;
        let path = format!("/v1/optimization-studies/{id}");
        let (status, body) = request(&router, "DELETE", &path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"deleted":true,"id":id}));
        assert!(db::get(&db.pool, id).await.unwrap().is_none());
        assert_eq!(
            request(&router, "DELETE", &path, Value::Null).await,
            (StatusCode::NOT_FOUND, json!({"error":"not_found"}))
        );
        assert_eq!(
            request(&router, "GET", &path, Value::Null).await.0,
            StatusCode::NOT_FOUND
        );
    }
    let queued=insert_history_study(&db.pool,"price_volume_spike","queued",None,Some(1.0)).await;
    assert_eq!(request(&router,"DELETE",&format!("/v1/optimization-studies/{queued}"),Value::Null).await.0,StatusCode::OK);
    let active =
        insert_history_study(&db.pool, "price_volume_spike", "running", None, Some(1.0)).await;
    for status in ["running", "pausing", "paused", "cancel_requested"] {
        sqlx::query("update optimization_studies set status=$2,manual_execution_reserved=$2::text in ('running','pausing','cancel_requested') where id=$1")
            .bind(active)
            .bind(status)
            .execute(&db.pool)
            .await
            .unwrap();
        let before = db::get(&db.pool, active).await.unwrap().unwrap();
        assert_eq!(
            request(
                &router,
                "DELETE",
                &format!("/v1/optimization-studies/{active}"),
                Value::Null
            )
            .await,
            (StatusCode::CONFLICT, json!({"error":"study_active"}))
        );
        assert_eq!(
            json!(db::get(&db.pool, active).await.unwrap().unwrap()),
            json!(before)
        );
    }
    assert_eq!(
        request(
            &router,
            "DELETE",
            "/v1/optimization-studies/9223372036854775807",
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        json!(db::get(&db.pool, survivor).await.unwrap().unwrap()),
        json!(survivor_before)
    );
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/v1/optimization-studies/{survivor}"))
                .header("cookie", format!("platform_session={token}"))
                .header("x-platform-request", "1")
                .header("origin", "http://localhost")
                .header("host", "localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let (_, page) = request(&router, "GET", "/v1/optimization-studies", Value::Null).await;
    assert_eq!(page["total"], 1);
    assert_eq!(page["studies"][0]["id"], active);
    assert_eq!(adjacent_history_snapshot(&db.pool).await, before);
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn history_delete_checks_status_under_the_row_lock() {
    let db = TestDb::new().await;
    let id =
        insert_history_study(&db.pool, "price_volume_spike", "completed", Some(1.0), None).await;
    // Hold a concurrent status transition. DELETE must wait and inspect the
    // committed status under its own lock, not act on a stale terminal read.
    let mut transition = db.pool.begin().await.unwrap();
    sqlx::query("update optimization_studies set status='running',manual_execution_reserved=true,result=null where id=$1")
        .bind(id)
        .execute(&mut *transition)
        .await
        .unwrap();
    let pool = db.pool.clone();
    let deletion = tokio::spawn(async move { db::delete(&pool, id).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!deletion.is_finished());
    transition.commit().await.unwrap();
    assert_eq!(
        deletion.await.unwrap(),
        Some(db::DeleteStudyOutcome::Active)
    );
    assert_eq!(
        db::get(&db.pool, id).await.unwrap().unwrap().status,
        "running"
    );
    let mut transition = db.pool.begin().await.unwrap();
    sqlx::query("update optimization_studies set status='completed',manual_execution_reserved=false where id=$1")
        .bind(id)
        .execute(&mut *transition)
        .await
        .unwrap();
    let pool = db.pool.clone();
    let deletion = tokio::spawn(async move { db::delete(&pool, id).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!deletion.is_finished());
    transition.commit().await.unwrap();
    assert_eq!(
        deletion.await.unwrap(),
        Some(db::DeleteStudyOutcome::Deleted)
    );
    assert_eq!(db::delete(&db.pool, id).await.unwrap(), None);
    db.cleanup().await;
}

#[derive(Clone)]
struct Market {
    delay: Duration,
    requests: Arc<AtomicUsize>,
    mode: u8,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CandleQuery {
    from_unix: i64,
    to_unix: i64,
    after_unix: Option<i64>,
    limit: usize,
}
async fn candles(
    State(market): State<Market>,
    Query(query): Query<CandleQuery>,
) -> (StatusCode, Json<Value>) {
    market.requests.fetch_add(1, Ordering::SeqCst);
    tokio::time::sleep(market.delay).await;
    if market.mode == 1 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"unavailable"})),
        );
    }
    let start = query.after_unix.map_or(query.from_unix, |after| after + 60);
    let mut candles = Vec::new();
    for time in (start..query.to_unix).step_by(60).take(query.limit) {
        let close = if time < 172800 {
            100
        } else if market.mode == 6 && time >= 173100 {
            90 // Reverse the initial spike halfway through the signal window.
        } else {
            110
        };
        candles.push(json!({"instrumentId":if market.mode==3 {43}else{42},"openTimeUnix":time,"open":close.to_string(),"high":(close+5).to_string(),"low":(close-5).to_string(),"close":close.to_string(),"volume":"100","quoteTurnover":"1000"}));
    }
    let last = candles.last().and_then(|c| c["openTimeUnix"].as_i64());
    let next = if last.is_some_and(|last| last + 60 < query.to_unix) {
        last
    } else {
        None
    };
    if market.mode == 2 {
        return (StatusCode::OK, Json(json!({"candles":candles})));
    }
    if market.mode == 4 {
        return (
            StatusCode::OK,
            Json(
                json!({"candles":candles,"nextCursorUnix":query.after_unix.or(Some(query.from_unix))}),
            ),
        );
    }
    if market.mode == 5 && query.after_unix.is_some() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"mid_page_failure"})),
        );
    }
    (
        StatusCode::OK,
        Json(json!({"candles":candles,"nextCursorUnix":next})),
    )
}
async fn market(
    delay: Duration,
    mode: u8,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let requests = Arc::new(AtomicUsize::new(0));
    let state = Market {
        delay,
        requests: requests.clone(),
        mode,
    };
    let app=Router::new().route("/v1/instruments",get(||async {Json(json!({"instruments":[{"id":42,"exchange":"bybit","category":"linear","symbol":"BTCUSDT","status":"delisted"}]}))})).route("/v1/candles",get(candles)).with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (url, requests, task)
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn manual_spikes_preserve_winners_and_separate_history_after_execution() {
    let db = TestDb::new().await;
    let (url, requests, server) = market(Duration::ZERO, 6).await;
    let runtime = start_optimization_runtime(db.pool.clone(), url, "key".into(), Default::default())
        .await.unwrap();
    let router = app(db.pool.clone(), Default::default());
    let mut studies = Vec::new();
    for (algorithm, threshold, direction, tp) in [
        ("price_volume_spike", "priceGrowthPct", "long", 2),
        ("price_drop_volume_spike", "priceDropPct", "short", 3),
    ] {
        let mut body = spec();
        body["algorithmId"] = json!(algorithm);
        body["direction"] = json!(direction);
        body["tpLevels"] = json!([tp]);
        body["slLevels"] = json!([8]);
        // The baseline cannot fire. The winning parameters must come from the search.
        body["algorithmParams"].as_object_mut().unwrap().remove("priceGrowthPct");
        body["algorithmParams"][threshold] = json!("40");
        body["algorithmSearch"][threshold] = json!(["40", "6"]);
        body["maxTrials"] = json!(2);
        let (status, created) = request(&router, "POST", "/v1/optimization-studies", body.clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{created}");
        let id = created["id"].as_i64().unwrap();
        let row = wait_for(&db.pool, id, |s| !s.active()).await;
        assert_eq!(row.status, "completed", "{algorithm}: {:?}", row.error);
        studies.push((id, body, threshold, tp, row.result.unwrap()));
    }
    runtime.stop().await;
    server.abort();
    assert!(requests.load(Ordering::SeqCst) >= 2);
    assert_ne!(studies[0].0, studies[1].0);
    let reloaded = app(db.pool.clone(), Default::default());
    for (id, body, threshold, tp, saved) in studies {
        let algorithm = body["algorithmId"].as_str().unwrap();
        let path = format!("/v1/optimization-studies?algorithmId={algorithm}");
        let (status, page) = request(&reloaded, "GET", &path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["total"], 1);
        let summary = &page["studies"][0];
        let (status, detail) = request(&reloaded, "GET", &format!("/v1/optimization-studies/{id}"), Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        for record in [summary, &detail] {
            assert_eq!(record["id"], id);
            assert_eq!(record["status"], "completed");
            assert_eq!(record["origin"], "manual");
            for key in ["algorithmId", "algorithmVersion", "direction", "algorithmParams", "algorithmSearch"] {
                assert_eq!(record["spec"][key], body[key], "{algorithm}: {key}");
            }
        }
        assert_eq!(detail["result"], saved);
        assert_eq!(saved["progress"]["evaluatedCandidates"], 2);
        assert_eq!(saved["baseline"]["setupCount"], 0);
        let best = &saved["best"];
        let mut expected = body["algorithmParams"].clone();
        expected[threshold] = json!("6");
        assert_eq!(best["params"], expected, "{algorithm}: {saved}");
        assert_eq!(best["partial"], false);
        let cell = &best["matrix"][0];
        assert_eq!(cell["tpPct"], tp as f64);
        assert_eq!(cell["slPct"], 8.0);
        assert_eq!(cell["tpCount"], 1);
        assert_eq!(cell["slCount"], 0);
        assert_eq!(cell["riskExpectancy"], tp as f64 / 8.0);
        assert_eq!(best["score"], cell["riskExpectancy"]);
        assert_eq!(summary["bestScore"], best["score"]);
        assert_eq!(summary["currentPresentation"], detail["currentPresentation"]);
        assert_eq!(detail["currentPresentation"]["status"], "available");
        let snapshot = &detail["currentPresentation"]["snapshot"];
        assert_eq!(snapshot["studyId"], id);
        assert_eq!(snapshot["observationCutoff"], 173400 + 59 * 60);
        for key in ["tpPct", "slPct", "tpCount", "slCount"] {
            assert_eq!(snapshot[key], cell[key], "{algorithm}: {key}");
        }
        assert_eq!(snapshot["meanR"], best["score"]);
    }
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn detached_execution_reload_discovery_and_cache_isolation() {
    let db = TestDb::new().await;
    let settings_before:Value=sqlx::query_scalar("select coalesce(jsonb_object_agg(key,value),'{}') from settings").fetch_one(&db.pool).await.unwrap();
    let (url, _, server) = market(Duration::from_millis(20), 0).await;
    let runtime = start_optimization_runtime(
        db.pool.clone(),
        url,
        "test-market-key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let originating_router = app(db.pool.clone(), OptimizationConfig::default());
    let (status, created) = request(
        &originating_router,
        "POST",
        "/v1/optimization-studies",
        spec(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(created["result"].is_null());
    assert!(created["progress"].get("bestScore").is_some());
    let id = created["id"].as_i64().unwrap();
    drop(originating_router); // The originating request and router are gone; the server owns work.
    let final_row = wait_for(&db.pool, id, |r| !r.active()).await;
    assert_eq!(final_row.status, "completed", "{:?}", final_row.error);
    assert!(final_row.result.as_ref().unwrap()["best"].is_object());
    let reloaded = app(db.pool.clone(), OptimizationConfig::default());
    let (_, list) = request(
        &reloaded,
        "GET",
        "/v1/optimization-studies?algorithmId=price_volume_spike",
        Value::Null,
    )
    .await;
    assert_eq!(list["studies"][0]["id"], id);
    let (_, detail) = request(
        &reloaded,
        "GET",
        &format!("/v1/optimization-studies/{id}"),
        Value::Null,
    )
    .await;
    assert_eq!(detail["result"], final_row.result.unwrap());
    let tables = [
        "replay_runs",
        "replay_batches",
        "replay_cache",
        "analytics_selection_cache",
        "analytics_matrix_cache",
        "analytics_trades_cache",
        "settings",
    ];
    for table in tables {
        let exists: bool = sqlx::query_scalar("select to_regclass($1) is not null")
            .bind(table)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        if exists {
            let count: i64 = sqlx::query_scalar(&format!("select count(*) from {table}"))
                .fetch_one(&db.pool)
                .await
                .unwrap();
            if table=="settings" {
                let after:Value=sqlx::query_scalar("select coalesce(jsonb_object_agg(key,value),'{}') from settings").fetch_one(&db.pool).await.unwrap();assert_eq!(after,settings_before);
            }else{assert_eq!(count, 0, "{table}");}
        }
    }
    runtime.stop().await;
    server.abort();
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn acquisition_cancel_keeps_active_slot_and_is_idempotent() {
    let db = TestDb::new().await;
    let (url, requests, server) = market(Duration::from_secs(10), 0).await;
    let runtime = start_optimization_runtime(
        db.pool.clone(),
        url,
        "key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let router = app(db.pool.clone(), OptimizationConfig::default());
    let (_, created) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
    let id = created["id"].as_i64().unwrap();
    wait_for(&db.pool, id, |r| r.status == "running").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while requests.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    for _ in 0..3 {
        let (status, queued) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(queued["status"],"queued");assert_ne!(queued["id"],id);
        assert_eq!(request(&router,"DELETE",&format!("/v1/optimization-studies/{}",queued["id"]),Value::Null).await.0,StatusCode::OK);
    }
    assert_eq!(
        request(
            &router,
            "POST",
            &format!("/v1/optimization-studies/{id}/cancel"),
            Value::Null
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    let final_row = wait_for(&db.pool, id, |r| !r.active()).await;
    assert_eq!(final_row.status, "cancelled");
    assert_eq!(final_row.result.unwrap()["reason"], "cancelled");
    assert_eq!(
        request(
            &router,
            "POST",
            &format!("/v1/optimization-studies/{id}/cancel"),
            Value::Null
        )
        .await
        .0,
        StatusCode::OK
    );
    let count: i64 = sqlx::query_scalar("select count(*) from optimization_studies")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    runtime.stop().await;
    server.abort();
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn acquisition_timeout_and_network_failure_are_distinct() {
    let db = TestDb::new().await;
    let (url, _, server) = market(Duration::from_secs(5), 0).await;
    let runtime = start_optimization_runtime(
        db.pool.clone(),
        url,
        "key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let router = app(db.pool.clone(), OptimizationConfig::default());
    let mut body = spec();
    body["maxSeconds"] = json!(1);
    let (_, created) = request(&router, "POST", "/v1/optimization-studies", body).await;
    let row = wait_for(&db.pool, created["id"].as_i64().unwrap(), |r| !r.active()).await;
    assert_eq!(row.status, "completed");
    assert_eq!(row.result.unwrap()["reason"], "time_budget");
    assert!(row.error.is_none());
    runtime.stop().await;
    server.abort();
    let (url, _, server) = market(Duration::ZERO, 1).await;
    let runtime = start_optimization_runtime(
        db.pool.clone(),
        url,
        "key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let (_, created) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
    let row = wait_for(&db.pool, created["id"].as_i64().unwrap(), |r| !r.active()).await;
    assert_eq!(row.status, "failed");
    assert_eq!(row.error.unwrap()["code"], "market_data_unavailable");
    assert!(row.result.is_none());
    runtime.stop().await;
    server.abort();
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn admission_race_restart_recovery_and_late_cancel_finalize() {
    let db = TestDb::new().await;
    let progress = json!({"phase":"acquiring","evaluatedCandidates":0,"scorableCandidates":0,"maxTrials":1,"elapsedSeconds":0,"bestScore":null});
    let body = spec();
    let (a, b) = tokio::join!(
        db::create(&db.pool, "price_volume_spike", &body, &progress),
        db::create(&db.pool, "price_volume_spike", &body, &progress)
    );
    let (id, waiting) = match (a.unwrap(), b.unwrap()) {
        (Admission::Created(a), Admission::Created(b)) => (a.id.min(b.id),a.id.max(b.id)),
        _ => panic!("both intentional submissions must be admitted"),
    };
    assert_ne!(id, waiting);
    db::claim(&db.pool).await.unwrap().unwrap();
    // Only a genuinely legacy, RAM-only interrupted head fails on restart.
    sqlx::query("update optimization_studies set manual_format_version=null where id=$1").bind(id).execute(&db.pool).await.unwrap();
    db::cancel(&db.pool,waiting).await.unwrap();
    let runtime = start_optimization_runtime(
        db.pool.clone(),
        "http://127.0.0.1:1".into(),
        "key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let row = db::get(&db.pool, id).await.unwrap().unwrap();
    assert_eq!(row.status, "failed");
    assert_eq!(row.error.unwrap()["code"], "interrupted_by_restart");
    assert!(
        start_optimization_runtime(
            db.pool.clone(),
            "http://127.0.0.1:1".into(),
            "key".into(),
            OptimizationConfig::default()
        )
        .await
        .is_err()
    );
    runtime.stop().await;
    let row = match db::create(&db.pool, "price_volume_spike", &body, &progress)
        .await
        .unwrap()
    {
        Admission::Created(row) => row,
        _ => panic!("slot released"),
    };
    db::claim(&db.pool).await.unwrap();
    let id = row.id;
    // CPU has already completed successfully. Hold the row so cancel and finish
    // queue concurrently; PostgreSQL grants the earlier cancellation lock first.
    let mut barrier = db.pool.begin().await.unwrap();
    sqlx::query("select id from optimization_studies where id=$1 for update")
        .bind(id)
        .fetch_one(&mut *barrier)
        .await
        .unwrap();
    let cancel_pool = db.pool.clone();
    let cancel = tokio::spawn(async move { db::cancel(&cancel_pool, id).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let finish_pool = db.pool.clone();
    let finish_progress = progress.clone();
    let finish = tokio::spawn(async move {
        db::finish(
            &finish_pool,
            id,
            "completed",
            &finish_progress,
            Some(&json!({"reason":"trial_budget","best":{"partial":false,"score":1}})),
            None,
            &json!([{ "at":"fixture", "kind":"completed", "message":"Исследование завершено" }]),
        )
        .await
        .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    barrier.commit().await.unwrap();
    cancel.await.unwrap();
    finish.await.unwrap();
    let row = db::get(&db.pool, id).await.unwrap().unwrap();
    assert_eq!(row.status, "cancelled");
    assert_eq!(row.result.as_ref().unwrap()["reason"], "cancelled");
    assert_eq!(row.result.unwrap()["best"]["partial"], true);
    assert_eq!(row.events[0]["kind"], "cancelled");
    assert!(
        row.events
            .as_array()
            .unwrap()
            .iter()
            .all(|event| event["kind"] != "completed")
    );
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn cpu_cancel_drains_owned_evaluation_before_releasing_slot() {
    let db = TestDb::new().await;
    let (url, _, server) = market(Duration::ZERO, 0).await;
    let config = OptimizationConfig {
        cpu_threads: 1,
        batch_size: 1,
        ..OptimizationConfig::default()
    };
    let runtime = start_optimization_runtime(db.pool.clone(), url, "key".into(), config.clone())
        .await
        .unwrap();
    let router = app(db.pool.clone(), config);
    let mut body = spec();
    body["toUnix"] = json!(172800 + 7 * 86400);
    body["maxTrials"] = json!(4096);
    body["algorithmSearch"] = json!({"priceGrowthPct":(1..=128).map(|n|n.to_string()).collect::<Vec<_>>(),"windowMinutes":(1..=16).collect::<Vec<_>>()});
    let (_, created) = request(&router, "POST", "/v1/optimization-studies", body).await;
    let id = created["id"].as_i64().expect("created study");
    let running = wait_for(&db.pool, id, |row| {
        row.status == "running" && row.progress["phase"] != "acquiring"
    })
    .await;
    assert!(
        running.result.is_none(),
        "full winners must stay RAM-only while running"
    );
    assert_eq!(
        request(
            &router,
            "POST",
            &format!("/v1/optimization-studies/{id}/cancel"),
            Value::Null
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    let terminal = wait_for(&db.pool, id, |row| !row.active()).await;
    assert_eq!(terminal.status, "cancelled");
    let outcome = terminal.result.unwrap();
    assert_eq!(outcome["reason"], "cancelled");
    if !outcome["best"].is_null() {
        assert_eq!(outcome["best"]["partial"], true);
    }
    let (_, next) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
    let next_id = next["id"].as_i64().expect("slot released after drain");
    assert_ne!(next_id, id);
    wait_for(&db.pool, next_id, |row| !row.active()).await;
    runtime.stop().await;
    server.abort();
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn snapshot_byte_cap_is_explicit_and_failure_releases_owned_input() {
    let db = TestDb::new().await;
    let (url, _, server) = market(Duration::ZERO, 0).await;
    let config = OptimizationConfig {
        max_snapshot_bytes: 32 * 1024,
        ..OptimizationConfig::default()
    };
    let runtime = start_optimization_runtime(db.pool.clone(), url, "key".into(), config.clone())
        .await
        .unwrap();
    let router = app(db.pool.clone(), config);
    for _ in 0..2 {
        let (status, created) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let row = wait_for(&db.pool, created["id"].as_i64().unwrap(), |row| {
            !row.active()
        })
        .await;
        assert_eq!(row.status, "failed");
        assert!(row.result.is_none());
        let error = row.error.unwrap();
        assert_eq!(error["code"], "resource_limit");
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .contains("OPTIMIZATION_MAX_SNAPSHOT_BYTES")
        );
    }
    runtime.stop().await;
    server.abort();
    db.cleanup().await;
}

fn compute_spec() -> Value {
    let mut body = spec();
    // These lifecycle fixtures need a winner despite their deliberately rare setups.
    body["minSetupsPerDay"] = json!(0);
    body["toUnix"] = json!(172800 + 7 * 86400);
    body["maxTrials"] = json!(4096);
    body["algorithmSearch"] = json!({"priceGrowthPct":(1..=128).map(|n|n.to_string()).collect::<Vec<_>>(),"windowMinutes":(1..=16).collect::<Vec<_>>()});
    body
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn strict_snapshot_rejects_missing_cursor_identity_and_incomplete_pagination() {
    let db = TestDb::new().await;
    for mode in [2, 3, 4, 5] {
        let (url, requests, server) = market(Duration::ZERO, mode).await;
        let runtime = start_optimization_runtime(
            db.pool.clone(),
            url,
            "key".into(),
            OptimizationConfig::default(),
        )
        .await
        .unwrap();
        let router = app_with_health(
            db.pool.clone(),
            OptimizationConfig::default(),
            runtime.available.clone(),
        );
        let mut body = spec();
        if mode == 5 {
            body["toUnix"] = json!(172800 + 4 * 86400);
        }
        let (status, created) = request(&router, "POST", "/v1/optimization-studies", body).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let row = wait_for(&db.pool, created["id"].as_i64().unwrap(), |r| !r.active()).await;
        assert_eq!(row.status, "failed", "mode={mode}");
        assert!(row.result.is_none());
        assert_eq!(
            row.error.unwrap()["code"],
            if mode == 5 {
                "market_data_unavailable"
            } else {
                "invalid_market_data"
            }
        );
        if mode == 5 {
            assert!(requests.load(Ordering::SeqCst) >= 2);
        }
        runtime.stop().await;
        server.abort();
    }
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn compute_deadline_is_normal_completion_and_does_not_mark_winner_partial() {
    let db = TestDb::new().await;
    let (url, _, server) = market(Duration::ZERO, 0).await;
    let config = OptimizationConfig {
        cpu_threads: 1,
        batch_size: 1,
        ..OptimizationConfig::default()
    };
    let runtime = start_optimization_runtime(db.pool.clone(), url, "key".into(), config.clone())
        .await
        .unwrap();
    let router = app_with_health(db.pool.clone(), config, runtime.available.clone());
    let mut body = compute_spec();
    // Frozen input is now durably encoded before search. Keep enough budget
    // for a baseline on a loaded debug host while the large domain still
    // guarantees termination by time rather than trial exhaustion.
    body["maxSeconds"] = json!(8);
    let (_, created) = request(&router, "POST", "/v1/optimization-studies", body).await;
    let row = wait_for(&db.pool, created["id"].as_i64().unwrap(), |r| !r.active()).await;
    assert_eq!(row.status, "completed", "{:?}", row.error);
    assert!(row.error.is_none());
    let result = row.result.unwrap();
    assert_eq!(result["reason"], "time_budget");
    assert!(
        result["best"].is_object(),
        "fixture baseline completes before deadline"
    );
    assert_eq!(result["best"]["partial"], false);
    runtime.stop().await;
    server.abort();
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn graceful_shutdown_preserves_resumable_acquisition_and_cpu_work_without_user_cancel() {
    let db = TestDb::new().await;
    for computing in [false, true] {
        let (url, requests, server) = market(
            if computing {
                Duration::ZERO
            } else {
                Duration::from_secs(10)
            },
            0,
        )
        .await;
        let config = OptimizationConfig {
            cpu_threads: 1,
            batch_size: 1,
            ..OptimizationConfig::default()
        };
        let runtime =
            start_optimization_runtime(db.pool.clone(), url, "key".into(), config.clone())
                .await
                .unwrap();
        let router = app_with_health(db.pool.clone(), config, runtime.available.clone());
        let (_, created) = request(
            &router,
            "POST",
            "/v1/optimization-studies",
            if computing { compute_spec() } else { spec() },
        )
        .await;
        let id = created["id"].as_i64().unwrap();
        wait_for(&db.pool, id, |r| {
            r.status == "running" && (!computing || r.progress["phase"] != "acquiring")
        })
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while requests.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), runtime.stop())
            .await
            .expect("shutdown drains cooperative work");
        let row = db::get(&db.pool, id).await.unwrap().unwrap();
        assert_eq!(row.status, "queued");
        assert!(row.result.is_none());
        assert!(row.error.is_none());
        assert!(
            row.events
                .as_array()
                .unwrap()
                .iter()
                .all(|event| event["kind"] != "cancelled")
        );
        assert_eq!(
            request(&router, "POST", "/v1/optimization-studies", spec())
                .await
                .0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(db::delete(&db.pool,id).await.unwrap(),Some(db::DeleteStudyOutcome::Deleted));
        server.abort();
    }
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn transient_terminal_failure_retries_compact_payload_and_dead_owner_rejects_creates() {
    let db = TestDb::new().await;
    let (url, _, server) = market(Duration::ZERO, 0).await;
    let runtime = start_optimization_runtime(
        db.pool.clone(),
        url,
        "key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let router = app_with_health(
        db.pool.clone(),
        OptimizationConfig::default(),
        runtime.available.clone(),
    );
    sqlx::raw_sql("create table optimizer_finish_gate (blocked boolean not null); insert into optimizer_finish_gate values(true); create function optimizer_fail_finish() returns trigger language plpgsql as $$ begin if NEW.status='completed' and (select blocked from optimizer_finish_gate) then raise exception 'injected transient terminal failure'; end if; return NEW; end $$; create trigger optimizer_finish_fault before update on optimization_studies for each row execute function optimizer_fail_finish();").execute(&db.pool).await.unwrap();
    let (_, created) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
    let id = created["id"].as_i64().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.available.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let pending = db::get(&db.pool, id).await.unwrap().unwrap();
    assert!(pending.active());
    assert!(pending.result.is_none());
    assert_eq!(
        request(&router, "POST", "/v1/optimization-studies", spec())
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    sqlx::query("update optimizer_finish_gate set blocked=false")
        .execute(&db.pool)
        .await
        .unwrap();
    let row = wait_for(&db.pool, id, |r| !r.active()).await;
    assert_eq!(row.status, "completed");
    assert!(row.result.unwrap()["best"].is_object());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !runtime.available.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let pid:i32=sqlx::query_scalar("select pid from pg_locks where locktype='advisory' and database=(select oid from pg_database where datname=current_database()) and objid=$1::bigint::oid and granted").bind(db::RUNTIME_LOCK).fetch_one(&db.pool).await.unwrap();
    sqlx::query("select pg_terminate_backend($1)")
        .bind(pid)
        .execute(&db.pool)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.available.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let (status, error) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["error"], "optimization_runtime_unavailable");
    let count: i64 = sqlx::query_scalar("select count(*) from optimization_studies")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    runtime.stop().await;
    server.abort();
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn lease_loss_drains_work_but_preserves_logical_manual_reservation_until_fenced_takeover() {
    let db = TestDb::new().await;
    for computing in [false, true] {
        let (url, _, server) = market(
            if computing {
                Duration::ZERO
            } else {
                Duration::from_secs(10)
            },
            0,
        )
        .await;
        let config = OptimizationConfig {
            cpu_threads: 1,
            batch_size: 1,
            ..OptimizationConfig::default()
        };
        let runtime =
            start_optimization_runtime(db.pool.clone(), url, "key".into(), config.clone())
                .await
                .unwrap();
        let router = app_with_health(db.pool.clone(), config, runtime.available.clone());
        let (_, created) = request(
            &router,
            "POST",
            "/v1/optimization-studies",
            if computing { compute_spec() } else { spec() },
        )
        .await;
        let id = created["id"].as_i64().unwrap();
        wait_for(&db.pool, id, |r| {
            r.status == "running" && (!computing || r.progress["phase"] != "acquiring")
        })
        .await;
        let pid:i32=sqlx::query_scalar("select pid from pg_locks where locktype='advisory' and database=(select oid from pg_database where datname=current_database()) and objid=$1::bigint::oid and granted").bind(db::RUNTIME_LOCK).fetch_one(&db.pool).await.unwrap();
        sqlx::query("select pg_terminate_backend($1)")
            .bind(pid)
            .execute(&db.pool)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5),async {while runtime.available.load(Ordering::SeqCst){tokio::time::sleep(Duration::from_millis(20)).await;}}).await.unwrap();
        let row=db::get(&db.pool,id).await.unwrap().unwrap();
        assert!(row.active());
        assert!(row.result.is_none());
        assert!(row.error.is_none());
        assert!(sqlx::query_scalar::<_,bool>("select manual_execution_reserved from optimization_studies where id=$1").bind(id).fetch_one(&db.pool).await.unwrap());
        assert!(!runtime.available.load(Ordering::SeqCst));
        assert_eq!(
            request(&router, "POST", "/v1/optimization-studies", spec())
                .await
                .0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        tokio::time::timeout(Duration::from_secs(5), runtime.stop())
            .await
            .unwrap();
        let mut takeover=db.pool.begin().await.unwrap();sqlx::query("select pg_advisory_xact_lock($1)").bind(db::RUNTIME_LOCK).execute(&mut *takeover).await.unwrap();
        db::interrupt(&db.pool).await.unwrap();assert_eq!(db::get(&db.pool,id).await.unwrap().unwrap().status,"queued");
        assert!(db::cancellation_requested(&db.pool,id).await.is_err(),"old execution cannot continue after takeover");
        takeover.rollback().await.unwrap();db::delete(&db.pool,id).await.unwrap();
        server.abort();
    }
    db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn shutdown_with_unavailable_terminal_storage_is_bounded_and_next_start_recovers() {
    let db = TestDb::new().await;
    let (url, _, server) = market(Duration::ZERO, 0).await;
    let runtime = start_optimization_runtime(
        db.pool.clone(),
        url.clone(),
        "key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let router = app_with_health(
        db.pool.clone(),
        OptimizationConfig::default(),
        runtime.available.clone(),
    );
    sqlx::raw_sql("create table optimizer_finish_gate (blocked boolean not null); insert into optimizer_finish_gate values(true); create function optimizer_fail_finish() returns trigger language plpgsql as $$ begin if NEW.status in ('completed','failed','cancelled') and (select blocked from optimizer_finish_gate) then raise exception 'injected unavailable terminal storage'; end if; return NEW; end $$; create trigger optimizer_finish_fault before update on optimization_studies for each row execute function optimizer_fail_finish();").execute(&db.pool).await.unwrap();
    let (_, created) = request(&router, "POST", "/v1/optimization-studies", spec()).await;
    let id = created["id"].as_i64().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.available.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), runtime.stop())
        .await
        .expect("shutdown metadata flush must be bounded");
    let abandoned = db::get(&db.pool, id).await.unwrap().unwrap();
    assert!(abandoned.active());
    assert!(abandoned.result.is_none());
    assert_eq!(
        request(&router, "POST", "/v1/optimization-studies", spec())
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    sqlx::query("update optimizer_finish_gate set blocked=false")
        .execute(&db.pool)
        .await
        .unwrap();
    let resumed = start_optimization_runtime(
        db.pool.clone(),
        url,
        "key".into(),
        OptimizationConfig::default(),
    )
    .await
    .unwrap();
    let recovered = wait_for(&db.pool, id, |r|!r.active()).await;
    assert_eq!(recovered.status, "completed","{:?}",recovered.error);
    assert!(recovered.error.is_none());
    assert!(recovered.result.unwrap()["best"].is_object());
    resumed.stop().await;
    server.abort();
    db.cleanup().await;
}
