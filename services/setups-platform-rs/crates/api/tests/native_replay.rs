//! Opt-in end-to-end replay, real disposable DB + bounded saved-only HTTP source.
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::FutureExt;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use setups_api::{
    SessionAuth,
    batches::batches_router,
    replay::{ReplayState, replay_router},
};
use setups_db::{admission::ReplayAdmissionLimits, runs::resistance, settings_set};
use sqlx::{
    Connection, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{
    collections::HashMap,
    io::Read,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};
use tower::ServiceExt;

const END: i64 = 70_000 * 60;
const FROM: i64 = END - 600;
const LATE_ID: i64 = 9;
const LATE_START: i64 = END - 8_763 * 60;
const REPAIR_ID: i64 = 10;
const REPAIR_PAGE: usize = 13;
const BTC_ID: i64 = 11;
const BTC_START: i64 = 1_754_006_400;
const BTC_END: i64 = BTC_START + END;
const CANCEL_ID: i64 = 12;
const CANCEL_PREFIX_MINUTES: i64 = 12_000;
const GAP_ID: i64 = 13;
const GAP_START: i64 = 60_000 * 60;
const GAP_END: i64 = GAP_START + 2 * 60;
const PARALLEL_INSTRUMENTS: std::ops::Range<i64> = 20..26;
const PARALLEL_COUNT: usize = (PARALLEL_INSTRUMENTS.end - PARALLEL_INSTRUMENTS.start) as usize;
const KEY: &str = "native-replay-test-key";
type SavedBar = (i64, String, String, String, String);
#[derive(Default)]
struct Market {
    btc: Option<Box<[SavedBar]>>,
    calls: AtomicUsize,
    mode: AtomicUsize,
    reads: AtomicUsize,
    primary_pages: AtomicUsize,
    primary_guards: AtomicUsize,
    delay_primary_guards: AtomicBool,
    failing_reads: AtomicUsize,
    repair_reads: AtomicUsize,
    first: Mutex<Option<i64>>,
    block: AtomicBool,
    block_cancel_page: AtomicBool,
    reached: Notify,
    release: Notify,
    parallel_gate: Option<(Semaphore, Semaphore)>,
    evict_on_catalog: Mutex<Option<(sqlx::PgPool, String)>>,
}
fn candle(m: &Market, id: i64, open: i64) -> Value {
    if id == BTC_ID {
        let (at, high, low, close, turnover) = &m.btc.as_ref().unwrap()[((open - BTC_START) / 60) as usize];
        assert_eq!(*at, open);
        // The HLC fixture has no open or base volume; SHORT reads only HLC.
        return json!({"instrumentId":id,"source":"saved-fixture","openTimeUnix":open,"open":close,"high":high,"low":low,"close":close,"volume":"0","quoteTurnover":turnover});
    }
    json!({"instrumentId":id,"source":"saved-fixture","openTimeUnix":open,"open":"100.00000001","high":if open==60 {"200.00000002"}else{"100.00000001"},"low":"100.00000001","close":"100.00000001","volume":"1","quoteTurnover":"100"})
}
fn first_open(id: i64) -> i64 {
    match id {
        LATE_ID => LATE_START,
        BTC_ID => BTC_START,
        _ => 0,
    }
}
fn offline(m: &Market) -> bool {
    m.calls.fetch_add(1, Ordering::SeqCst);
    m.mode.load(Ordering::SeqCst) == 1
}
async fn catalog(State(m): State<Arc<Market>>) -> Response {
    if offline(&m) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let eviction = m.evict_on_catalog.lock().unwrap().take();
    if let Some((pool, key)) = eviction {
        assert_eq!(sqlx::query("delete from replay_cache where cache_key=$1")
            .bind(key).execute(&pool).await.unwrap().rows_affected(), 1);
    }
    let mut instruments = vec![
        json!({"id":7,"exchange":"bybit","category":"linear","symbol":"TEST","status":"Trading"}),
        json!({"id":8,"exchange":"bybit","category":"linear","symbol":"TESTFAIL","status":"Trading"}),
        json!({"id":LATE_ID,"exchange":"bybit","category":"linear","symbol":"TESTLATE","status":"Trading"}),
        json!({"id":REPAIR_ID,"exchange":"bybit","category":"linear","symbol":"TESTREPAIR","status":"Trading"}),
        json!({"id":CANCEL_ID,"exchange":"bybit","category":"linear","symbol":"TESTCANCEL","status":"Trading"}),
        json!({"id":GAP_ID,"exchange":"bybit","category":"linear","symbol":"TESTGAP","status":"Trading"}),
    ];
    if m.btc.is_some() {
        instruments.push(json!({"id":BTC_ID,"exchange":"bybit","category":"linear","symbol":"BTCUSDT","status":"Trading"}));
    }
    if m.parallel_gate.is_some() {
        instruments.extend(PARALLEL_INSTRUMENTS.map(|id|
            json!({"id":id,"exchange":"bybit","category":"linear","symbol":format!("PAR{id}"),"status":"Trading"})
        ));
    }
    Json(json!({"instruments":instruments})).into_response()
}
async fn candles(
    State(m): State<Arc<Market>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if offline(&m) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let id = q["instrumentId"].parse::<i64>().unwrap();
    if id == 7 {
        m.primary_pages.fetch_add(1, Ordering::SeqCst);
    }
    if id == 8 && m.failing_reads.fetch_add(1, Ordering::SeqCst) != 0 {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let from = q["fromUnix"].parse::<i64>().unwrap();
    let to = q["toUnix"].parse::<i64>().unwrap();
    let after = q.get("afterUnix").map(|v| v.parse::<i64>().unwrap());
    let limit = q.get("limit").map_or(5000, |v| v.parse::<usize>().unwrap());
    assert!(limit <= 5000);
    m.reads.fetch_add(1, Ordering::SeqCst);
    {
        let mut first = m.first.lock().unwrap();
        if first.is_none() {
            *first = Some(from);
        }
    }
    if (id == CANCEL_ID && from == CANCEL_PREFIX_MINUTES * 60)
        && m.block_cancel_page.swap(false, Ordering::SeqCst)
        || m.block.swap(false, Ordering::SeqCst)
    {
        m.reached.notify_one();
        m.release.notified().await;
    }
    if PARALLEL_INSTRUMENTS.contains(&id) && from == first_open(id) && after.is_none() {
        let (entered, release) = m.parallel_gate.as_ref().unwrap();
        entered.add_permits(1);
        release.acquire().await.unwrap().forget();
    }
    let begin = from.max(after.map_or(from, |t| t + 60)).max(first_open(id));
    let end = to.min(if id == BTC_ID { BTC_END } else { END });
    let values: Vec<_> = (begin..end)
        .step_by(60)
        .filter(|open| id != GAP_ID || !(GAP_START..GAP_END).contains(open))
        .take(limit)
        .map(|open| candle(&m, id, open))
        .collect();
    let last = values.last().and_then(|v| v["openTimeUnix"].as_i64());
    let next = last.filter(|last| last + 60 < end);
    if id == REPAIR_ID {
        m.repair_reads.fetch_add(1, Ordering::SeqCst);
    }
    Json(json!({"candles":values,"nextCursorUnix":next})).into_response()
}
async fn tail(State(m): State<Arc<Market>>, Json(q): Json<Value>) -> Response {
    if offline(&m) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let from = q["fromUnix"].as_i64().unwrap();
    let unknown = m.mode.load(Ordering::SeqCst) == 2 && m.reads.load(Ordering::SeqCst) > 0;
    let earliest = if m.mode.load(Ordering::SeqCst) == 3 {
        None
    } else {
        Some(())
    };
    if m.delay_primary_guards.load(Ordering::SeqCst)
        && q["instrumentIds"].as_array().unwrap().iter().any(|id| id == 7)
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let instruments: Vec<_> = q["instrumentIds"].as_array().unwrap().iter().map(|id| {
        let id = id.as_i64().unwrap();
        if id == 7 {
            m.primary_guards.fetch_add(1, Ordering::SeqCst);
        }
        let repaired = id == REPAIR_ID && m.repair_reads.load(Ordering::SeqCst) >= REPAIR_PAGE;
        let last = if id == BTC_ID { BTC_END } else { END } - 60;
        json!({"instrumentId":id,"status":"known","earliestStoredOpenTimeUnix":earliest.map(|()| first_open(id)),
            "latestStoredOpenTimeUnix":last,"contiguousThroughOpenTimeUnix":from,"candles":[candle(&m, id, from)],"missingRanges":[],
            "readGuard":{"status":if repaired {"invalid"} else if unknown {"unknown"}else{"valid"},
                "token":{"epoch":"native-fixture","revision":if repaired {"2"}else{"1"}}}})
    }).collect();
    Json(json!({"checkedAt":"2026-12-04T00:00:00Z","instruments":instruments})).into_response()
}
async fn coverage(
    State(m): State<Arc<Market>>,
    Path(id): Path<i64>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if offline(&m) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let from = q["fromUnix"].parse::<i64>().unwrap();
    let to = q["toUnix"].parse::<i64>().unwrap();
    let split = q["splitUnix"].parse::<i64>().unwrap();
    let first = first_open(id).clamp(from, to);
    let mut gaps = if first > from { vec![json!({"fromUnix":from,"toUnix":first})] } else { vec![] };
    let (mut missing, mut warmup_missing) = (0, 0);
    if id == GAP_ID {
        let start = GAP_START.max(first);
        let end = GAP_END.min(to);
        if start < end {
            missing = (end - start) / 60;
            warmup_missing = (end.min(split) - start.min(split)) / 60;
            gaps.push(json!({"fromUnix":start,"toUnix":end}));
        }
    }
    Json(json!({"instrumentId":id,"fromUnix":from,"toUnix":to,"splitUnix":split,"expectedMinutes":(to-from)/60,"presentMinutes":(to-first)/60-missing,
        "missingMinutes":(first-from)/60+missing,"verifiedMinutes":0,"warmupExpectedMinutes":(split-from)/60,"warmupPresentMinutes":(split-first).max(0)/60-warmup_missing,
        "signalExpectedMinutes":(to-split)/60,"signalPresentMinutes":(to-split.max(first))/60-(missing-warmup_missing),"gapCount":gaps.len(),"gaps":gaps,"offset":0,"limit":50,"checkedAt":"2026-12-04T00:00:00Z"})).into_response()
}
async fn request(app: &Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("x-api-key", KEY)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}
fn native(from: i64, asynchronous: bool) -> Value {
    json!({"instruments":[{"exchange":"bybit","category":"linear","symbol":"TEST"}],"fromUnix":from,"toUnix":END+1,
    "algorithmId":"resistance_short","algorithmVersion":setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION,"async":asynchronous,
    "params":{"approachDistancePct":100,"minScore":1,"cooldownMinutes":5,"requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},"imbalance":{"timeframes":["15m"],"minWidthPercent":10000}}})
}
fn params_2938() -> Value {
    json!({
        "pivot": {"leftMinutes": 7200, "rightMinutes": 7200, "confirmationMinutes": 60},
        "minScore": 3, "approachDistancePct": 5, "cooldownMinutes": 60,
        "requireDivergence": true, "divergenceTimeframes": ["15m", "1h"],
        "imbalance": {"timeframes": ["1h", "4h", "1d"], "minWidthPercent": 2},
        "divergence": {"length": 14, "maxLag": 3, "leftBars": 1, "rightBars": 1,
                       "maxDistance": 300, "minMultiplicity": 1}
    })
}
async fn terminal(pool: &PgPool, id: i64) -> String {
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let status: String = sqlx::query_scalar("select status from replay_runs where id=$1")
                .bind(id as i32)
                .fetch_one(pool)
                .await
                .unwrap();
            if matches!(status.as_str(), "done" | "failed" | "cancelled") {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("bounded fixture wait, not a replay runtime deadline")
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires fresh replay_http_fixture_test on a local socket"]
async fn module_declaration_drives_http_preflight_queue_and_cache() {
    use setups_api::replay::fixture_replay_router;
    use setups_detector::replay_test_support::{CONTINUOUS_FIXTURE, FIXTURE, SECOND_FIXTURE};

    let options: PgConnectOptions = std::env::var("TEST_DATABASE_URL").unwrap().parse().unwrap();
    assert!(options.get_socket().is_some());
    assert_eq!(options.get_database(), Some("replay_http_fixture_test"));
    let pool = PgPoolOptions::new().max_connections(6).connect_with(options).await.unwrap();
    let baseline = include_str!("../../db/migrations/0010_baseline.sql")
        .lines().filter(|l| !l.starts_with('\\') && !l.starts_with("SET transaction_timeout"))
        .collect::<Vec<_>>().join("\n");
    sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
        .execute(&pool).await.unwrap();
    setups_db::migrate::ensure_migrations(&pool).await.unwrap();
    let market = Arc::new(Market::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let md = Router::new().route("/v1/instruments", get(catalog))
        .route("/v1/candles", get(candles))
        .route("/v1/instruments/{id}/coverage-range", get(coverage)).with_state(market.clone());
    let server = tokio::spawn(async move { axum::serve(listener, md).await.unwrap() });
    let state = Arc::new(ReplayState {
        pool: pool.clone(), auth: Arc::new(SessionAuth::new(&[KEY.into()])),
        market_url: base.clone(), market_key: "fixture-market-key".into(),
        limits: ReplayAdmissionLimits::default(),
    });
    let jobs = setups_worker::start_replay_jobs(pool.clone(), base, state.market_key.clone(), 1, Duration::from_millis(10)).await.unwrap();
    let result = std::panic::AssertUnwindSafe(async {
        let app = fixture_replay_router(state.clone());
        let default_app = replay_router(state.clone());
        let from = 600;
        let to = 720;
        for (index, (module, saved, params, effective, expected_warmup, signal_offset, label)) in [
            (&FIXTURE, json!({"warmupMinutes":3,"saved":true}), json!({"warmupMinutes":2}),
                json!({"warmupMinutes":2,"shape":{"values":["a,b"],"enabled":true},"saved":true}), 2, 0, None),
            (&SECOND_FIXTURE, json!({"label":"saved-label"}), json!({}),
                json!({"history":{"minutes":3},"label":"saved-label"}), 3, 60, Some("saved-label")),
        ].into_iter().enumerate() {
        market.mode.store(0, Ordering::SeqCst);
        let identity = module.identity;
        settings_set(&pool, &format!("algorithm:{}", identity.algorithm_id), &json!({"params":saved})).await.unwrap();
        let body = json!({
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"TEST"}],
            "fromUnix":from,"toUnix":to,"algorithmId":identity.algorithm_id,
            "algorithmVersion":identity.version,"params":params,"async":true,
        });
        let mut wrong = body.clone();
        wrong["algorithmVersion"] = json!("0");
        wrong["instruments"].as_array_mut().unwrap().push(json!({"exchange":"bybit","category":"linear","symbol":"TESTFAIL"}));
        let calls = market.calls.load(Ordering::SeqCst);
        for path in ["/v1/replay-preflight", "/v1/replay-runs"] {
            let mut unsupported = body.clone();
            unsupported["algorithmId"] = json!(CONTINUOUS_FIXTURE.identity.algorithm_id);
            unsupported["algorithmVersion"] = json!(CONTINUOUS_FIXTURE.identity.version);
            assert_eq!(request(&app, "POST", path, unsupported).await,
                (StatusCode::BAD_REQUEST, json!({"error":"unknown_algorithm"})));
            if identity == SECOND_FIXTURE.identity {
                let mut invalid = body.clone();
                invalid["params"] = json!({"label":42});
                assert_eq!(request(&app, "POST", path, invalid).await,
                    (StatusCode::BAD_REQUEST, json!({"error":"invalid_params"})));
            }
            assert_eq!(request(&default_app, "POST", path, body.clone()).await,
                (StatusCode::BAD_REQUEST, json!({"error":"unknown_algorithm"})));
            assert_eq!(request(&app, "POST", path, wrong.clone()).await,
                (StatusCode::BAD_REQUEST, json!({"error":"algorithm_version_changed_repeat_preflight"})));
        }
        let counts: (i64, i64) = sqlx::query_as("select (select count(*) from replay_runs), (select count(*) from replay_batches)")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(counts, (index as i64 * 2, 0));
        assert_eq!(market.calls.load(Ordering::SeqCst), calls);

        let (status, preflight) = request(&app, "POST", "/v1/replay-preflight", body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{preflight}");
        assert_eq!(preflight["canRun"], true);
        assert_eq!(preflight["results"][0]["status"], "ready");
        assert_eq!(preflight["results"][0]["coverage"]["fromUnix"], from - i64::from(expected_warmup) * 60);
        assert_eq!(preflight["requiredHistoryMinutes"], expected_warmup);
        assert_eq!(preflight["algorithmVersion"], identity.version);
        assert_eq!(preflight["request"]["params"], effective);
        let launch = preflight["request"].clone();
        let limited = fixture_replay_router(Arc::new(ReplayState {
            pool: pool.clone(), auth: state.auth.clone(), market_url: state.market_url.clone(),
            market_key: state.market_key.clone(),
            limits: ReplayAdmissionLimits { max_work_minutes: i64::from(expected_warmup) + 1, ..state.limits },
        }));
        let (status, rejected) = request(&limited, "POST", "/v1/replay-runs", launch.clone()).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{rejected}");
        assert_eq!(rejected["requested"], expected_warmup + 2);
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", launch.clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let id = queued["runs"][0]["id"].as_i64().unwrap();
        assert_eq!(terminal(&pool, id).await, "done");
        let (algorithm, version, params, setups, warmup, processed): (String, String, Value, Value, i32, i32) =
            sqlx::query_as("select algorithm_id, algorithm_version, params, setups, warmup_minutes, processed_minutes from replay_runs where id=$1")
                .bind(id as i32).fetch_one(&pool).await.unwrap();
        assert_eq!((algorithm.as_str(), version.as_str(), &params, warmup, processed),
            (identity.algorithm_id, identity.version, &effective, expected_warmup, 2));
        let mut expected = json!({"algorithmId":algorithm,"algorithmVersion":version,
            "openTimeUnix":from+signal_offset,"closeTimeUnix":from+signal_offset+60,
            "closePrice":"100.00000001","params":effective});
        if let Some(label) = label { expected["label"] = json!(label); }
        assert_eq!(setups, json!([expected]));
        let key = setups_db::module_replay_cache_key((identity.algorithm_id, identity.version), ("bybit", "linear", "TEST"), (from, to), effective.clone());
        let cached: (Value, Value) = sqlx::query_as("select params,setups from replay_cache where cache_key=$1")
            .bind(key).fetch_one(&pool).await.unwrap();
        assert_eq!(cached, (effective, setups.clone()));

        market.mode.store(1, Ordering::SeqCst);
        let calls = market.calls.load(Ordering::SeqCst);
        let (status, cached) = request(&app, "POST", "/v1/replay-preflight", body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cached["results"][0]["status"], "cached");
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", launch).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let hit = queued["runs"][0]["id"].as_i64().unwrap();
        assert_ne!(id, hit);
        assert_eq!(terminal(&pool, hit).await, "done");
        let cached: (bool, Value) = sqlx::query_as("select cache_hit,setups from replay_runs where id=$1")
            .bind(hit as i32).fetch_one(&pool).await.unwrap();
        assert_eq!(cached, (true, setups.clone()));
        // History remains readable even when the module is closed to new runs.
        for run_id in [id, hit] {
            let (status, page) = request(&default_app, "GET", &format!("/v1/replay-runs/{run_id}"), Value::Null).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            assert_eq!(page["run"]["id"], run_id);
            assert_eq!(page["run"]["params"], setups[0]["params"]);
            assert_eq!(page["total"], 1);
            for field in ["algorithmId", "algorithmVersion", "params", "openTimeUnix", "closeTimeUnix", "closePrice"] {
                assert_eq!(page["setups"][0][field], setups[0][field], "{field}");
            }
        }
        assert_eq!(market.calls.load(Ordering::SeqCst), calls);
        }
    }).catch_unwind().await;
    jobs.stop().await;
    server.abort();
    pool.close().await;
    if let Err(panic) = result { std::panic::resume_unwind(panic); }
}

#[tokio::test]
#[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
async fn native_replay_api_queue_full_prefix_cache_legacy_and_no_notifications() {
    let btc = std::env::var_os("RESISTANCE_REAL_BARS").map(|path| {
        let mut bytes = Vec::new();
        std::fs::File::open(path).unwrap().take(8 * 1024 * 1024).read_to_end(&mut bytes).unwrap();
        let mut bars: Vec<SavedBar> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(bars.len(), 130_000);
        bars.truncate(70_000);
        assert!(bars.iter().enumerate().all(|(i, bar)| bar.0 == BTC_START + i as i64 * 60));
        bars.into_boxed_slice()
    });
    let url = std::env::var("TEST_DATABASE_URL").expect("explicit isolated TEST_DATABASE_URL");
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap().ends_with("_test"));
    let name = format!(
        "native_replay_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let baseline = include_str!("../../db/migrations/0010_baseline.sql")
        .lines()
        .filter(|l| !l.starts_with('\\') && !l.starts_with("SET transaction_timeout"))
        .collect::<Vec<_>>()
        .join("\n");
    sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');")).execute(&pool).await.unwrap();
    setups_db::migrate::ensure_migrations(&pool).await.unwrap();
    let market = Arc::new(Market {
        btc,
        parallel_gate: Some((Semaphore::new(0), Semaphore::new(0))),
        ..Market::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let md = Router::new()
        .route("/v1/instruments", get(catalog))
        .route("/v1/candles", get(candles))
        .route("/v1/candles/tail-batch", post(tail))
        .route("/v1/instruments/{id}/coverage-range", get(coverage))
        .with_state(market.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, md).await.unwrap();
    });
    let base = format!("http://{address}");
    let state = Arc::new(ReplayState {
        pool: pool.clone(),
        auth: Arc::new(SessionAuth::new(&[KEY.into()])),
        market_url: base.clone(),
        market_key: "fixture-market-key".into(),
        limits: ReplayAdmissionLimits::default(),
    });
    let app = replay_router(state.clone()).merge(batches_router(state.clone()));
    let mut jobs = Some(setups_worker::start_replay_jobs(
        pool.clone(),
        base.clone(),
        "fixture-market-key".into(),
        1,
        Duration::from_millis(10),
    )
    .await
    .unwrap());
    let result=std::panic::AssertUnwindSafe(async {
        use setups_db::admission::{AdmissionInstrument, QueueError, ReplayAdmissionInput, enqueue_replay_runs};
        use setups_domain::parameter_metadata::{AlgorithmIdentity, SPIKE_DROP_IDENTITY, SPIKE_IDENTITY};

        let mut mismatch = ReplayAdmissionInput {
            identity: SPIKE_DROP_IDENTITY,
            instruments: ["TEST", "OTHER"].into_iter().map(|symbol| AdmissionInstrument {
                exchange: "bybit".into(), category: "linear".into(), symbol: symbol.into(),
            }).collect(),
            from_unix: FROM,
            to_unix: END + 1,
            params: setups_domain::AlgorithmParams::default(),
        };
        for identity in [SPIKE_DROP_IDENTITY, AlgorithmIdentity { version: "wrong-version", ..SPIKE_IDENTITY }] {
            mismatch.identity = identity;
            assert!(matches!(enqueue_replay_runs(&pool, &mismatch, &ReplayAdmissionLimits::default()).await,
                Err(QueueError::Json(message)) if message == "replay_algorithm_identity_mismatch"));
        }
        let legacy=json!({"instruments":[{"exchange":"bybit","category":"linear","symbol":"TEST"}],"fromUnix":FROM,"toUnix":END+1,"async":true});
        for path in ["/v1/replay-preflight", "/v1/replay-runs"] {
            let mut unknown=legacy.clone();
            unknown["algorithmId"]=json!("unknown-replay-fixture");
            assert_eq!(request(&app,"POST",path,unknown).await,
                (StatusCode::BAD_REQUEST,json!({"error":"unknown_algorithm"})));
            for id in [setups_domain::SPIKE_ALGORITHM_ID, setups_domain::SPIKE_DROP_ALGORITHM_ID] {
                let mut wrong_version=legacy.clone();
                wrong_version["algorithmId"]=json!(id);
                wrong_version["algorithmVersion"]=json!("wrong-version");
                assert_eq!(request(&app,"POST",path,wrong_version).await,
                    (StatusCode::BAD_REQUEST,json!({"error":"algorithm_version_changed_repeat_preflight"})));
            }
        }
        assert_eq!(sqlx::query_as::<_, (i64, i64)>("select (select count(*) from replay_batches), (select count(*) from replay_runs)")
            .fetch_one(&pool).await.unwrap(), (0, 0));
        let (status, default_preflight)=request(&app,"POST","/v1/replay-preflight",legacy.clone()).await;
        assert_eq!(status,StatusCode::OK,"{default_preflight}");
        assert_eq!(default_preflight["request"]["algorithmId"],setups_domain::SPIKE_ALGORITHM_ID);
        assert_eq!(default_preflight["request"]["params"],json!(setups_domain::SpikeParams::default()));
        let mut drop_request=legacy.clone();
        drop_request["algorithmId"]=json!(setups_domain::SPIKE_DROP_ALGORITHM_ID);
        let (status, drop_preflight)=request(&app,"POST","/v1/replay-preflight",drop_request).await;
        assert_eq!(status,StatusCode::OK,"{drop_preflight}");
        assert_eq!(drop_preflight["request"]["algorithmVersion"],setups_domain::SPIKE_DROP_ALGORITHM_VERSION);
        assert_eq!(drop_preflight["request"]["params"],json!(setups_domain::SpikeDropParams::default()));
        let (status,preflight)=request(&app,"POST","/v1/replay-preflight",native(FROM,true)).await;
        assert_eq!(status,StatusCode::OK,"{preflight}");
        assert!(preflight["checkedAt"].is_string());
        assert!(preflight["requiredHistoryMinutes"].is_null());
        assert_eq!(preflight["requiredHistory"],"canonical_saved_prefix");
        assert_eq!(preflight["canRun"],true);
        let expected_params: setups_domain::ResistanceShortParams =
            serde_json::from_value(native(FROM, true)["params"].clone()).unwrap();
        let mut expected_request = native(FROM, true);
        expected_request["params"] = json!(expected_params);
        assert_eq!(preflight["request"], expected_request);
        assert_eq!(preflight["results"].as_array().unwrap().len(),1);
        let coverage=&preflight["results"][0]["coverage"];
        assert_eq!(coverage["canonicalStart"],0);
        assert_eq!(coverage["instrumentId"],7);
        for field in ["fromUnix","toUnix","splitUnix","expectedMinutes","presentMinutes","missingMinutes","verifiedMinutes","warmupExpectedMinutes","warmupPresentMinutes","signalExpectedMinutes","signalPresentMinutes","gapCount","gaps","offset","limit","checkedAt"] {assert!(!coverage[field].is_null(),"missing coverage field {field}: {coverage}");}
        market.block.store(true,Ordering::SeqCst);
        let (status,created)=request(&app,"POST","/v1/replay-runs",preflight["request"].clone()).await;
        assert_eq!(status,StatusCode::ACCEPTED,"{created}");let id=created["runs"][0]["id"].as_i64().unwrap();
        tokio::time::timeout(Duration::from_secs(10),market.reached.notified()).await.unwrap();
        assert_eq!(*market.first.lock().unwrap(),Some(0),"must not substitute the last 65536 minutes");
        let (status,legacy_created)=request(&app,"POST","/v1/replay-runs",legacy).await;
        assert_eq!(status,StatusCode::ACCEPTED,"legacy admission must account native rows without decoding them as legacy: {legacy_created}");
        let legacy_id=legacy_created["runs"][0]["id"].as_i64().unwrap();
        let queued:String=sqlx::query_scalar("select status from replay_runs where id=$1").bind(legacy_id as i32).fetch_one(&pool).await.unwrap();assert_eq!(queued,"queued");
        let (_,cancel_queued)=request(&app,"POST","/v1/replay-runs",native(FROM-120,true)).await;let cancelled_id=cancel_queued["runs"][0]["id"].as_i64().unwrap();
        let (status,cancelled)=request(&app,"POST",&format!("/v1/replay-runs/{cancelled_id}/cancel"),Value::Null).await;assert_eq!(status,StatusCode::OK,"{cancelled}");assert_eq!(cancelled["run"]["status"],"cancelled");
        market.release.notify_one();
        assert_eq!(terminal(&pool,id).await,"done","{:?}",setups_db::runs::get_run_full(&pool,id).await.unwrap());
        assert_eq!(terminal(&pool,legacy_id).await,"done");
        let (status, drop_created)=request(&app,"POST","/v1/replay-runs",drop_preflight["request"].clone()).await;
        assert_eq!(status,StatusCode::ACCEPTED,"{drop_created}");
        let drop_id=drop_created["runs"][0]["id"].as_i64().unwrap();
        assert_eq!(terminal(&pool,drop_id).await,"done");
        // The worker must honor existing cache entries even for retired versions.
        let version = "retired-replay-fixture";
        let from = FROM + 60;
        let query = setups_db::CacheQuery {
            exchange_code: "bybit".into(), category: "linear".into(), symbol: "TEST".into(),
            algorithm_id: setups_domain::SPIKE_ALGORITHM_ID.into(), algorithm_version: version.into(),
            params: setups_domain::AlgorithmParams::Spike(setups_domain::SpikeParams::default()),
            from_unix: from, to_unix: END + 1,
        };
        let mut params = json!(query.params);
        // Historical rows can contain fields discarded by the legacy codec.
        params["legacyExtra"] = json!(true);
        let enqueue_retired = || async {
            sqlx::query_scalar::<_, i32>("insert into replay_runs (exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, origin) values ('bybit','linear','TEST',$1,$2,$3,to_timestamp($4),to_timestamp($5),'manual') returning id")
                .bind(&query.algorithm_id).bind(version).bind(&params).bind(from).bind(END + 1)
                .fetch_one(&pool).await.unwrap()
        };
        let calls_before = market.calls.load(Ordering::SeqCst);
        let miss_id = enqueue_retired().await;
        assert_eq!(terminal(&pool, i64::from(miss_id)).await, "failed");
        let error: String = sqlx::query_scalar("select error from replay_runs where id=$1")
            .bind(miss_id).fetch_one(&pool).await.unwrap();
        assert_eq!(error, "unsupported_algorithm_version: create a new run using the current algorithm");
        sqlx::query("insert into replay_cache (cache_key, exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, setups, warmup_minutes, processed_minutes) values ($1,'bybit','linear','TEST',$2,$3,$4,to_timestamp($5),to_timestamp($6),'[]',2,7)")
            .bind(setups_db::canonical_cache_key(&query)).bind(&query.algorithm_id).bind(version)
            .bind(&params).bind(from).bind(END + 1).execute(&pool).await.unwrap();
        let hit_id = enqueue_retired().await;
        assert_eq!(terminal(&pool, i64::from(hit_id)).await, "done");
        let cached: (bool, i32, i32) = sqlx::query_as("select cache_hit,warmup_minutes,processed_minutes from replay_runs where id=$1")
            .bind(hit_id).fetch_one(&pool).await.unwrap();
        assert_eq!(cached, (true, 2, 7));
        assert_eq!(market.calls.load(Ordering::SeqCst), calls_before);
        let query = setups_db::CacheQuery {
            algorithm_version: setups_domain::SPIKE_ALGORITHM_VERSION.into(),
            from_unix: 30 * 1440 * 60,
            to_unix: 30 * 1440 * 60 + 60,
            ..query
        };
        let key = setups_db::canonical_cache_key(&query);
        let body = json!({"instruments":[{"exchange":"bybit","category":"linear","symbol":"TEST"}],
            "fromUnix":query.from_unix,"toUnix":query.to_unix,"params":query.params});
        let limited = replay_router(Arc::new(ReplayState {
            pool: pool.clone(), auth: state.auth.clone(), market_url: base.clone(),
            market_key: state.market_key.clone(),
            limits: ReplayAdmissionLimits { max_work_minutes: 1, ..state.limits },
        }));
        for (router, expected) in [(&limited, "failed"), (&app, "done")] {
            sqlx::query("insert into replay_cache (cache_key, exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, setups, warmup_minutes, processed_minutes) values ($1,'bybit','linear','TEST',$2,$3,$4,to_timestamp($5),to_timestamp($6),'[]',2,7)")
                .bind(&key).bind(&query.algorithm_id).bind(&query.algorithm_version)
                .bind(json!(query.params)).bind(query.from_unix).bind(query.to_unix).execute(&pool).await.unwrap();
            *market.evict_on_catalog.lock().unwrap() = Some((pool.clone(), key.clone()));
            let reads = market.reads.load(Ordering::SeqCst);
            let (status, response) = request(router,"POST","/v1/replay-runs",body.clone()).await;
            assert_eq!(status, StatusCode::OK, "{response}");
            let run = &response["runs"][0];
            assert_eq!(run["status"], expected, "{response}");
            if expected == "failed" {
                assert!(run["error"].as_str().unwrap().contains("work_minutes"), "{response}");
                assert_eq!(market.reads.load(Ordering::SeqCst), reads);
            } else {
                assert_eq!(run["cacheHit"], false);
                assert!(market.reads.load(Ordering::SeqCst) > reads);
            }
        }
        let legacy_setup = json!(setups_domain::SpikeSetup {
            algorithm_id: query.algorithm_id.clone(), algorithm_version: query.algorithm_version.clone(),
            open_time_unix: query.from_unix, close_time_unix: query.to_unix,
            close_price: "100.00000001".into(), params: query.params.clone(), details: None,
        });
        let mut independent_setup = legacy_setup.clone();
        independent_setup["params"] = json!({"fixtureThreshold":"0.00000001","nested":{"enabled":true}});
        assert!(serde_json::from_value::<setups_domain::SpikeSetup>(independent_setup.clone()).is_err());
        for setup in [legacy_setup, independent_setup] {
            let saved = json!([setup]);
            assert_eq!(sqlx::query("update replay_cache set setups=$2 where cache_key=$1")
                .bind(&key).bind(&saved).execute(&pool).await.unwrap().rows_affected(), 1);
            let reads = market.reads.load(Ordering::SeqCst);
            let (status, response) = request(&app,"POST","/v1/replay-runs",body.clone()).await;
            assert_eq!(status, StatusCode::OK, "{response}");
            let run = &response["runs"][0];
            assert_eq!(run["status"], "done");
            assert_eq!(run["cacheHit"], true);
            assert_eq!(market.reads.load(Ordering::SeqCst), reads);
            let run_id = run["id"].as_i64().unwrap();
            let persisted: Value = sqlx::query_scalar("select setups from replay_runs where id=$1")
                .bind(run_id as i32).fetch_one(&pool).await.unwrap();
            assert_eq!(persisted, saved);
            let (status, page) = request(&app,"GET",&format!("/v1/replay-runs/{run_id}"),Value::Null).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            assert_eq!(page["setups"][0]["params"], saved[0]["params"]);
            assert_eq!(page["setups"][0]["closePrice"], saved[0]["closePrice"]);
        }
        let (status,page)=request(&app,"GET",&format!("/v1/replay-runs/{id}?limit=500"),Value::Null).await;
        assert_eq!(status,StatusCode::OK,"{page}");assert!(page["total"].as_i64().unwrap()>0,"old resistance must remain active beyond 65536 minutes: {page}");
        assert_eq!(page["run"]["quality"]["source"]["canonicalStart"],0);assert_eq!(page["run"]["quality"]["complete"],true);
        assert_eq!(page["run"]["processedMinutes"],70000);
        let metadata=setups_db::runs::get_run_page(&pool,id,0,1).await.unwrap().unwrap();assert!(metadata.run.setups.is_null());assert_eq!(metadata.setups_page.as_array().unwrap().len(),1);
        assert!(setups_db::runs::list_recent_runs(&pool,200).await.unwrap().iter().find(|r|r.id==id).unwrap().setups.is_null());
        for setup in page["setups"].as_array().unwrap() {assert_eq!(setup["algorithmId"],"resistance_short");assert_eq!(setup["direction"],"short");assert_eq!(setup["closePrice"],"100.00000001");assert!(setup["score"].is_number());assert!(setup["id"].is_string());assert!(setup["params"]["volumeMultiplier"].is_null());assert_eq!(setup["identity"]["source"]["canonical_start"],0);}
        let cached:Value=sqlx::query_scalar("select setups from replay_cache where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();assert_eq!(cached.as_array().unwrap().len(),page["total"].as_i64().unwrap() as usize);
        let no_notifications:(i64,i64,i64)=sqlx::query_as("select (select count(*) from live_setups),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)").fetch_one(&pool).await.unwrap();assert_eq!(no_notifications,(0,0,0));
        market.mode.store(1,Ordering::SeqCst);let calls=market.calls.load(Ordering::SeqCst);
        let (status,hit)=request(&app,"POST","/v1/replay-runs",native(FROM,false)).await;assert_eq!(status,StatusCode::OK,"{hit}");assert_eq!(hit["runs"][0]["cacheHit"],true);assert_eq!(hit["runs"][0]["status"],"done");
        let (_,cached_preflight)=request(&app,"POST","/v1/replay-preflight",native(FROM,true)).await;assert_eq!(cached_preflight["canRun"],true);assert_eq!(cached_preflight["results"][0]["status"],"cached");assert_eq!(market.calls.load(Ordering::SeqCst),calls,"cache hit must not read catalog/source/coverage");
        market.mode.store(2,Ordering::SeqCst);
        let runs_before:i64=sqlx::query_scalar("select count(*) from replay_runs").fetch_one(&pool).await.unwrap();
        let (status,changed)=request(&app,"POST","/v1/replay-runs",native(FROM-60,true)).await;
        assert_eq!(status,StatusCode::SERVICE_UNAVAILABLE,"{changed}");
        assert_eq!(changed["error"],"native_source_unavailable");
        let runs_after:i64=sqlx::query_scalar("select count(*) from replay_runs").fetch_one(&pool).await.unwrap();
        assert_eq!(runs_after,runs_before,"source rejection must happen before enqueue");
        let bad_cache:i64=sqlx::query_scalar("select count(*) from replay_cache where algorithm_id='resistance_short' and from_ts=to_timestamp($1)").bind((FROM-60) as f64).fetch_one(&pool).await.unwrap();assert_eq!(bad_cache,0);
        market.mode.store(0,Ordering::SeqCst);market.block.store(true,Ordering::SeqCst);
        let (_,running)=request(&app,"POST","/v1/replay-runs",native(FROM-180,true)).await;let running_id=running["runs"][0]["id"].as_i64().unwrap();tokio::time::timeout(Duration::from_secs(10),market.reached.notified()).await.unwrap();
        let (status,cancelled)=request(&app,"POST",&format!("/v1/replay-runs/{running_id}/cancel"),Value::Null).await;assert_eq!(status,StatusCode::OK,"{cancelled}");assert_eq!(cancelled["run"]["status"],"cancel_requested");market.release.notify_one();assert_eq!(terminal(&pool,running_id).await,"cancelled");
        market.mode.store(3,Ordering::SeqCst);
        let (status,missing)=request(&app,"POST","/v1/replay-runs",native(FROM-240,true)).await;
        assert_eq!(status,StatusCode::SERVICE_UNAVAILABLE,"{missing}");
        assert_eq!(missing["error"],"native_source_unavailable");
        let runs_after_missing:i64=sqlx::query_scalar("select count(*) from replay_runs").fetch_one(&pool).await.unwrap();
        assert_eq!(runs_after_missing,runs_before+1,"missing canonical origin must not enqueue a failed run");
        let invalid_cache:i64=sqlx::query_scalar("select count(*) from replay_cache where algorithm_id='resistance_short' and from_ts in (to_timestamp($1),to_timestamp($2),to_timestamp($3))").bind((FROM-120) as f64).bind((FROM-180) as f64).bind((FROM-240) as f64).fetch_one(&pool).await.unwrap();assert_eq!(invalid_cache,0);
        let native_params: setups_domain::ResistanceShortParams=serde_json::from_value(created["runs"][0]["params"].clone()).unwrap();let instrument=setups_db::admission::AdmissionInstrument {exchange:"bybit".into(),category:"linear".into(),symbol:"TEST".into()};
        let race = resistance::reserve(
            &pool,
            &[instrument.clone()],
            &[None],
            FROM,
            END + 1,
            &native_params,
            &ReplayAdmissionLimits::default(),
            setups_db::admission::ReserveStatus::Running,
        )
        .await
        .unwrap()
        .remove(0);
        assert!(race.cache_hit);
        sqlx::query("delete from replay_cache where cache_key=$1")
            .bind(race.cache_key())
            .execute(&pool)
            .await
            .unwrap();
        let race_limits = ReplayAdmissionLimits {
            max_work_minutes: 69_998,
            ..ReplayAdmissionLimits::default()
        };
        assert!(matches!(
            resistance::admit_captured_miss(&pool, &race, 0, &race_limits).await,
            Err(setups_db::admission::QueueError::Admission(ref error))
                if error.resource == setups_db::admission::AdmissionResource::WorkMinutes
        ));
        let (status, cache_hit, quality): (String, bool, Option<Value>) =
            sqlx::query_as("select status,cache_hit,quality from replay_runs where id=$1")
                .bind(race.id as i32)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "running");
        assert!(cache_hit, "failed reserve must not change cached accounting");
        assert_eq!(quality, None);

        market.mode.store(0, Ordering::SeqCst);
        let before = market.calls.load(Ordering::SeqCst);
        setups_worker::resistance_replay::execute_market(
            &pool,
            &race,
            &base,
            "fixture-market-key",
            &AtomicBool::new(false),
        )
        .await
        .unwrap();
        assert_eq!(terminal(&pool, race.id).await, "done");
        let (cache_hit, quality): (bool, Value) =
            sqlx::query_as("select cache_hit,quality from replay_runs where id=$1")
                .bind(race.id as i32)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(!cache_hit);
        assert_eq!(quality["source"]["canonicalStart"], 0);
        assert!(
            market.calls.load(Ordering::SeqCst) >= before + 5,
            "disappeared cache must be recaptured and admitted before execution"
        );
        eprintln!("NATIVE_CACHE_RACE_ACCEPTED failed_reserve_preserves_hit=true recaptured_miss_admitted=true canonical_start=0");
        assert!(resistance::cache_key(&instrument,FROM,END+1,&native_params).starts_with("resistance_short@"));
        eprintln!("NATIVE_REPLAY_ACCEPTED canonical_minutes=70000 setups={} queued_cancel=true running_cancel=true missing_origin_rejected_before_enqueue=true paged_metadata_no_archive=true source_changed_rejected_before_enqueue=true offline_cache_no_reads=true legacy_queue_done=true historical_notifications=0",page["total"]);

        // The small-pivot scenario above exercises behavior around emitted setups;
        // This batch distinguishes failure, successful evaluation and a run with no usable data.
        let wide_from = END - (23_795 - 1) * 60;
        let mut wide = native(wide_from, true);
        wide["instruments"] = json!([
            {"exchange":"bybit","category":"linear","symbol":"TESTFAIL"},
            {"exchange":"bybit","category":"linear","symbol":"TESTREPAIR"},
            {"exchange":"bybit","category":"linear","symbol":"TEST"},
            {"exchange":"bybit","category":"linear","symbol":"TESTLATE"}
        ]);
        wide["params"] = params_2938();
        let guards_before = market.primary_guards.load(Ordering::SeqCst);
        let pages_before = market.primary_pages.load(Ordering::SeqCst);
        let (status, preflight) = request(&app, "POST", "/v1/replay-preflight", wide.clone()).await;
        assert_eq!(status, StatusCode::OK, "{preflight}");
        assert_eq!(preflight["canRun"], true);
        let results = preflight["results"].as_array().unwrap();
        assert_eq!(results.len(), 4);
        let late_preflight = results.iter().find(|item| item["symbol"] == "TESTLATE").unwrap();
        assert_eq!(late_preflight["status"], "ready");
        assert_eq!(late_preflight["coverage"]["signalPresentMinutes"], 8_763);
        let typed: setups_domain::ResistanceShortParams = serde_json::from_value(wide["params"].clone()).unwrap();
        assert_eq!(preflight["request"]["params"], json!(typed));
        let guards_after_preflight = market.primary_guards.load(Ordering::SeqCst);
        let delayed = std::env::var("REPLAY_FIXTURE_DELAY_PRIMARY_GUARDS").as_deref() == Ok("1");
        market.delay_primary_guards.store(delayed, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", preflight["request"].clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let children = queued["runs"].as_array().unwrap();
        assert_eq!(children.len(), 4);
        let child_id = |symbol: &str| children.iter().find(|run| run["symbol"] == symbol).unwrap()["id"].as_i64().unwrap();
        let wide_id = child_id("TEST");
        let failed_id = child_id("TESTFAIL");
        let repair_id = child_id("TESTREPAIR");
        let late_id = child_id("TESTLATE");
        assert!(failed_id < wide_id, "the only worker must encounter the failure first");
        assert_eq!(terminal(&pool, failed_id).await, "failed");
        let status = terminal(&pool, wide_id).await;
        let primary_terminal_ms = started.elapsed().as_millis();
        market.delay_primary_guards.store(false, Ordering::SeqCst);
        let (http_status, detail) = request(&app, "GET", &format!("/v1/replay-runs/{wide_id}?limit=1"), Value::Null).await;
        assert_eq!(http_status, StatusCode::OK);
        assert_eq!(status, "done", "{}", detail["run"]["error"]);
        assert_eq!(detail["run"]["status"], "done");
        assert_eq!(detail["run"]["params"], json!(typed));
        assert!(detail["run"]["error"].is_null());
        assert_eq!(detail["run"]["cacheHit"], false);
        assert_eq!(detail["run"]["processedMinutes"], 70_000);
        assert_eq!(detail["run"]["warmupMinutes"], wide_from / 60 - 1);
        assert!(detail["run"]["quality"]["evaluatedMinutes"].as_i64().unwrap() > 0);
        assert_eq!(detail["run"]["quality"]["source"]["canonicalStart"], 0);
        assert_eq!(detail["run"]["quality"]["complete"], true);
        let (http_status, failed) = request(&app, "GET", &format!("/v1/replay-runs/{failed_id}?limit=1"), Value::Null).await;
        assert_eq!(http_status, StatusCode::OK, "{failed}");
        assert_eq!(failed["run"]["status"], "failed");
        assert_eq!(failed["run"]["params"], json!(typed));
        assert_eq!(failed["run"]["cacheHit"], false);
        assert_eq!(failed["run"]["processedMinutes"], 1_000);
        assert_eq!(failed["run"]["quality"]["complete"], false);
        assert_eq!(failed["run"]["error"], r#"replay source error: resistance replay: Source("native_market_read_failed")"#);
        assert_eq!(market.failing_reads.load(Ordering::SeqCst), 2);
        assert_eq!(terminal(&pool, late_id).await, "done");
        let (http_status, late) = request(&app, "GET", &format!("/v1/replay-runs/{late_id}?limit=1"), Value::Null).await;
        assert_eq!(http_status, StatusCode::OK, "{late}");
        assert_eq!(late["run"]["status"], "done");
        assert_eq!(late["run"]["cacheHit"], false);
        assert!(late["run"]["error"].is_null());
        assert_eq!(late["total"], 0);
        assert_eq!(late["run"]["processedMinutes"], 8_763);
        assert_eq!(late["run"]["warmupMinutes"], 0);
        let quality = &late["run"]["quality"];
        assert_eq!(quality["source"]["canonicalStart"], LATE_START);
        assert_eq!(quality["complete"], true);
        assert_eq!(quality["status"], "no_usable_data");
        assert_eq!(quality["evaluatedMinutes"], 0);
        assert_eq!(quality["unavailableMinutes"], 23_795);
        assert_eq!(terminal(&pool, repair_id).await, "failed");
        let (http_status, repair) = request(&app, "GET", &format!("/v1/replay-runs/{repair_id}?limit=1"), Value::Null).await;
        assert_eq!(http_status, StatusCode::OK, "{repair}");
        assert_eq!(repair["run"]["status"], "failed");
        assert_eq!(repair["run"]["error"], "replay source error: native_frozen_source_changed_or_unknown");
        assert_eq!(repair["run"]["processedMinutes"], 12_000);
        assert_eq!(repair["run"]["warmupMinutes"], 12_000);
        assert_eq!(repair["run"]["quality"]["source"]["token"]["revision"], "1");
        assert_eq!(repair["run"]["quality"]["complete"], false);
        assert_eq!(repair["total"], 0);
        assert_eq!(market.repair_reads.load(Ordering::SeqCst), REPAIR_PAGE);
        let repair_cached: bool = sqlx::query_scalar("select exists(select 1 from replay_cache where symbol='TESTREPAIR')")
            .fetch_one(&pool).await.unwrap();
        assert!(!repair_cached);
        let batch_ids: Vec<i32> = sqlx::query_scalar("select batch_id from replay_runs where id in ($1, $2, $3, $4)")
            .bind(failed_id as i32).bind(wide_id as i32).bind(late_id as i32).bind(repair_id as i32).fetch_all(&pool).await.unwrap();
        assert_eq!(batch_ids.len(), 4);
        assert!(batch_ids.iter().all(|id| *id == batch_ids[0]));
        let (http_status, batch) = request(&app, "GET", &format!("/v1/replay-batches/{}", batch_ids[0]), Value::Null).await;
        assert_eq!(http_status, StatusCode::OK, "{batch}");
        let summary = &batch["run"];
        assert_eq!(summary["status"], "done");
        assert_eq!(summary["instrumentCount"], 4);
        assert_eq!(summary["activeInstruments"], 0);
        assert_eq!(summary["doneInstruments"], 2);
        assert_eq!(summary["failedInstruments"], 2);
        assert_eq!(summary["cancelledInstruments"], 0);
        assert_eq!(summary["error"], "Инструментов с ошибкой: 2");
        let pages = market.primary_pages.load(Ordering::SeqCst) - pages_before;
        let preflight_guards = guards_after_preflight - guards_before;
        let queue_and_worker_guards = market.primary_guards.load(Ordering::SeqCst) - guards_after_preflight;
        assert!(pages >= 70, "instrument must traverse the full input");
        eprintln!("NATIVE_REPLAY_2938_SOURCE_HTTP pages={pages} preflight_guards={preflight_guards} queue_and_worker_guards={queue_and_worker_guards} injected_guard_delay_ms={} submit_to_primary_terminal_ms={primary_terminal_ms}", if delayed { 10 } else { 0 });
        if market.btc.is_some() {
            wide["instruments"] = json!([{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}]);
            wide["fromUnix"] = json!(BTC_START + wide_from);
            wide["toUnix"] = json!(BTC_END + 1);
            let (status, preflight) = request(&app, "POST", "/v1/replay-preflight", wide).await;
            assert_eq!(status, StatusCode::OK, "{preflight}");
            assert_eq!(preflight["canRun"], true);
            assert_eq!(preflight["results"][0]["coverage"]["canonicalStart"], BTC_START);
            let (status, queued) = request(&app, "POST", "/v1/replay-runs", preflight["request"].clone()).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
            let id = queued["runs"][0]["id"].as_i64().unwrap();
            let status = terminal(&pool, id).await;
            let (http_status, detail) = request(&app, "GET", &format!("/v1/replay-runs/{id}?limit=1"), Value::Null).await;
            assert_eq!(http_status, StatusCode::OK, "{detail}");
            assert_eq!(status, "done", "{}", detail["run"]["error"]);
            let run = &detail["run"];
            assert_eq!(run["params"], json!(typed));
            assert!(run["error"].is_null());
            assert_eq!(run["cacheHit"], false);
            assert_eq!(run["processedMinutes"], 70_000);
            assert_eq!(run["warmupMinutes"], 46_205);
            let quality = &run["quality"];
            assert_eq!(quality["source"]["canonicalStart"], BTC_START);
            assert_eq!(quality["complete"], true);
            assert_eq!(quality["status"], "complete");
            assert_eq!(quality["evaluatedMinutes"], 23_795);
            assert_eq!(quality["unavailableMinutes"], 0);
            eprintln!("NATIVE_REPLAY_2938_SAVED_BTC processed=70000 warmup=46205 evaluated=23795 unavailable=0 setups={}", detail["total"]);

            market.mode.store(1, Ordering::SeqCst);
            let calls_before = market.calls.load(Ordering::SeqCst);
            let (status, cached) = request(&app, "POST", "/v1/replay-preflight", preflight["request"].clone()).await;
            assert_eq!(status, StatusCode::OK, "{cached}");
            assert_eq!(cached["canRun"], true);
            assert_eq!(cached["results"][0]["status"], "cached");
            assert_eq!(&cached["results"][0]["quality"], quality);
            assert_eq!(cached["request"], preflight["request"]);
            let (status, queued_hit) = request(&app, "POST", "/v1/replay-runs", cached["request"].clone()).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{queued_hit}");
            let hit_id = queued_hit["runs"][0]["id"].as_i64().unwrap();
            assert_ne!(hit_id, id);
            let status = terminal(&pool, hit_id).await;
            let (http_status, hit) = request(&app, "GET", &format!("/v1/replay-runs/{hit_id}?limit=1"), Value::Null).await;
            assert_eq!(http_status, StatusCode::OK, "{hit}");
            assert_eq!(status, "done", "{hit}");
            assert_eq!(hit["run"]["cacheHit"], true);
            assert_eq!(hit["run"]["qualitySourceRunId"], id);
            assert!(cached["results"][0]["computedAt"].is_string());
            assert_eq!(hit["run"]["qualityComputedAt"], cached["results"][0]["computedAt"]);
            for field in ["quality", "params", "processedMinutes", "warmupMinutes", "error"] {
                assert_eq!(hit["run"][field], run[field], "cached field {field}");
            }
            assert_eq!(hit["total"], detail["total"]);
            assert_eq!(hit["setups"], detail["setups"]);
            assert_eq!(market.calls.load(Ordering::SeqCst), calls_before, "cached BTC replay must not contact the source");
            eprintln!("NATIVE_REPLAY_2938_SAVED_BTC_CACHE_HIT done=true source_requests=0 original_quality=true processed=70000 evaluated=23795");
        }
        let no_notifications: (i64, i64, i64) = sqlx::query_as("select (select count(*) from live_setups),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(no_notifications, (0, 0, 0));
        eprintln!("NATIVE_REPLAY_2938_BATCH_ACCEPTED done=2 failed=2 active=0 cancelled=0 full_processed=70000 full_evaluated={} failed_processed=1000 no_usable_processed=8763 no_usable_evaluated=0 no_usable_unavailable=23795 repair_processed=12000 repair_reads={REPAIR_PAGE} repair_cached=false notifications=0", detail["run"]["quality"]["evaluatedMinutes"]);

        market.mode.store(0, Ordering::SeqCst);
        let mut cancel_request = native(wide_from, true);
        cancel_request["params"] = params_2938();
        cancel_request["instruments"][0]["symbol"] = json!("TESTCANCEL");
        market.block_cancel_page.store(true, Ordering::SeqCst);
        let reads_before = market.reads.load(Ordering::SeqCst);
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", cancel_request.clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let cancel_id = queued["runs"][0]["id"].as_i64().unwrap();
        let run_path = format!("/v1/replay-runs/{cancel_id}");
        tokio::time::timeout(Duration::from_secs(10), market.reached.notified()).await.unwrap();
        let (status, before) = request(&app, "GET", &run_path, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{before}");
        assert_eq!(before["run"]["status"], "running");
        assert_eq!(before["run"]["processedMinutes"], CANCEL_PREFIX_MINUTES);
        assert_eq!(before["run"]["warmupMinutes"], CANCEL_PREFIX_MINUTES);
        let (status, cancelled) = request(&app, "POST", &format!("{run_path}/cancel"), Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{cancelled}");
        assert_eq!(cancelled["run"]["status"], "cancel_requested");
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), terminal(&pool, cancel_id)).await.unwrap(), "cancelled");
        market.release.notify_one();
        let (status, after) = request(&app, "GET", &run_path, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{after}");
        assert_eq!(after["run"]["status"], "cancelled");
        for field in ["quality", "processedMinutes", "warmupMinutes"] {
            assert_eq!(after["run"][field], before["run"][field]);
        }
        assert!(after["run"]["error"].is_null());
        assert_eq!(after["run"]["quality"]["complete"], false);
        assert_eq!(after["total"], 0);
        assert_eq!(market.reads.load(Ordering::SeqCst) - reads_before, 13);
        let cached: bool = sqlx::query_scalar("select exists(select 1 from replay_cache where symbol='TESTCANCEL')")
            .fetch_one(&pool).await.unwrap();
        assert!(!cached);
        eprintln!("NATIVE_REPLAY_2938_LONG_CANCEL processed={CANCEL_PREFIX_MINUTES} reads=13 terminal_before_page_release=true cache=false");

        *market.first.lock().unwrap() = None;
        let reads_before = market.reads.load(Ordering::SeqCst);
        let (status, retry) = request(&app, "POST", "/v1/replay-runs", cancel_request).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{retry}");
        let retry_id = retry["runs"][0]["id"].as_i64().unwrap();
        assert_ne!(retry_id, cancel_id);
        let terminal_status = terminal(&pool, retry_id).await;
        let (status, completed) = request(&app, "GET", &format!("/v1/replay-runs/{retry_id}"), Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{completed}");
        assert_eq!(terminal_status, "done", "{completed}");
        let run = &completed["run"];
        assert_eq!(run["params"], after["run"]["params"]);
        assert_eq!(run["cacheHit"], false);
        assert!(run["error"].is_null());
        assert_eq!(run["processedMinutes"], 70_000);
        assert_eq!(run["warmupMinutes"], 46_205);
        assert_eq!(run["quality"]["evaluatedMinutes"], 23_795);
        assert_eq!(run["quality"]["complete"], true);
        assert_eq!(*market.first.lock().unwrap(), Some(0));
        assert_eq!(market.reads.load(Ordering::SeqCst) - reads_before, 70);
        let cached_from: Vec<i32> = sqlx::query_scalar("select quality_source_run_id from replay_cache where symbol='TESTCANCEL'")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(cached_from, [retry_id as i32]);
        let (status, cancelled_after_retry) = request(&app, "GET", &run_path, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{cancelled_after_retry}");
        assert_eq!(cancelled_after_retry, after);
        eprintln!("NATIVE_REPLAY_2938_RETRY_AFTER_CANCEL processed=70000 reads=70 starts_at_origin=true original_unchanged=true cache_from_retry=true");

        // A distinct export range forces a cold run without evicting the retry result.
        let mut pause_request = native(wide_from + 60, true);
        pause_request["params"] = params_2938();
        pause_request["instruments"][0]["symbol"] = json!("TESTCANCEL");
        market.block_cancel_page.store(true, Ordering::SeqCst);
        let reads_before = market.reads.load(Ordering::SeqCst);
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", pause_request).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let pause_id = queued["runs"][0]["id"].as_i64().unwrap();
        assert_eq!(queued["runs"][0]["cacheHit"], false);
        let pause_path = format!("/v1/replay-runs/{pause_id}");
        tokio::time::timeout(Duration::from_secs(10), market.reached.notified()).await.unwrap();
        let (status, before) = request(&app, "GET", &pause_path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(before["run"]["processedMinutes"], CANCEL_PREFIX_MINUTES);
        let (status, paused) = request(&app, "PUT", "/v1/settings/replay", json!({"paused":true})).await;
        assert_eq!((status, paused), (StatusCode::OK, json!({"paused":true})));
        let (status, paused) = request(&app, "GET", "/v1/settings/replay", Value::Null).await;
        assert_eq!((status, paused), (StatusCode::OK, json!({"paused":true})));
        market.release.notify_one();
        let paused_run = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let (status, detail) = request(&app, "GET", &pause_path, Value::Null).await;
                assert_eq!(status, StatusCode::OK);
                assert_eq!(detail["run"]["status"], "running");
                if detail["run"]["processedMinutes"] == CANCEL_PREFIX_MINUTES + 1_000 { break detail; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        assert_eq!(paused_run["run"]["warmupMinutes"], 13_000);
        assert_eq!(paused_run["run"]["quality"]["complete"], false);
        let calls_at_pause = market.calls.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(650)).await;
        let (status, still_paused) = request(&app, "GET", &pause_path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(still_paused, paused_run);
        assert_eq!(market.reads.load(Ordering::SeqCst) - reads_before, 13);
        assert_eq!(market.calls.load(Ordering::SeqCst), calls_at_pause);
        let cached: bool = sqlx::query_scalar("select exists(select 1 from replay_cache where quality_source_run_id=$1)")
            .bind(pause_id as i32).fetch_one(&pool).await.unwrap();
        assert!(!cached);
        let (status, resumed) = request(&app, "PUT", "/v1/settings/replay", json!({"paused":false})).await;
        assert_eq!((status, resumed), (StatusCode::OK, json!({"paused":false})));
        assert_eq!(terminal(&pool, pause_id).await, "done");
        let (status, resumed) = request(&app, "GET", &pause_path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resumed["run"]["id"], pause_id);
        assert_eq!(resumed["run"]["processedMinutes"], 70_000);
        assert_eq!(resumed["run"]["warmupMinutes"], 46_206);
        assert_eq!(resumed["run"]["quality"]["evaluatedMinutes"], 23_794);
        assert_eq!(resumed["run"]["quality"]["unavailableMinutes"], 0);
        assert_eq!(resumed["run"]["quality"]["complete"], true);
        assert!(resumed["run"]["error"].is_null());
        assert_eq!(resumed["run"]["cacheHit"], false);
        assert_eq!(resumed["run"]["qualitySourceRunId"], pause_id);
        assert_eq!(market.reads.load(Ordering::SeqCst) - reads_before, 70);
        eprintln!("NATIVE_REPLAY_2938_PAUSE_RESUME paused_processed=13000 stable_ms=650 paused_reads=13 done_processed=70000 reads=70 same_run=true");

        let mut gap_request = native(wide_from, true);
        gap_request["params"] = params_2938();
        gap_request["instruments"][0]["symbol"] = json!("TESTGAP");
        let (status, preflight) = request(&app, "POST", "/v1/replay-preflight", gap_request).await;
        assert_eq!(status, StatusCode::OK, "{preflight}");
        assert_eq!(preflight["canRun"], true);
        let coverage = &preflight["results"][0]["coverage"];
        assert_eq!(coverage["missingMinutes"], 2);
        assert_eq!(coverage["gaps"], json!([{"fromUnix":GAP_START,"toUnix":GAP_END}]));
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", preflight["request"].clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let gap_id = queued["runs"][0]["id"].as_i64().unwrap();
        assert_eq!(terminal(&pool, gap_id).await, "done");
        let (status, result) = request(&app, "GET", &format!("/v1/replay-runs/{gap_id}"), Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        let run = &result["run"];
        assert!(run["error"].is_null());
        assert_eq!(run["cacheHit"], false);
        assert_eq!(run["processedMinutes"], 70_000);
        assert_eq!(run["warmupMinutes"], 46_205);
        assert_eq!(run["quality"]["status"], "partial");
        assert_eq!(run["quality"]["complete"], true);
        assert_eq!(run["quality"]["evaluatedMinutes"], 13_795);
        assert_eq!(run["quality"]["unavailableMinutes"], 10_000);
        let (status, intervals) = request(&app, "GET", &format!("/v1/replay-runs/{gap_id}/quality-intervals?limit=500"), Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(intervals["available"], true);
        let rows = intervals["intervals"].as_array().unwrap();
        assert_eq!(intervals["total"], rows.len());
        let mut cursor = GAP_START;
        for row in rows.iter().filter(|row| row["reason"] == "historical_gap") {
            assert_eq!(row["fromUnix"], cursor);
            cursor = row["toUnix"].as_i64().unwrap();
        }
        assert_eq!(cursor, END);
        market.mode.store(1, Ordering::SeqCst);
        let calls_before = market.calls.load(Ordering::SeqCst);
        let (status, cached) = request(&app, "POST", "/v1/replay-preflight", preflight["request"].clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cached["results"][0]["status"], "cached");
        assert_eq!(cached["results"][0]["quality"], run["quality"]);
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", cached["request"].clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let hit_id = queued["runs"][0]["id"].as_i64().unwrap();
        assert_ne!(hit_id, gap_id);
        assert_eq!(terminal(&pool, hit_id).await, "done");
        let (status, hit) = request(&app, "GET", &format!("/v1/replay-runs/{hit_id}"), Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(hit["run"]["cacheHit"], true);
        assert_eq!(hit["run"]["qualitySourceRunId"], gap_id);
        for field in ["quality", "qualityComputedAt", "processedMinutes", "warmupMinutes"] {
            assert_eq!(hit["run"][field], run[field]);
        }
        assert_eq!(hit["setups"], result["setups"]);
        let (status, cached_intervals) = request(&app, "GET", &format!("/v1/replay-runs/{hit_id}/quality-intervals?limit=500"), Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cached_intervals, intervals);
        assert_eq!(market.calls.load(Ordering::SeqCst), calls_before);
        market.mode.store(0, Ordering::SeqCst);
        eprintln!("NATIVE_REPLAY_2938_PARTIAL_GAP processed=70000 missing_bars=2 evaluated=13795 unavailable=10000 sticky_gap=true cached_quality_intervals_match=true source_requests_on_repeat=0");

        jobs.take().unwrap().stop().await;
        // Claim explicitly so eviction is guaranteed to occur after admission and before execution.
        for allowed in [true, false] {
            let from = 30 * 1440 * 60;
            let to = from + if allowed { 120 } else { ReplayAdmissionLimits::default().max_work_minutes * 60 };
            let input = ReplayAdmissionInput {
                identity: SPIKE_IDENTITY,
                instruments: vec![AdmissionInstrument { exchange: "bybit".into(), category: "linear".into(), symbol: "TEST".into() }],
                from_unix: from, to_unix: to, params: setups_domain::AlgorithmParams::default(),
            };
            let key = setups_db::canonical_cache_key(&setups_db::CacheQuery {
                exchange_code: "bybit".into(), category: "linear".into(), symbol: "TEST".into(),
                algorithm_id: SPIKE_IDENTITY.algorithm_id.into(), algorithm_version: SPIKE_IDENTITY.version.into(),
                from_unix: from, to_unix: to, params: input.params.clone(),
            });
            sqlx::query("insert into replay_cache (cache_key, exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, setups, warmup_minutes, processed_minutes) values ($1,'bybit','linear','TEST',$2,$3,$4,to_timestamp($5),to_timestamp($6),'[]',2,7)")
                .bind(&key).bind(SPIKE_IDENTITY.algorithm_id).bind(SPIKE_IDENTITY.version)
                .bind(json!(input.params)).bind(from).bind(to).execute(&pool).await.unwrap();
            let queued = enqueue_replay_runs(&pool, &input, &state.limits).await.unwrap();
            assert_eq!(queued.len(), 1);
            assert!(queued[0].cache_hit);
            assert_eq!(sqlx::query("delete from replay_cache where cache_key=$1")
                .bind(&key).execute(&pool).await.unwrap().rows_affected(), 1);
            let Some(setups_db::runs::resistance::Claimed::Legacy(run)) = setups_db::runs::resistance::claim(&pool, 1).await.unwrap() else {
                panic!("expected a queued numeric replay");
            };
            assert_eq!(run.id, queued[0].id);
            let calls = market.calls.load(Ordering::SeqCst);
            let reads = market.reads.load(Ordering::SeqCst);
            setups_worker::execute_queued_run(&pool, &run, &base, &state.market_key, &AtomicBool::new(false)).await;
            let (status, cache_hit, error): (String, bool, Option<String>) = sqlx::query_as("select status, cache_hit, error from replay_runs where id=$1")
                .bind(run.id as i32).fetch_one(&pool).await.unwrap();
            let cached: bool = sqlx::query_scalar("select exists(select 1 from replay_cache where cache_key=$1)")
                .bind(&key).fetch_one(&pool).await.unwrap();
            assert_eq!(cached, allowed);
            if allowed {
                assert_eq!((status.as_str(), cache_hit, error), ("done", false, None));
                assert!(market.reads.load(Ordering::SeqCst) > reads);
            } else {
                assert_eq!(status, "failed");
                assert!(error.unwrap().contains("work_minutes limit exceeded"));
                assert_eq!(market.calls.load(Ordering::SeqCst), calls);
            }
        }
        jobs = Some(setups_worker::start_replay_jobs(
            pool.clone(), base.clone(), "fixture-market-key".into(), 2, Duration::from_millis(10),
        ).await.unwrap());
        let mut parallel = native(wide_from, true);
        parallel["params"] = params_2938();
        parallel["instruments"] = json!(PARALLEL_INSTRUMENTS.map(|id|
            json!({"exchange":"bybit","category":"linear","symbol":format!("PAR{id}")})
        ).collect::<Vec<_>>());
        let (entered, release) = market.parallel_gate.as_ref().unwrap();
        let reads_before = market.reads.load(Ordering::SeqCst);
        let (status, queued) = request(&app, "POST", "/v1/replay-runs", parallel).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let runs = queued["runs"].as_array().unwrap();
        assert_eq!(runs.len(), PARALLEL_COUNT);
        tokio::time::timeout(Duration::from_secs(10), entered.acquire_many(2)).await.unwrap().unwrap().forget();
        let batch_id: i32 = sqlx::query_scalar("select batch_id from replay_runs where id=$1")
            .bind(runs[0]["id"].as_i64().unwrap() as i32).fetch_one(&pool).await.unwrap();
        let occupancy: (i64, i64) = sqlx::query_as("select count(*) filter(where status='running'), count(*) filter(where status='queued') from replay_runs where batch_id=$1")
            .bind(batch_id).fetch_one(&pool).await.unwrap();
        assert_eq!(occupancy, (2, 4));
        release.add_permits(PARALLEL_COUNT);
        for run in runs {
            assert_eq!(terminal(&pool, run["id"].as_i64().unwrap()).await, "done");
        }
        let outcomes: (i64, i64) = sqlx::query_as("select count(*), count(*) filter(where status='done' and error is null and not cache_hit and processed_minutes=70000 and warmup_minutes=46205 and quality->>'evaluatedMinutes'='23795') from replay_runs where batch_id=$1")
            .bind(batch_id).fetch_one(&pool).await.unwrap();
        assert_eq!(outcomes, (6, 6));
        assert_eq!(market.reads.load(Ordering::SeqCst) - reads_before, 420);
        let (status, batch) = request(&app, "GET", &format!("/v1/replay-batches/{batch_id}"), Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{batch}");
        for (field, value) in [("doneInstruments",6),("activeInstruments",0),("failedInstruments",0),("cancelledInstruments",0)] {
            assert_eq!(batch["run"][field], value);
        }
        eprintln!("NATIVE_REPLAY_2938_PARALLEL done=6 observed_running=2 observed_queued=4 processed=420000 chart_reads=420 cache_hits=0");
    }).catch_unwind().await;
    market.release.notify_waiters();
    let (_, release) = market.parallel_gate.as_ref().unwrap();
    release.add_permits(PARALLEL_COUNT);
    if let Some(jobs) = jobs {
        jobs.stop().await;
    }
    server.abort();
    let _ = server.await;
    pool.close().await;
    let cleanup = sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await;
    if let Err(panic) = result {
        if let Err(error) = cleanup {
            eprintln!("fixture cleanup failed: {error}");
        }
        std::panic::resume_unwind(panic);
    }
    cleanup.unwrap();
}

#[derive(Default)]
struct DelayedMarket {
    active: AtomicUsize,
    max_active: AtomicUsize,
    calls: AtomicUsize,
    chart_reads: AtomicUsize,
    execution_end: i64,
    offline: AtomicBool,
    offline_requests: AtomicUsize,
}

const BULK_FIRST_ID: i64 = 1_000;
const BULK_COUNT: usize = 848;
const BULK_TO: i64 = 1_794_700_800;
const BULK_START: i64 = BULK_TO - END;
const BULK_WORK: i64 = 59_360_000;

async fn delayed_catalog(State(market): State<Arc<DelayedMarket>>) -> Response {
    market.calls.fetch_add(1, Ordering::SeqCst);
    let instruments: Vec<_> = (100..=108)
        .map(|id| (id, format!("TEST{id}")))
        .chain((0..BULK_COUNT).map(|i| (BULK_FIRST_ID + i as i64, format!("BULK{i}"))))
        .map(|(id, symbol)| {
            json!({"id":id,"exchange":"bybit","category":"linear","symbol":symbol,"status":"Trading"})
        })
        .collect();
    Json(json!({"instruments":instruments})).into_response()
}

async fn delayed_tail(
    State(market): State<Arc<DelayedMarket>>,
    Json(query): Json<Value>,
) -> Response {
    market.calls.fetch_add(1, Ordering::SeqCst);
    let id = query["instrumentIds"][0].as_i64().unwrap();
    let from = query["fromUnix"].as_i64().unwrap();
    let active = market.active.fetch_add(1, Ordering::SeqCst) + 1;
    market.max_active.fetch_max(active, Ordering::SeqCst);
    if id < BULK_FIRST_ID {
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    market.active.fetch_sub(1, Ordering::SeqCst);
    let earliest = if query["readGuards"][0]["toUnix"] == 0 {
        0
    } else if id >= BULK_FIRST_ID {
        BULK_START
    } else {
        FROM - 120
    };
    let previous = &query["readGuards"][0]["previous"];
    let guard_status = if id == 108 && !previous.is_null() {
        "invalid"
    } else {
        "valid"
    };
    Json(json!({"checkedAt":"2026-12-09T00:00:00Z","instruments":[{
        "instrumentId":id,"status":"known","earliestStoredOpenTimeUnix":earliest,
        "latestStoredOpenTimeUnix":if id >= BULK_FIRST_ID { BULK_TO-60 } else { END-60 },"contiguousThroughOpenTimeUnix":from,
        "candles":[{"instrumentId":id,"openTimeUnix":from,"open":"100","high":"100","low":"100","close":"100","volume":"1","quoteTurnover":"100"}],
        "missingRanges":[],"readGuard":{"status":guard_status,"token":{"epoch":"preflight-fixture","revision":"1"}}
    }]}))
    .into_response()
}

async fn delayed_coverage(
    State(market): State<Arc<DelayedMarket>>,
    Path(id): Path<i64>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    market.calls.fetch_add(1, Ordering::SeqCst);
    let from = query["fromUnix"].parse::<i64>().unwrap();
    let to = query["toUnix"].parse::<i64>().unwrap();
    let split = query["splitUnix"].parse::<i64>().unwrap();
    Json(json!({"instrumentId":id,"fromUnix":from,"toUnix":to,"splitUnix":split,
        "expectedMinutes":(to-from)/60,"presentMinutes":(to-from)/60,"missingMinutes":0,"verifiedMinutes":0,
        "warmupExpectedMinutes":(split-from)/60,"warmupPresentMinutes":(split-from)/60,
        "signalExpectedMinutes":(to-split)/60,"signalPresentMinutes":(to-split)/60,
        "gapCount":0,"gaps":[],"offset":0,"limit":50,"checkedAt":"2026-12-09T00:00:00Z"})).into_response()
}

async fn bulk_execution_candles(
    State(market): State<Arc<DelayedMarket>>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let id = query["instrumentId"].parse::<i64>().unwrap();
    let from = query["fromUnix"].parse::<i64>().unwrap();
    let to = query["toUnix"].parse::<i64>().unwrap();
    let limit = query["limit"].parse::<usize>().unwrap();
    assert!((BULK_FIRST_ID..BULK_FIRST_ID + BULK_COUNT as i64).contains(&id));
    assert!((BULK_START..market.execution_end).contains(&from));
    assert_eq!((from - BULK_START) % 60_000, 0);
    assert_eq!(to, (from + 5_000 * 60).min(market.execution_end));
    assert_eq!(limit, 1_000);
    market.chart_reads.fetch_add(1, Ordering::SeqCst);
    let candles: Vec<_> = (from..to).step_by(60).take(limit).map(|open| {
        json!({"instrumentId":id,"source":"saved-fixture","openTimeUnix":open,"open":"100","high":"100","low":"100","close":"100","volume":"1","quoteTurnover":"100"})
    }).collect();
    let next = candles.last().and_then(|candle| candle["openTimeUnix"].as_i64()).filter(|last| last + 60 < to);
    Json(json!({"candles":candles,"nextCursorUnix":next})).into_response()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
async fn native_preflight_defaults_full_dto_bounded_misses_and_launch_snapshot() {
    let workers: usize = std::env::var("REPLAY_FIXTURE_WORKERS")
        .map_or(4, |value| value.parse().unwrap());
    assert!((1..=8).contains(&workers));
    let url = std::env::var("TEST_DATABASE_URL").expect("explicit isolated TEST_DATABASE_URL");
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap().ends_with("_test"));
    let name = format!(
        "native_preflight_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let baseline = include_str!("../../db/migrations/0010_baseline.sql")
        .lines()
        .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
        .collect::<Vec<_>>()
        .join("\n");
    sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');")).execute(&pool).await.unwrap();
    setups_db::migrate::ensure_migrations(&pool).await.unwrap();
    settings_set(
        &pool,
        "algorithm:resistance_short",
        &json!({"params":{"cooldownMinutes":9,"requireDivergence":false,"pivot":{"leftMinutes":1},"imbalance":{"timeframes":["15m"]}}}),
    )
    .await
    .unwrap();

    let full = std::env::var_os("REPLAY_FIXTURE_BULK_FULL").is_some();
    let (minutes, warmup, evaluated) = if full {
        (70_000i32, 46_205i32, 23_795i32)
    } else if std::env::var_os("REPLAY_FIXTURE_BULK_MULTIPAGE").is_some() {
        (16_000i32, 15_000i32, 1_000i32)
    } else {
        (60, 0, 0)
    };
    let unavailable = minutes - warmup - evaluated;
    let quality_status = if evaluated == 0 { "no_usable_data" } else { "complete" };
    let market = Arc::new(DelayedMarket {
        execution_end: BULK_START + i64::from(minutes) * 60,
        ..DelayedMarket::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let md = Router::new()
        .route("/v1/instruments", get(delayed_catalog))
        .route("/v1/candles", get(bulk_execution_candles))
        .route("/v1/candles/tail-batch", post(delayed_tail))
        .route("/v1/instruments/{id}/coverage-range", get(delayed_coverage))
        .layer(axum::middleware::from_fn_with_state(
            market.clone(),
            |State(market): State<Arc<DelayedMarket>>, req: Request<Body>, next: axum::middleware::Next| async move {
                if market.offline.load(Ordering::SeqCst) {
                    market.offline_requests.fetch_add(1, Ordering::SeqCst);
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                next.run(req).await
            },
        ))
        .with_state(market.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, md).await.unwrap();
    });
    let state = Arc::new(ReplayState {
        pool: pool.clone(),
        auth: Arc::new(SessionAuth::new(&[KEY.into()])),
        market_url: format!("http://{address}"),
        market_key: "fixture-market-key".into(),
        // The full fixture includes the final close via an exclusive end one
        // second later; admission conservatively rounds up that partial minute.
        limits: ReplayAdmissionLimits { max_work_minutes: if full { BULK_WORK + BULK_COUNT as i64 } else { BULK_WORK }, ..ReplayAdmissionLimits::default() },
    });
    let app = replay_router(state.clone()).merge(batches_router(state));
    let instruments: Vec<_> = (100..=108)
        .map(|id| json!({"exchange":"bybit","category":"linear","symbol":format!("TEST{id}")}))
        .collect();

    let mut jobs = None;
    let result = std::panic::AssertUnwindSafe(async {
        let (status, preflight) = request(
            &app,
            "POST",
            "/v1/replay-preflight",
            json!({"algorithmId":"resistance_short","instruments":instruments,"fromUnix":FROM,"toUnix":END+1}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{preflight}");
        let observed = market.max_active.load(Ordering::SeqCst);
        assert!(
            (2..=4).contains(&observed),
            "miss concurrency must be bounded above one and at most four, observed={observed}"
        );
        assert!(preflight["checkedAt"].is_string());
        assert!(preflight["requiredHistoryMinutes"].is_null());
        assert_eq!(preflight["requiredHistory"], "canonical_saved_prefix");
        assert_eq!(preflight["canRun"], false);
        assert_eq!(preflight["request"]["instruments"], json!(instruments));
        assert_eq!(preflight["request"]["fromUnix"], FROM);
        assert_eq!(preflight["request"]["toUnix"], END + 1);
        assert_eq!(preflight["request"]["algorithmId"], "resistance_short");
        assert_eq!(preflight["request"]["algorithmVersion"], setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION);
        assert_eq!(preflight["request"]["async"], true);
        let expected: setups_domain::ResistanceShortParams = serde_json::from_value(
            json!({"cooldownMinutes":9,"requireDivergence":false,"pivot":{"leftMinutes":1},"imbalance":{"timeframes":["15m"]}}),
        )
        .unwrap();
        let actual: setups_domain::ResistanceShortParams =
            serde_json::from_value(preflight["request"]["params"].clone()).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            preflight["request"]["params"]["pivot"]["rightMinutes"],
            json!(setups_domain::ResistanceShortParams::default().pivot.right_minutes)
        );
        let results = preflight["results"].as_array().unwrap();
        assert_eq!(results.len(), 9);
        for (offset, result) in results.iter().enumerate() {
            let id = 100 + offset as i64;
            assert_eq!(result["symbol"], format!("TEST{id}"));
            if id == 108 {
                assert_eq!(result["status"], "unavailable");
            } else {
                assert_eq!(result["coverage"]["instrumentId"], id);
                assert_eq!(result["status"], "ready");
                for field in ["fromUnix","toUnix","splitUnix","canonicalStart","expectedMinutes","presentMinutes","missingMinutes","verifiedMinutes","warmupExpectedMinutes","warmupPresentMinutes","signalExpectedMinutes","signalPresentMinutes","gapCount","gaps","offset","limit","checkedAt"] {
                    assert!(!result["coverage"][field].is_null(), "missing {field} for {id}");
                }
            }
        }
        let calls = market.calls.load(Ordering::SeqCst);
        market.max_active.store(0, Ordering::SeqCst);
        let mut launch_request = preflight["request"].clone();
        launch_request["instruments"] = json!(&instruments[..8]);
        let (created_status, created) = request(
            &app,
            "POST",
            "/v1/replay-runs",
            launch_request,
        )
        .await;
        assert_eq!(created_status, StatusCode::ACCEPTED, "{created}");
        assert_eq!(created["runs"].as_array().unwrap().len(), 8);
        for run in created["runs"].as_array().unwrap() {
            let admitted: setups_domain::ResistanceShortParams =
                serde_json::from_value(run["params"].clone()).unwrap();
            assert_eq!(admitted, expected);
            assert_eq!(run["quality"]["source"]["canonicalStart"], FROM - 120);
        }
        assert_eq!(
            market.calls.load(Ordering::SeqCst),
            calls + 17,
            "eight misses require one catalog read and two guarded source reads each"
        );
        let admission_concurrency = market.max_active.load(Ordering::SeqCst);
        assert!(
            (2..=4).contains(&admission_concurrency),
            "admission source captures must be bounded above one and at most four, observed={admission_concurrency}"
        );

        let bulk_from = BULK_TO - (23_795 - 1) * 60;
        let bulk_params = serde_json::from_value(params_2938()).unwrap();
        let bulk_instruments: Vec<_> = (0..BULK_COUNT)
            .map(|index| setups_db::admission::AdmissionInstrument {
                exchange: "bybit".into(),
                category: "linear".into(),
                symbol: format!("BULK{index}"),
            })
            .collect();
        let starts = vec![Some(BULK_START); BULK_COUNT];
        let defaults = ReplayAdmissionLimits::default();
        assert!(defaults.max_work_minutes >= BULK_WORK);
        let denied = resistance::reserve(
            &pool,
            &bulk_instruments,
            &starts,
            bulk_from,
            BULK_TO,
            &bulk_params,
            &ReplayAdmissionLimits { max_work_minutes: BULK_WORK - 1, ..defaults },
            setups_db::admission::ReserveStatus::Queued,
        )
        .await;
        assert!(matches!(denied, Err(setups_db::admission::QueueError::Admission(error))
            if error.resource == setups_db::admission::AdmissionResource::WorkMinutes
                && error.requested == BULK_WORK && error.limit == BULK_WORK - 1));
        if full {
            let denied = resistance::reserve(
                &pool, &bulk_instruments, &starts, bulk_from, BULK_TO + 1,
                &bulk_params, &ReplayAdmissionLimits { max_work_minutes: BULK_WORK, ..defaults },
                setups_db::admission::ReserveStatus::Queued,
            ).await;
            assert!(matches!(denied, Err(setups_db::admission::QueueError::Admission(error))
                if error.resource == setups_db::admission::AdmissionResource::WorkMinutes
                    && error.requested == BULK_WORK + BULK_COUNT as i64 && error.limit == BULK_WORK));
        }
        let counts: (i64, i64) = sqlx::query_as(
            "select (select count(*) from replay_batches), (select count(*) from replay_runs)",
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(counts, (1, 8), "an over-budget package must not add batch or run rows");
        let mut bulk_request = native(bulk_from, true);
        bulk_request["toUnix"] = json!(BULK_TO);
        bulk_request["params"] = json!(bulk_params);
        bulk_request["instruments"] = json!(bulk_instruments.iter().map(|i|
            json!({"exchange":i.exchange,"category":i.category,"symbol":i.symbol})
        ).collect::<Vec<_>>());
        let calls = market.calls.load(Ordering::SeqCst);
        let (status, bulk_preflight) = request(&app, "POST", "/v1/replay-preflight", bulk_request.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let preflight_calls = market.calls.load(Ordering::SeqCst) - calls;
        assert_eq!(preflight_calls, 1 + 3 * BULK_COUNT);
        assert_eq!(bulk_preflight["canRun"], true);
        assert_eq!(bulk_preflight["request"], bulk_request);
        let results = bulk_preflight["results"].as_array().unwrap();
        assert_eq!(results.len(), BULK_COUNT);
        for (index, (item, expected)) in results.iter().zip(&bulk_instruments).enumerate() {
            assert_eq!(item["symbol"], expected.symbol);
            assert_eq!(item["status"], "ready");
            assert_eq!(item["coverage"]["instrumentId"], BULK_FIRST_ID + index as i64);
            assert_eq!(item["coverage"]["canonicalStart"], BULK_START);
        }
        let (status, bulk) = request(&app, "POST", "/v1/replay-runs", bulk_preflight["request"].clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let admission_calls = market.calls.load(Ordering::SeqCst) - calls - preflight_calls;
        assert_eq!(admission_calls, 1 + 2 * BULK_COUNT);
        let runs = bulk["runs"].as_array().unwrap();
        assert_eq!(runs.len(), BULK_COUNT);
        for (run, expected) in runs.iter().zip(&bulk_instruments) {
            assert_eq!(run["symbol"], expected.symbol);
            assert_eq!(run["status"], "queued");
            assert_eq!(run["cacheHit"], false);
        }
        let reserved: (i64, i64, i64, i32) = sqlx::query_as(
            "select count(*), count(*) filter (where r.quality->'source'->>'canonicalStart'=$1::text and r.params=$2 and r.status='queued' and not r.cache_hit), count(distinct r.batch_id), max(b.instrument_count) from replay_runs r join replay_batches b on b.id=r.batch_id where r.symbol like 'BULK%'",
        )
        .bind(BULK_START.to_string())
        .bind(json!(bulk_params))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(reserved, (848, 848, 1, 848));
        eprintln!("NATIVE_REPLAY_2938_BULK_ADMISSION queued={BULK_COUNT} preflight_calls={preflight_calls} admission_calls={admission_calls} work_minutes={BULK_WORK} one_minute_under_rejects_atomically=true worker_started=false");
        let epoch_rejection = resistance::reserve(
            &pool,
            &bulk_instruments[..1],
            &[None],
            BULK_START,
            BULK_TO,
            &setups_domain::ResistanceShortParams::default(),
            &ReplayAdmissionLimits {
                max_work_minutes: 29_911_679,
                ..ReplayAdmissionLimits::default()
            },
            setups_db::admission::ReserveStatus::Queued,
        )
        .await;
        assert!(matches!(
            epoch_rejection,
            Err(setups_db::admission::QueueError::Admission(ref error))
                if error.requested == 29_911_680
        ), "unknown origin must retain the conservative epoch fallback");
        let (_, no_usable) = request(
            &app,
            "POST",
            "/v1/replay-preflight",
            json!({"algorithmId":"resistance_short","instruments":[instruments[0]],"fromUnix":0,"toUnix":60}),
        )
        .await;
        assert_eq!(no_usable["canRun"], false);
        assert_eq!(no_usable["results"][0]["status"], "no_usable_data");
        assert!(no_usable["results"][0]["coverage"].is_null());
        assert!(no_usable["results"][0]["error"].is_null());
        eprintln!("NATIVE_PREFLIGHT_ACCEPTED max_concurrency={observed} ordered_results=9 saved_nested_params=true full_coverage=true no_usable_data_blocks=true unavailable_blocks=true launch_snapshot_accepted=true");

        // Startup clears the admission-only fixture backlog before this batch is submitted.
        jobs = Some(setups_worker::start_replay_jobs(
            pool.clone(), format!("http://{address}"), "fixture-market-key".into(), workers, Duration::from_millis(10),
        ).await.unwrap());
        bulk_request["fromUnix"] = json!(BULK_START + (i64::from(warmup) + 1) * 60);
        bulk_request["toUnix"] = json!(market.execution_end + 1);
        let wait_for_batch = async |batch_id: i32, timeout: Duration| {
            tokio::time::timeout(timeout, async {
                loop {
                    let active: bool = sqlx::query_scalar("select exists(select 1 from replay_runs where batch_id=$1 and status in ('queued','running','cancel_requested'))")
                        .bind(batch_id).fetch_one(&pool).await.unwrap();
                    if !active { break; }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }).await.expect("bounded batch execution wait");
        };
        let started = std::time::Instant::now();
        let (status, execution_batch) = request(&app, "POST", "/v1/replay-runs", bulk_request.clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{execution_batch}");
        let execution_runs = execution_batch["runs"].as_array().unwrap();
        assert_eq!(execution_runs.len(), BULK_COUNT);
        let batch_id: i32 = sqlx::query_scalar("select batch_id from replay_runs where id=$1")
            .bind(execution_runs[0]["id"].as_i64().unwrap() as i32).fetch_one(&pool).await.unwrap();
        let batch_path = format!("/v1/replay-batches/{batch_id}");
        wait_for_batch(batch_id, Duration::from_secs(if full { 1200 } else if minutes > 60 { 480 } else { 90 })).await;
        let elapsed_ms = started.elapsed().as_millis();
        let outcomes: Vec<(String, Option<String>, i64)> = sqlx::query_as(
            "select status, error, count(*) from replay_runs where batch_id=$1 group by status, error order by count(*) desc limit 5",
        ).bind(batch_id).fetch_all(&pool).await.unwrap();
        assert_eq!(outcomes, [("done".into(), None, BULK_COUNT as i64)]);
        let complete: i64 = sqlx::query_scalar(
            "select count(*) from replay_runs r join replay_cache c on c.quality_source_run_id=r.id where r.batch_id=$1 and r.processed_minutes=$2 and r.warmup_minutes=$3 and not r.cache_hit and r.quality->>'status'=$4 and r.quality->>'evaluatedMinutes'=$5::text and r.quality->>'unavailableMinutes'=$6::text and r.quality->>'complete'='true' and r.quality=c.quality",
        ).bind(batch_id).bind(minutes).bind(warmup).bind(quality_status)
            .bind(evaluated.to_string()).bind(unavailable.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(complete, BULK_COUNT as i64);
        let chart_reads = market.chart_reads.load(Ordering::SeqCst);
        assert_eq!(chart_reads, BULK_COUNT * (minutes as usize).div_ceil(1_000));
        let (status, summary) = request(&app, "GET", &batch_path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        let run = &summary["run"];
        assert_eq!(run["status"], "done");
        assert_eq!(run["instrumentCount"], BULK_COUNT);
        assert_eq!(run["doneInstruments"], BULK_COUNT);
        for field in ["activeInstruments", "failedInstruments", "cancelledInstruments"] {
            assert_eq!(run[field], 0);
        }
        eprintln!("NATIVE_REPLAY_2938_BULK_DRAIN done={BULK_COUNT} workers={workers} minutes_per_run={minutes} warmup_per_run={warmup} evaluated_per_run={evaluated} chart_reads={chart_reads} quality={quality_status} submit_to_terminal_ms={elapsed_ms}");

        market.offline.store(true, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let (status, cached_batch) = request(&app, "POST", "/v1/replay-runs", bulk_request.clone()).await;
        assert_eq!(market.offline_requests.load(Ordering::SeqCst), 0);
        assert_eq!(status, StatusCode::ACCEPTED);
        let cached_runs = cached_batch["runs"].as_array().unwrap();
        assert_eq!(cached_runs.len(), BULK_COUNT);
        for (cached, original) in cached_runs.iter().zip(execution_runs) {
            assert_ne!(cached["id"], original["id"]);
            assert_eq!(cached["symbol"], original["symbol"]);
            assert_eq!(cached["cacheHit"], true);
        }
        let cached_batch_id: i32 = sqlx::query_scalar("select batch_id from replay_runs where id=$1")
            .bind(cached_runs[0]["id"].as_i64().unwrap() as i32).fetch_one(&pool).await.unwrap();
        assert_ne!(cached_batch_id, batch_id);
        wait_for_batch(cached_batch_id, Duration::from_secs(45)).await;
        let cache_elapsed_ms = started.elapsed().as_millis();
        let matches: (i64, i64) = sqlx::query_as(
            "select count(*), count(*) filter (where r.status='done' and r.cache_hit and r.error is null and original.batch_id=$2 and r.symbol=original.symbol and r.params=original.params and r.from_ts=original.from_ts and r.to_ts=original.to_ts and r.quality=original.quality and r.quality_computed_at=original.quality_computed_at and r.warmup_minutes=original.warmup_minutes and r.processed_minutes=original.processed_minutes and coalesce(r.setups,'[]')=coalesce(original.setups,'[]')) from replay_runs r left join replay_runs original on original.id=r.quality_source_run_id where r.batch_id=$1",
        ).bind(cached_batch_id).bind(batch_id).fetch_one(&pool).await.unwrap();
        assert_eq!(matches, (BULK_COUNT as i64, BULK_COUNT as i64));
        assert_eq!(market.offline_requests.load(Ordering::SeqCst), 0);
        eprintln!("NATIVE_REPLAY_2938_BULK_CACHE done={BULK_COUNT} cache_hits={BULK_COUNT} source_requests=0 original_results_match=true minutes_per_run={minutes} submit_to_terminal_ms={cache_elapsed_ms}");

        let original_id = execution_runs[0]["id"].as_i64().unwrap() as i32;
        let evicted = sqlx::query("delete from replay_cache where quality_source_run_id=$1")
            .bind(original_id).execute(&pool).await.unwrap();
        assert_eq!(evicted.rows_affected(), 1);
        let counts = || async {
            sqlx::query_as::<_, (i64, i64, i64)>(
                "select (select count(*) from replay_batches), (select count(*) from replay_runs), (select count(*) from replay_cache)",
            ).fetch_one(&pool).await.unwrap()
        };
        let before = counts().await;
        let (status, denied) = request(&app, "POST", "/v1/replay-runs", bulk_request.clone()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{denied}");
        assert_eq!(denied["error"], "native_source_unavailable");
        assert_eq!(market.offline_requests.load(Ordering::SeqCst), 1);
        assert_eq!(counts().await, before, "failed admission must not create partial work");

        market.offline.store(false, Ordering::SeqCst);
        let (status, mixed) = request(&app, "POST", "/v1/replay-runs", bulk_request).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let mixed_runs = mixed["runs"].as_array().unwrap();
        assert_eq!(mixed_runs.len(), BULK_COUNT);
        let recomputed_id = mixed_runs[0]["id"].as_i64().unwrap() as i32;
        let mixed_batch_id: i32 = sqlx::query_scalar("select batch_id from replay_runs where id=$1")
            .bind(recomputed_id).fetch_one(&pool).await.unwrap();
        wait_for_batch(mixed_batch_id, Duration::from_secs(45)).await;
        let completed: (i64, i64, i64) = sqlx::query_as(
            "select count(*), count(*) filter (where r.status='done' and r.cache_hit and r.error is null and original.batch_id=$2 and r.symbol=original.symbol and r.quality=original.quality), count(*) filter (where r.id=$3 and r.symbol='BULK0' and r.status='done' and not r.cache_hit and r.error is null and r.processed_minutes=$4 and r.quality_source_run_id=r.id and exists(select 1 from replay_cache c where c.quality_source_run_id=r.id and c.quality=r.quality)) from replay_runs r left join replay_runs original on original.id=r.quality_source_run_id where r.batch_id=$1",
        ).bind(mixed_batch_id).bind(batch_id).bind(recomputed_id).bind(minutes).fetch_one(&pool).await.unwrap();
        assert_eq!(completed, (BULK_COUNT as i64, BULK_COUNT as i64 - 1, 1));
        let extra_reads = market.chart_reads.load(Ordering::SeqCst) - chart_reads;
        assert_eq!(extra_reads, (minutes as usize).div_ceil(1_000));
        assert_eq!(counts().await, (before.0 + 1, before.1 + BULK_COUNT as i64, before.2 + 1));
        eprintln!("NATIVE_REPLAY_2938_BULK_CACHE_MISS offline_status=503 offline_requests=1 offline_writes=0 recovered_done={BULK_COUNT} cache_hits={} recomputed=1 chart_reads={extra_reads} minutes_per_run={minutes}", BULK_COUNT - 1);

        // Model the database left behind by an interrupted process, without racing a live worker.
        jobs.take().unwrap().stop().await;
        settings_set(&pool, "replay", &json!({"paused":true})).await.unwrap();
        let interrupted = resistance::reserve(
            &pool, &bulk_instruments[..3], &starts[..3], bulk_from + 60, BULK_TO, &bulk_params,
            &ReplayAdmissionLimits::default(), setups_db::admission::ReserveStatus::Queued,
        ).await.unwrap();
        let partial = json!({"source":{"canonicalStart":BULK_START},"evaluatedMinutes":0,"unavailableMinutes":0,"complete":false});
        for expected in &interrupted[..2] {
            let Some(resistance::Claimed::Native(run)) = resistance::claim(&pool, 2).await.unwrap() else {
                panic!("expected a claimed native fixture run");
            };
            assert_eq!(run.id, expected.id);
            assert!(resistance::save_page(&pool, &run, &[], &partial, 12_000, 12_000, &[]).await.unwrap());
        }
        let (status, cancellation) = request(&app, "POST", &format!("/v1/replay-runs/{}/cancel", interrupted[1].id), Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cancellation["run"]["status"], "cancel_requested");
        let durable = async |id: i64| {
            let (status, detail) = request(&app, "GET", &format!("/v1/replay-runs/{id}"), Value::Null).await;
            assert_eq!(status, StatusCode::OK);
            detail["run"].clone()
        };
        let mut snapshots = Vec::new();
        for (run, status) in interrupted.iter().zip(["running", "cancel_requested", "queued"]) {
            let snapshot = durable(run.id).await;
            assert_eq!(snapshot["status"], status);
            assert_eq!(snapshot["cacheHit"], false);
            snapshots.push(snapshot);
        }
        let before_start = counts().await;
        market.offline.store(true, Ordering::SeqCst);
        let offline_before = market.offline_requests.load(Ordering::SeqCst);
        jobs = Some(setups_worker::start_replay_jobs(
            pool.clone(), format!("http://{address}"), "fixture-market-key".into(), 1, Duration::from_millis(10),
        ).await.unwrap());
        for (index, (run, mut expected)) in interrupted.iter().zip(snapshots).enumerate() {
            expected["status"] = json!(if index == 0 { "failed" } else { "cancelled" });
            if index == 0 {
                expected["error"] = json!("interrupted by application restart");
            }
            assert_eq!(durable(run.id).await, expected);
        }
        assert_eq!(counts().await, before_start);
        assert_eq!(market.offline_requests.load(Ordering::SeqCst), offline_before);
        eprintln!("NATIVE_REPLAY_2938_STARTUP running=failed cancel_requested=cancelled queued=cancelled preserved_minutes=12000 source_requests=0 no_new_cache=true");
    })
    .catch_unwind()
    .await;
    if let Some(jobs) = jobs {
        jobs.stop().await;
    }
    server.abort();
    let _ = server.await;
    pool.close().await;
    let cleanup = sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await;
    if let Err(panic) = result {
        if let Err(error) = cleanup {
            eprintln!("fixture cleanup failed: {error}");
        }
        std::panic::resume_unwind(panic);
    }
    cleanup.unwrap();
}
