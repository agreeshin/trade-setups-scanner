//! Opt-in end-to-end replay, real disposable DB + bounded saved-only HTTP source.
use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::FutureExt;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use setups_api::{
    SessionAuth,
    replay::{ReplayState, replay_router},
};
use setups_db::{admission::ReplayAdmissionLimits, runs::resistance};
use sqlx::{
    Connection, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use tower::ServiceExt;

const END: i64 = 70_000 * 60;
const FROM: i64 = END - 600;
const KEY: &str = "native-replay-test-key";
#[derive(Default)]
struct Market {
    calls: AtomicUsize,
    mode: AtomicUsize,
    reads: AtomicUsize,
    first: Mutex<Option<i64>>,
    block: AtomicBool,
    reached: Notify,
    release: Notify,
}
fn candle(open: i64) -> Value {
    json!({"instrumentId":7,"source":"saved-fixture","openTimeUnix":open,"open":"100.00000001","high":if open==60 {"200.00000002"}else{"100.00000001"},"low":"100.00000001","close":"100.00000001","volume":"1","quoteTurnover":"100"})
}
fn offline(m: &Market) -> bool {
    m.calls.fetch_add(1, Ordering::SeqCst);
    m.mode.load(Ordering::SeqCst) == 1
}
async fn catalog(State(m): State<Arc<Market>>) -> Response {
    if offline(&m) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    Json(json!({"instruments":[{"id":7,"exchange":"bybit","category":"linear","symbol":"TEST","status":"Trading"}]})).into_response()
}
async fn candles(
    State(m): State<Arc<Market>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if offline(&m) {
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
    if m.block.swap(false, Ordering::SeqCst) {
        m.reached.notify_one();
        m.release.notified().await;
    }
    let begin = from.max(after.map_or(from, |t| t + 60)).max(0);
    let values: Vec<_> = (begin..to.min(END))
        .step_by(60)
        .take(limit)
        .map(candle)
        .collect();
    let last = values.last().and_then(|v| v["openTimeUnix"].as_i64());
    let next = last.filter(|last| last + 60 < to.min(END));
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
        Some(0)
    };
    Json(json!({"checkedAt":"2026-12-04T00:00:00Z","instruments":[{"instrumentId":7,"status":"known","earliestStoredOpenTimeUnix":earliest,
        "latestStoredOpenTimeUnix":END-60,"contiguousThroughOpenTimeUnix":from,"candles":[candle(from)],"missingRanges":[],
        "readGuard":{"status":if unknown {"unknown"}else{"valid"},"token":{"epoch":"native-fixture","revision":"1"}}}]})).into_response()
}
async fn coverage(
    State(m): State<Arc<Market>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if offline(&m) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let from = q["fromUnix"].parse::<i64>().unwrap();
    let to = q["toUnix"].parse::<i64>().unwrap();
    let split = q["splitUnix"].parse::<i64>().unwrap();
    Json(json!({"instrumentId":7,"fromUnix":from,"toUnix":to,"splitUnix":split,"expectedMinutes":(to-from)/60,"presentMinutes":(to-from)/60,
        "missingMinutes":0,"verifiedMinutes":0,"warmupExpectedMinutes":(split-from)/60,"warmupPresentMinutes":(split-from)/60,
        "signalExpectedMinutes":(to-split)/60,"signalPresentMinutes":(to-split)/60,"gapCount":0,"gaps":[],"offset":0,"limit":50,"checkedAt":"2026-12-04T00:00:00Z"})).into_response()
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

#[tokio::test]
#[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
async fn native_replay_api_queue_full_prefix_cache_legacy_and_no_notifications() {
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
    let market = Arc::new(Market::default());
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
    let app = replay_router(Arc::new(ReplayState {
        pool: pool.clone(),
        auth: Arc::new(SessionAuth::new(&[KEY.into()])),
        market_url: base.clone(),
        market_key: "fixture-market-key".into(),
        limits: ReplayAdmissionLimits::default(),
    }));
    let jobs = setups_worker::start_replay_jobs(
        pool.clone(),
        base,
        "fixture-market-key".into(),
        1,
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    let result=std::panic::AssertUnwindSafe(async {
        let (status,preflight)=request(&app,"POST","/v1/replay-preflight",native(FROM,true)).await;
        assert_eq!(status,StatusCode::OK,"{preflight}");assert_eq!(preflight["instruments"][0]["coverage"]["canonicalStart"],0);
        market.block.store(true,Ordering::SeqCst);
        let (status,created)=request(&app,"POST","/v1/replay-runs",native(FROM,true)).await;
        assert_eq!(status,StatusCode::ACCEPTED,"{created}");let id=created["runs"][0]["id"].as_i64().unwrap();
        tokio::time::timeout(Duration::from_secs(10),market.reached.notified()).await.unwrap();
        assert_eq!(*market.first.lock().unwrap(),Some(0),"must not substitute the last 65536 minutes");
        let legacy=json!({"instruments":[{"exchange":"bybit","category":"linear","symbol":"TEST"}],"fromUnix":FROM,"toUnix":END+1,"algorithmId":setups_domain::SPIKE_ALGORITHM_ID,"async":true});
        let (status,legacy_created)=request(&app,"POST","/v1/replay-runs",legacy).await;
        assert_eq!(status,StatusCode::ACCEPTED,"legacy admission must account native rows without decoding them as legacy: {legacy_created}");
        let legacy_id=legacy_created["runs"][0]["id"].as_i64().unwrap();
        let queued:String=sqlx::query_scalar("select status from replay_runs where id=$1").bind(legacy_id as i32).fetch_one(&pool).await.unwrap();assert_eq!(queued,"queued");
        let (_,cancel_queued)=request(&app,"POST","/v1/replay-runs",native(FROM-120,true)).await;let cancelled_id=cancel_queued["runs"][0]["id"].as_i64().unwrap();
        let (status,cancelled)=request(&app,"POST",&format!("/v1/replay-runs/{cancelled_id}/cancel"),Value::Null).await;assert_eq!(status,StatusCode::OK,"{cancelled}");assert_eq!(cancelled["run"]["status"],"cancelled");
        market.release.notify_one();
        assert_eq!(terminal(&pool,id).await,"done","{:?}",setups_db::runs::get_run_full(&pool,id).await.unwrap());
        assert_eq!(terminal(&pool,legacy_id).await,"done");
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
        let (_,cached_preflight)=request(&app,"POST","/v1/replay-preflight",native(FROM,true)).await;assert_eq!(cached_preflight["instruments"][0]["status"],"cached");assert_eq!(market.calls.load(Ordering::SeqCst),calls,"cache hit must not read catalog/source/coverage");
        market.mode.store(2,Ordering::SeqCst);
        let (_,changed)=request(&app,"POST","/v1/replay-runs",native(FROM-60,true)).await;let changed_id=changed["runs"][0]["id"].as_i64().unwrap();assert_eq!(terminal(&pool,changed_id).await,"failed");
        let bad_cache:i64=sqlx::query_scalar("select count(*) from replay_cache where algorithm_id='resistance_short' and from_ts=to_timestamp($1)").bind((FROM-60) as f64).fetch_one(&pool).await.unwrap();assert_eq!(bad_cache,0);
        market.mode.store(0,Ordering::SeqCst);market.block.store(true,Ordering::SeqCst);
        let (_,running)=request(&app,"POST","/v1/replay-runs",native(FROM-180,true)).await;let running_id=running["runs"][0]["id"].as_i64().unwrap();tokio::time::timeout(Duration::from_secs(10),market.reached.notified()).await.unwrap();
        let (status,cancelled)=request(&app,"POST",&format!("/v1/replay-runs/{running_id}/cancel"),Value::Null).await;assert_eq!(status,StatusCode::OK,"{cancelled}");assert_eq!(cancelled["run"]["status"],"cancel_requested");market.release.notify_one();assert_eq!(terminal(&pool,running_id).await,"cancelled");
        market.mode.store(3,Ordering::SeqCst);
        let (_,missing)=request(&app,"POST","/v1/replay-runs",native(FROM-240,true)).await;let missing_id=missing["runs"][0]["id"].as_i64().unwrap();assert_eq!(terminal(&pool,missing_id).await,"failed");
        assert!(setups_db::runs::get_run_full(&pool,missing_id).await.unwrap().unwrap().error.unwrap().contains("native_source_canonical_start_unavailable"));
        let invalid_cache:i64=sqlx::query_scalar("select count(*) from replay_cache where algorithm_id='resistance_short' and from_ts in (to_timestamp($1),to_timestamp($2),to_timestamp($3))").bind((FROM-120) as f64).bind((FROM-180) as f64).bind((FROM-240) as f64).fetch_one(&pool).await.unwrap();assert_eq!(invalid_cache,0);
        let native_params: setups_domain::ResistanceShortParams=serde_json::from_value(created["runs"][0]["params"].clone()).unwrap();let instrument=setups_db::admission::AdmissionInstrument {exchange:"bybit".into(),category:"linear".into(),symbol:"TEST".into()};
        assert!(resistance::cache_key(&instrument,FROM,END+1,&native_params).starts_with("resistance_short@"));
        eprintln!("NATIVE_REPLAY_ACCEPTED canonical_minutes=70000 setups={} queued_cancel=true running_cancel=true missing_origin_failed=true paged_metadata_no_archive=true source_changed_failed=true offline_cache_no_reads=true legacy_queue_done=true historical_notifications=0",page["total"]);
    }).catch_unwind().await;
    market.release.notify_waiters();
    jobs.stop().await;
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
