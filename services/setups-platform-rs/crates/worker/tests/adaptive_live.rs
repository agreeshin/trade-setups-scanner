//! Isolated PostgreSQL + local HTTP source; no production or external delivery.
use axum::{
    Json, Router,
    extract::{Query, State},
    routing::{get,post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use setups_db::{continuous, settings_set};
use setups_domain::{AlgorithmParams, SpikeParams};
use setups_optimizer::{ContinuousReplay, StudyRequest, continuous_bootstrap};
use setups_worker::adaptive::{
    AdaptiveCheckpoint, AdaptiveFence, AdaptiveInstrument, AdaptiveStore, PgAdaptiveStore,
    adaptive_live_tick, AdaptiveLiveRuntime, AdaptiveRuntimeLimits,
};
use sqlx::{
    Connection, PgConnection, PgPool, Row,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{
    str::FromStr,
    sync::{Arc, Mutex, atomic::AtomicBool},
};

struct Database {
    pool: PgPool,
    admin: PgConnection,
    name: String,
}
impl Database {
    async fn new(label: &str) -> Option<Self> {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; isolated worker test skipped");
            return None;
        };
        let options = PgConnectOptions::from_str(&url).unwrap();
        assert!(
            options.get_database().unwrap_or("").ends_with("_test"),
            "test database must use _test suffix"
        );
        let name = format!("adaptive_worker_{label}_{}_test", std::process::id());
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect_with(options.database(&name))
            .await
            .unwrap();
        // The legacy baseline is a pg_dump script with psql-only \restrict
        // metadata, not raw SQL. Bootstrap this isolated fixture from the same
        // canonical dump without those client directives, then exercise the
        // actual additive migration runner. Production migration code is not
        // changed by this worker-owned test fixture.
        let baseline = include_str!("../../db/migrations/0010_baseline.sql")
            .lines()
            .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut connection = pool.acquire().await.unwrap();
        sqlx::raw_sql(&baseline)
            .execute(&mut *connection)
            .await
            .unwrap();
        sqlx::raw_sql("set search_path=public; create table kysely_migration(name varchar(255) primary key, timestamp varchar(255) not null); insert into kysely_migration values('0010_baseline.sql','fixture');")
            .execute(&mut *connection).await.unwrap();
        drop(connection);
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        Some(Self { pool, admin, name })
    }
    async fn close(mut self) {
        self.pool.close().await;
        // Only this fixture's fresh *_test database; pool close can race the
        // server observing the last TCP disconnect by a few milliseconds.
        sqlx::query(&format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .execute(&mut self.admin)
            .await
            .unwrap();
    }
}

fn params() -> AlgorithmParams {
    AlgorithmParams::Spike(SpikeParams {
        baseline_long_days: 1,
        baseline_short_days: 1,
        window_minutes: 1,
        price_growth_pct: "0".into(),
        volume_multiplier: "0.5".into(),
        cooldown_minutes: 1,
        ..SpikeParams::default()
    })
}

pub fn profile(now: i64) -> (Value, Value) {profile_with_gap(now,None)}
fn profile_with_gap(now:i64,gap:Option<i64>)->(Value,Value) {
    let params = params();
    let params = serde_json::to_value(params).unwrap();
    let end = now - 600;
    let next = end - 60;
    let instruments = json!([
        {"exchange":"bybit","category":"linear","symbol":"BTCUSDT"},
        {"exchange":"bybit","category":"linear","symbol":"DELISTUSDT"},
    ]);
    let spec = json!({"algorithmId":"price_volume_spike","algorithmVersion":"1.1.1",
        "algorithmParams":params,"analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":3,"priceChangePct":1000},
        "instruments":instruments,"fromUnix":end-86400,"toUnix":end,"direction":"short","seed":42,"minSetupsPerDay":0});
    let provenance = json!({"optimizerVersion":setups_optimizer::CONTINUOUS_OPTIMIZER_VERSION,"seed":42,"snapshotHash":"frozen-worker-fixture","capturedAt":"2026-11-12T00:00:00Z"});
    let raw = json!({"algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","openTimeUnix":next-60,"closeTimeUnix":next,"closePrice":"100","params":params});
    let replay:ContinuousReplay=serde_json::from_value(json!({
        "fromUnix":end-86400,"toUnix":end,"context":{"observationCutoff":end},"params":params,"provenance":provenance,
        "instruments":instruments.as_array().unwrap().iter().map(|instrument|json!({"instrument":instrument,"setups":[raw],"previousRawCloseUnix":null,"lastRawCloseUnix":next,"evaluatedMinutes":1,"warmupMinutes":1440})).collect::<Vec<_>>(),
    })).unwrap();
    let request: StudyRequest = serde_json::from_value(spec.clone()).unwrap();
    let mut bootstrap = continuous_bootstrap(&request, &replay).unwrap();
    // Canonical digest of this fixture's immutable ORIGINAL detector input,
    // which is exactly the saved sequence served by `candles` below.
    let frozen_bars:Vec<_>=(bootstrap.detector_warmup_from_unix..bootstrap.next_open_unix)
        .step_by(60).filter(|open|Some(*open)!=gap).map(|open_time_unix|setups_domain::DetectorBar {open_time_unix,close:"100".into(),quote_turnover:"1".into()}).collect();
    let digest=setups_optimizer::detector_prefix_fingerprint(&frozen_bars,bootstrap.detector_warmup_from_unix,bootstrap.next_open_unix).unwrap();
    bootstrap.frozen_prefix=Some(setups_optimizer::ContinuousFrozenPrefix {
        version:1,from_open_unix:bootstrap.detector_warmup_from_unix,to_open_unix:bootstrap.next_open_unix,
        instruments:bootstrap.instruments.iter().map(|entry|setups_optimizer::ContinuousInstrumentPrefix {
            instrument:entry.instrument.clone(),bar_count:digest.bar_count,sha256:digest.sha256.clone(),
        }).collect(),
    });
    let recommendation = json!({"direction":"short","tpPct":14,"slPct":4,"rawR":0.32,"meanR":0.21,"robustScore":0.29,
        "timeShiftMinutes":3,"priceChangePct":1000,"clusterEnabled":false,"clusterGapMinutes":null,
        "provenance":{"algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","optimizerVersion":setups_optimizer::CONTINUOUS_OPTIMIZER_VERSION,"seed":42,
        "snapshotHash":"frozen-worker-fixture","capturedAt":"2026-11-12T00:00:00Z","fromUnix":end-86400,"toUnix":end,"observationCutoff":end}});
    let result = json!({"meanExpectancy":0.21,"best":{"params":params,"analytics":{"clusterEnabled":false,"clusterGapMinutes":null,"timeShiftMinutes":3,"priceChangePct":1000}},
        "selectedCell":{"tpPct":14,"slPct":4,"rawR":0.32,"meanR":0.21,"robustScore":0.29},"recommendation":recommendation,"bootstrap":bootstrap});
    (spec, result)
}

async fn configure(pool: &PgPool) {
    continuous::profiles::set_permission(pool,"admin","price_volume_spike",true).await.unwrap();
    continuous::configure(
        pool,
        "admin",
        "price_volume_spike",
        &json!({"adaptiveEnabled":true}),
        &[0.0, 1.0],
    )
    .await
    .unwrap();
    continuous::start(pool, "admin", "price_volume_spike")
        .await
        .unwrap();
    settings_set(pool, "live", &json!({"enabled":true}))
        .await
        .unwrap();
    settings_set(pool, "notifications", &json!({"maxAgeSeconds":60}))
        .await
        .unwrap();
    settings_set(
        pool,
        "algorithm:price_volume_spike",
        &json!({"enabled":false,"externalName":"Saved <plain> name"}),
    )
    .await
    .unwrap();
}

// Test-only accepted generation fixture. All production persistence goes through
// backend exports, not worker-owned SQL or a shadow schema.
async fn activate(pool: &PgPool, slot_id: i64, spec: &Value, result: &Value) {
    let study:i64=sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,origin) values('price_volume_spike','completed',$1,'{}','continuous') returning id")
        .bind(spec).fetch_one(pool).await.unwrap();
    let generation:i64=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,phase,spec,execution_started_at,observation_cutoff,study_id,result,accepted) values('admin','price_volume_spike',$1,(select config_revision from continuous_processes where owner_id='admin' and algorithm_id='price_volume_spike'),1,'completed','completed',$2,now(),$3,$4,$5,true) returning id")
        .bind(slot_id).bind(spec).bind(spec["toUnix"].as_i64().unwrap()).bind(study).bind(result).fetch_one(pool).await.unwrap();
    sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,accepted_generation_id) select id,owner_id,algorithm_id,min_setups_per_day,$2 from continuous_slots where id=$1 on conflict(id) do update set accepted_generation_id=excluded.accepted_generation_id")
        .bind(slot_id).bind(generation).execute(pool).await.unwrap();
    sqlx::query("update continuous_slots set active_generation_id=$2,study_id=$3,mean_expectancy=0.21,selected_cell=$4,status='active' where id=$1")
        .bind(slot_id).bind(generation).bind(study).bind(&result["selectedCell"]).execute(pool).await.unwrap();
    // Explicit operational fixture metadata. Production derives and persists
    // this independently at live claim; tests choose a matching reference
    // origin here so existing incremental/restart parity remains comparable.
    let anchor=spec["toUnix"].as_i64().unwrap();
    let initialization=json!({"version":1,"anchorCloseUnix":anchor,
        "detectorFromOpenUnix":result["bootstrap"]["detectorWarmupFromUnix"],"emitFromCloseUnix":anchor+60});
    let readiness:Vec<_>=spec["instruments"].as_array().unwrap().iter().map(|instrument|json!({
        "instrumentKey":format!("{}/{}/{}",instrument["exchange"].as_str().unwrap(),instrument["category"].as_str().unwrap(),instrument["symbol"].as_str().unwrap()),
        "status":if instrument["symbol"]=="DELISTUSDT" {"waiting"}else{"ready"},
        "reason":if instrument["symbol"]=="DELISTUSDT" {json!("not_listed")}else{Value::Null},"publicationFloorCloseUnix":anchor})).collect();
    sqlx::query("update continuous_generations set live_initialization=$2,live_readiness=$3,live_init_status='active' where id=$1")
        .bind(generation).bind(initialization).bind(json!(readiness)).execute(pool).await.unwrap();
}

fn scoped_profile(now:i64,symbols:&[&str])->(Value,Value) {
    let (mut spec,mut result)=profile(now);
    let scope:Vec<_>=symbols.iter().map(|symbol|json!({"exchange":"bybit","category":"linear","symbol":symbol})).collect();
    spec["instruments"]=json!(scope);
    let seed=result["bootstrap"]["instruments"][0].clone();
    let prefix=result["bootstrap"]["frozenPrefix"]["instruments"][0].clone();
    result["bootstrap"]["instruments"]=json!(scope.iter().map(|instrument| {let mut seed=seed.clone();seed["instrument"]=instrument.clone();seed}).collect::<Vec<_>>());
    result["bootstrap"]["frozenPrefix"]["instruments"]=json!(scope.iter().map(|instrument| {let mut prefix=prefix.clone();prefix["instrument"]=instrument.clone();prefix}).collect::<Vec<_>>());
    (spec,result)
}
async fn stage(pool:&PgPool,slot:i64,spec:&Value,result:&Value)->i64 {
    let study:i64=sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,origin) values('price_volume_spike','completed',$1,'{}','continuous') returning id")
        .bind(spec).fetch_one(pool).await.unwrap();
    let generation:i64=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,phase,spec,execution_started_at,observation_cutoff,study_id,result,accepted) values('admin','price_volume_spike',$1,(select config_revision from continuous_processes where owner_id='admin' and algorithm_id='price_volume_spike'),1,'completed','completed',$2,now(),$3,$4,$5,true) returning id")
        .bind(slot).bind(spec).bind(spec["toUnix"].as_i64().unwrap()).bind(study).bind(result).fetch_one(pool).await.unwrap();
    sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,'admin',$2)")
        .bind(generation).bind(slot).execute(pool).await.unwrap();
    continuous::profiles::accept_handoffs(pool,"admin").await.unwrap();generation
}

async fn stop_profile(pool:&PgPool,slot:&continuous::ActiveAdaptiveSlot,key:&str) {
    let request=continuous::profiles::ProfileCommand{expected_revision:slot.config_revision,expected_generation_id:slot.generation_id,request_id:key.into()};
    assert!(matches!(continuous::profiles::command(pool,"admin",slot.slot_id,false,&request).await.unwrap(),continuous::profiles::CommandOutcome::Applied(_)));
}

#[derive(Clone)]
struct Market {
    now: i64,
    reads: Arc<Mutex<Vec<i64>>>,
    journal:Arc<Mutex<Journal>>,
}
#[derive(Default)]
struct Journal {
    revision:i64,
    floor:i64,
    available_through:Option<i64>,
    gaps:std::collections::BTreeSet<i64>,
    quiet:std::collections::BTreeSet<i64>,
    events:Vec<(i64,i64)>,
    omit_guard:bool,
    missing_evidence:bool,
    repair_during_history:Option<i64>,
    arrival_before_guard:Option<(usize,i64)>,
    guard_requests:Vec<Value>,
    starts:std::collections::BTreeMap<i64,i64>,
    ends:std::collections::BTreeMap<i64,i64>,
    history_error:bool,
    // A truthful smaller source page keeps one instrument unresolved across
    // turns while another has already joined canonical shared history.
    history_page_limits:std::collections::BTreeMap<i64,usize>,
    cold_arrival: Option<(i64, Option<std::time::Instant>)>,
    full_pages: usize,
}
impl Journal {
    fn repair(&mut self,open:i64) {
        self.gaps.remove(&open);self.revision+=1;self.events.push((self.revision,open));
    }
}
impl Market {
    fn new(now:i64)->Self {Self {now,reads:Arc::default(),journal:Arc::default()}}
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CandleQuery {
    instrument_id: i64,
    from_unix: i64,
    to_unix: i64,
    after_unix: Option<i64>,
    limit: Option<usize>,
}
async fn candles(State(state): State<Market>, Query(query): Query<CandleQuery>) -> Result<Json<Value>,axum::http::StatusCode> {
    state.reads.lock().unwrap().push(query.instrument_id);
    let mut journal=state.journal.lock().unwrap();
    if journal.history_error {return Err(axum::http::StatusCode::GATEWAY_TIMEOUT);}
    if query.instrument_id >= 4 && let Some((close, None)) = journal.cold_arrival {
        journal.available_through = Some(close);
        journal.cold_arrival = Some((close, Some(std::time::Instant::now())));
    }
    let start=query.from_unix.max(state.now-3*86400).max(journal.starts.get(&query.instrument_id).copied().unwrap_or(0));
    let end=query.to_unix.min(journal.ends.get(&query.instrument_id).copied().unwrap_or(journal.available_through.unwrap_or(state.now)));
    let limit=query.limit.unwrap_or(256).min(journal.history_page_limits.get(&query.instrument_id).copied().unwrap_or(usize::MAX));
    let mut candles:Vec<_>=(start..end).step_by(60).filter(|time|query.after_unix.is_none_or(|after|*time>after) && !journal.gaps.contains(time))
        .take(limit+1).map(|time|json!({"openTimeUnix":time,"open":"100","high":"100","low":"100","close":"100","volume":"1","quoteTurnover":if journal.quiet.contains(&time){"0"}else{"1"}})).collect();
    let more = candles.len() > limit;
    if more {
        candles.pop();
    }
    let next = more.then(|| candles.last().unwrap()["openTimeUnix"].as_i64().unwrap());
    if candles.len() == 5000 { journal.full_pages += 1; }
    // The legacy page is an earlier snapshot; mutate canonical history before
    // its post-read guard response to reproduce a warmup epoch race exactly.
    if let Some(open)=journal.repair_during_history.take() {journal.repair(open);}
    Ok(Json(json!({"candles":candles,"nextCursorUnix":next})))
}
async fn tail(State(state):State<Market>,Json(request):Json<Value>)->Json<Value> {
    let from=request["fromUnix"].as_i64().unwrap();let to=request["toUnix"].as_i64().unwrap();
    let guards:Vec<setups_mdclient::TailReadGuardQuery>=serde_json::from_value(request.get("readGuards").cloned().unwrap_or(json!([]))).unwrap();
    let mut journal=state.journal.lock().unwrap();
    if let Some((ordinal,open))=journal.arrival_before_guard
        && journal.guard_requests.len()+1==ordinal {
        journal.arrival_before_guard=None;journal.available_through=Some(open+60);journal.repair(open);
    }
    if journal.guard_requests.len()==128 {journal.guard_requests.remove(0);}
    journal.guard_requests.push(request.clone());
    let instruments:Vec<_>=request["instrumentIds"].as_array().unwrap().iter().map(|id| {
        let id=id.as_i64().unwrap();let mut missing=Vec::new();let mut cursor=from;let mut contiguous=None;
        let start=journal.starts.get(&id).copied().unwrap_or(state.now-3*86400);
        let end=journal.ends.get(&id).copied().unwrap_or(journal.available_through.unwrap_or(state.now));
        let candles:Vec<_>=(from.max(start)..to.min(end)).step_by(60).filter(|open|!journal.gaps.contains(open)).map(|open| {
            if cursor<open {missing.push(json!({"fromUnix":cursor,"toUnix":open}));}
            if missing.is_empty() {contiguous=Some(open);}
            cursor=open+60;
            json!({"instrumentId":id,"openTimeUnix":open,"open":"100","high":"100","low":"100","close":"100","volume":"1","quoteTurnover":if journal.quiet.contains(&open){"0"}else{"1"}})
        }).collect();
        if cursor<to {missing.push(json!({"fromUnix":cursor,"toUnix":to}));}
        let mut result=json!({"instrumentId":id,"status":"known","latestStoredOpenTimeUnix":(start<end).then_some(end-60),
            "contiguousThroughOpenTimeUnix":contiguous,"candles":candles,"missingRanges":missing});
        if !journal.omit_guard && let Some(guard)=guards.iter().find(|guard|guard.instrument_id==id) {
            let token=json!({"epoch":"worker-market-fixture","revision":journal.revision.to_string()});
            let status=if journal.missing_evidence {"unknown"} else if let Some(previous)=&guard.previous {
                let previous_revision=previous.revision.parse::<i64>().unwrap();
                if previous.epoch!="worker-market-fixture" || previous_revision<journal.floor || previous_revision>journal.revision {"unknown"}
                else if journal.events.iter().any(|(revision,open)|*revision>previous_revision && *open>=guard.from_unix && *open<guard.to_unix) {"invalid"}
                else {"valid"}
            } else {"valid"};
            result["readGuard"]=json!({"status":status,"token":if journal.missing_evidence {Value::Null}else{token}});
        }
        result
    }).collect();
    Json(json!({"checkedAt":chrono::Utc::now().to_rfc3339(),"instruments":instruments}))
}
async fn spawn_market(state:Market)->(String,tokio::task::JoinHandle<()>) {
    spawn_market_with_routes(state, Router::new()).await
}
async fn spawn_market_with_routes(state:Market, routes:Router<Market>)->(String,tokio::task::JoinHandle<()>) {
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url=format!("http://{}",listener.local_addr().unwrap());
    let app=routes.route("/v1/instruments",get(catalog)).route("/v1/candles",get(candles))
        .route("/v1/candles/tail-batch",post(tail)).with_state(state);
    let server=tokio::spawn(async move {axum::serve(listener,app).await.unwrap();});
    (url,server)
}
async fn catalog() -> Json<Value> {
    let mut instruments=vec![
        json!({"id":1,"exchange":"bybit","category":"linear","symbol":"BTCUSDT","status":"active"}),
        json!({"id":2,"exchange":"bybit","category":"linear","symbol":"DELISTUSDT","status":"inactive"}),
        json!({"id":3,"exchange":"bybit","category":"linear","symbol":"NOTINSTUDYUSDT","status":"active"}),
    ];
    instruments.extend((4..=47).map(|id|json!({"id":id,"exchange":"bybit","category":"linear","symbol":format!("EXTRA{id}USDT"),"status":"active"})));
    Json(json!({"instruments":instruments}))
}

#[tokio::test]
async fn actual_tick_uses_live_initialization_listing_intersection_and_independent_live_permission() {
    let Some(db) = Database::new("runtime").await else {
        return;
    };
    configure(&db.pool).await;
    let original_name = "策".repeat(120);
    assert_eq!(original_name.chars().count(), 120);
    assert_eq!(original_name.len(), 360);
    settings_set(
        &db.pool,
        "algorithm:price_volume_spike",
        &json!({"enabled":false,"externalName":original_name}),
    )
    .await
    .unwrap();
    let now = chrono::Utc::now().timestamp().div_euclid(60) * 60;
    let (spec, result) = profile(now);
    let ids: Vec<i64> = sqlx::query_scalar("select id from continuous_slots order by id")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    activate(&db.pool, ids[0], &spec, &result).await;
    let state = Market::new(now);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/v1/instruments", get(catalog))
        .route("/v1/candles", get(candles))
        .route("/v1/candles/tail-batch", post(tail))
        .with_state(state.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let mut last = 0;
    adaptive_live_tick(
        &db.pool,
        &url,
        "fixture",
        &AtomicBool::new(false),
        &mut last,
    )
    .await
    .unwrap();
    let rows=sqlx::query("select recommendation,external_name,extract(epoch from close_time)::bigint raw_close from live_setups order by close_time").fetch_all(&db.pool).await.unwrap();
    assert_eq!(
        rows.len(),
        10,
        "raw events after cutoff publish immediately, not three minutes later or after a future-price gate"
    );
    for row in &rows {
        let recommendation: Value = row.get("recommendation");
        let close: i64 = row.get("raw_close");
        assert_eq!(recommendation["rawSignalAt"], close);
        assert_eq!(recommendation["recommendedEntryAt"], close + 180);
        assert_eq!(recommendation["externalName"], original_name);
        assert!(serde_json::to_vec(&recommendation).unwrap().len() <= 16 * 1024);
        assert_eq!(recommendation["priceChangePct"].as_f64(), Some(1000.0));
        assert_eq!(recommendation["rawR"], 0.32);
        assert_eq!(
            recommendation["provenance"]["snapshotHash"],
            "frozen-worker-fixture"
        );
        assert_eq!(row.get::<String, _>("external_name"), original_name);
    }
    assert!(state.reads.lock().unwrap().iter().all(|id| *id == 1));
    let checkpoint = continuous::get_adaptive_checkpoint(&db.pool, ids[0], "bybit/linear/BTCUSDT")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.state["nextOpenUnix"], now);
    let before: Vec<Value> = rows.iter().map(|row| row.get("recommendation")).collect();
    let renamed_name = "\u{10400}".repeat(120);
    assert_eq!(renamed_name.chars().count(), 120);
    assert_eq!(renamed_name.len(), 480);
    settings_set(
        &db.pool,
        "algorithm:price_volume_spike",
        &json!({"enabled":false,"externalName":renamed_name}),
    )
    .await
    .unwrap();
    activate(&db.pool, ids[0], &spec, &result).await;
    last = 0;
    adaptive_live_tick(
        &db.pool,
        &url,
        "fixture",
        &AtomicBool::new(false),
        &mut last,
    )
    .await
    .unwrap();
    let after: Vec<Value> =
        sqlx::query_scalar("select recommendation from live_setups order by close_time")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        before, after,
        "generation replacement and renaming cannot duplicate or rewrite old signals"
    );
    activate(&db.pool, ids[1], &spec, &result).await;
    last = 0;
    adaptive_live_tick(
        &db.pool,
        &url,
        "fixture",
        &AtomicBool::new(false),
        &mut last,
    )
    .await
    .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from live_setups")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        20,
        "other slots have independent identity/cooldown"
    );
    let renamed: Vec<Value> = sqlx::query_scalar(
        "select recommendation from live_setups where external_name=$1 order by close_time",
    )
    .bind(&renamed_name)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(renamed.len(), 10);
    for recommendation in renamed {
        assert_eq!(recommendation["externalName"], renamed_name);
        assert!(serde_json::to_vec(&recommendation).unwrap().len() <= 16 * 1024);
    }
    let active = continuous::active_adaptive_slots(&db.pool, "admin")
        .await
        .unwrap();
    settings_set(&db.pool, "live", &json!({"enabled":false}))
        .await
        .unwrap();
    assert!(
        !continuous::adaptive_notification_permitted(&db.pool, &active[0])
            .await
            .unwrap()
    );
    let reads = state.reads.lock().unwrap().len();
    last = 0;
    adaptive_live_tick(
        &db.pool,
        &url,
        "fixture",
        &AtomicBool::new(false),
        &mut last,
    )
    .await
    .unwrap();
    assert_eq!(reads, state.reads.lock().unwrap().len());
    continuous::stop(&db.pool, "admin", "price_volume_spike")
        .await
        .unwrap();
    let retained=continuous::active_adaptive_slots(&db.pool,"admin").await.unwrap();
    assert_eq!(retained.len(),active.len(),"research Stop must preserve standalone live profiles");
    for slot in &retained {stop_profile(&db.pool,slot,&format!("worker-stop-{:016}",slot.slot_id)).await;}
    assert!(
        continuous::active_adaptive_slots(&db.pool, "admin")
            .await
            .unwrap()
            .is_empty()
    );
    server.abort();
    let _ = server.await;
    db.close().await;
}

#[tokio::test]
async fn store_cas_fences_competing_checkpoint_and_stop_without_local_advance() {
    let Some(db) = Database::new("cas").await else {
        return;
    };
    configure(&db.pool).await;
    let now = chrono::Utc::now().timestamp().div_euclid(60) * 60;
    let (spec, result) = profile(now);
    let id: i64 = sqlx::query_scalar("select min(id) from continuous_slots")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    activate(&db.pool, id, &spec, &result).await;
    let slot = continuous::active_adaptive_slots(&db.pool, "admin")
        .await
        .unwrap()
        .remove(0);
    let store = PgAdaptiveStore {
        pool: &db.pool,
        slot: &slot,
    };
    let fence = AdaptiveFence {
        owner_id: slot.owner_id.clone(),
        algorithm_id: slot.algorithm_id.clone(),
        slot_id: id,
        generation_id: slot.generation_id,
        config_revision: slot.config_revision,
    };
    let instrument = AdaptiveInstrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "BTCUSDT".into(),
    };
    let checkpoint = AdaptiveCheckpoint {
        generation_id: slot.generation_id,
        next_open_unix: now,
        last_raw_open_unix: None,
        last_raw_cluster_time: None,
    };
    for invalid_name in [
        "a".repeat(121),
        "策".repeat(121),
        "\u{10400}".repeat(121),
        String::new(),
        " \t ".into(),
        "bad\nname".into(),
        "bad\u{7f}name".into(),
    ] {
        settings_set(
            &db.pool,
            "algorithm:price_volume_spike",
            &json!({"enabled":false,"externalName":invalid_name}),
        )
        .await
        .unwrap();
        assert!(
            store
                .commit_page(&fence, &instrument, None, &checkpoint, &mut [])
                .await
                .is_err(),
            "invalid names must fail before checkpoint persistence"
        );
        assert!(
            continuous::get_adaptive_checkpoint(&db.pool, id, "bybit/linear/BTCUSDT")
                .await
                .unwrap()
                .is_none()
        );
    }
    settings_set(
        &db.pool,
        "algorithm:price_volume_spike",
        &json!({"enabled":false,"externalName":slot.external_name}),
    )
    .await
    .unwrap();
    assert!(
        store
            .commit_page(&fence, &instrument, None, &checkpoint, &mut [])
            .await
            .unwrap()
            .is_some()
    );
    let mut newer = checkpoint.clone();
    newer.next_open_unix += 60;
    assert!(
        store
            .commit_page(&fence, &instrument, None, &newer, &mut [])
            .await
            .unwrap()
            .is_none(),
        "absent-checkpoint CAS must not overwrite a competing scan"
    );
    assert!(
        store
            .commit_page(&fence, &instrument, Some(&checkpoint), &newer, &mut [])
            .await
            .unwrap()
            .is_some()
    );
    continuous::stop(&db.pool, "admin", "price_volume_spike")
        .await
        .unwrap();
    assert!(store.current(&fence).await.unwrap(),"research Stop cannot invalidate live control fences");
    stop_profile(&db.pool,&slot,"worker-cas-stop-00001").await;
    let mut stale = newer.clone();
    stale.next_open_unix += 60;
    assert!(
        store
            .commit_page(&fence, &instrument, Some(&newer), &stale, &mut [])
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(continuous::get_adaptive_checkpoint(&db.pool, id, "bybit/linear/BTCUSDT").await.unwrap().unwrap().state,serde_json::to_value(&newer).unwrap(),
        "profile Stop preserves the last confirmed cursor; stale work must not advance it");
    assert!(!store.current(&fence).await.unwrap());
    db.close().await;
}

struct LiveFixture {
    db:Database,
    market:Market,
    runtime:AdaptiveLiveRuntime,
    client:setups_mdclient::MarketDataClient,
    server:tokio::task::JoinHandle<()>,
    slot:i64,
    generation:i64,
    anchor:i64,
    now:i64,
}
impl LiveFixture {
    async fn new(label:&str,original_gap:bool)->Option<Self> {
        Self::with_routes(label, original_gap, Router::new()).await
    }
    async fn with_routes(label:&str,original_gap:bool,routes:Router<Market>)->Option<Self> {
        let db=Database::new(label).await?;configure(&db.pool).await;
        let now=chrono::Utc::now().timestamp().div_euclid(60)*60;
        let (_,initial)=profile(now);
        let anchor=initial["bootstrap"]["detectorWarmupFromUnix"].as_i64().unwrap();
        let gap=original_gap.then_some(anchor+60);
        let (spec,result)=profile_with_gap(now,gap);
        let slot=sqlx::query_scalar("select min(id) from continuous_slots").fetch_one(&db.pool).await.unwrap();
        activate(&db.pool,slot,&spec,&result).await;
        let generation=continuous::active_adaptive_slots(&db.pool,"admin").await.unwrap()[0].generation_id;
        let market=Market::new(now);
        if let Some(gap)=gap {market.journal.lock().unwrap().gaps.insert(gap);}
        let (url,server)=spawn_market_with_routes(market.clone(), routes).await;
        Some(Self {db,market,runtime:AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits {max_history_bytes:32*1024*1024,
            max_symbols:10,max_profile_bytes:4*1024*1024,..AdaptiveRuntimeLimits::default()}),
            client:setups_mdclient::MarketDataClient::new(url,"fixture"),server,slot,generation,anchor,now})
    }
    async fn tick(&mut self)->Result<(),setups_worker::WorkerError> {
        self.runtime.tick(&self.db.pool,&self.client,&AtomicBool::new(false)).await
    }
    async fn durable(&self)->(Vec<Value>,Option<continuous::AdaptiveCheckpoint>) {
        (sqlx::query_scalar("select recommendation from live_setups order by id").fetch_all(&self.db.pool).await.unwrap(),
            continuous::get_adaptive_checkpoint(&self.db.pool,self.slot,"bybit/linear/BTCUSDT").await.unwrap())
    }
    async fn close(self) {self.server.abort();let _=self.server.await;self.db.close().await;}
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
async fn fresh_live_cursor_advances_while_replay_saves_a_page() {
    use setups_replay::{ArrayCandleSource, CandleBarDto};
    let mut f = LiveFixture::new("live_replay", false).await.unwrap();
    let pool = f.db.pool.clone();
    let stopped = AtomicBool::new(false);
    f.runtime.tick_at(&pool, &f.client, &stopped, f.now).await.unwrap();
    let before = f.durable().await;
    assert_eq!(before.1.unwrap().state["nextOpenUnix"], f.now);
    sqlx::query("insert into replay_runs (exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, status)
        values ('bybit','linear','BTCUSDT','price_volume_spike','1.1.1',$1,to_timestamp($2),to_timestamp($3),'queued')")
        .bind(json!(params())).bind((f.now - 600) as f64).bind(f.now as f64).execute(&pool).await.unwrap();
    let run = setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap();
    let source = ArrayCandleSource::new((f.now - 86400 - 600..f.now).step_by(60).map(|open_time_unix| CandleBarDto {
        open_time_unix, close: "100".into(), volume: "1".into(), quote_turnover: "1".into(),
    }).collect());
    let mut lock = pool.begin().await.unwrap();
    // Let interval FK checks take KEY SHARE before blocking the page UPDATE.
    let pid: i32 = sqlx::query_scalar("select pg_backend_pid() from replay_runs where id=$1 for no key update")
        .bind(run.id as i32).fetch_one(&mut *lock).await.unwrap();
    let replay = setups_worker::run_one(&pool, &run, &source);
    tokio::pin!(replay);
    let live = async {
        // Require an actual page write waiting on our row, not just a claimed run.
        while !sqlx::query_scalar::<_, bool>("select exists(select 1 from pg_stat_activity where datname=current_database()
            and query like 'update replay_runs set setups%' and $1=any(pg_blocking_pids(pid)))")
            .bind(pid).fetch_one(&pool).await.unwrap() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let target = f.now + 60;
        f.market.journal.lock().unwrap().available_through = Some(target);
        f.runtime.tick_at(&pool, &f.client, &stopped, target + 5).await.unwrap();
        let (signals, checkpoint) = f.durable().await;
        let saved = checkpoint.unwrap();
        assert_eq!(saved.generation_id, f.generation);
        assert_eq!(saved.state["nextOpenUnix"], target);
        assert_eq!(signals.len(), before.0.len() + 1);
        assert_eq!(signals.last().unwrap()["rawSignalAt"], target);
    };
    tokio::select! {
        result = &mut replay => panic!("replay exited before lock release: {result:?}"),
        result = tokio::time::timeout(std::time::Duration::from_secs(5), live) => result.unwrap(),
    }
    lock.rollback().await.unwrap();
    assert_eq!(tokio::time::timeout(std::time::Duration::from_secs(5), replay).await.unwrap().unwrap(), setups_worker::RunOutcome::Completed);
    f.close().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "started by mixed_spike_searches_and_short with a disposable DB and a Unix socket"]
async fn mixed_live_signal_probe() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let path = std::env::var_os("MIXED_LIVE_SOCKET").unwrap();
    let routes = Router::new().route("/v1/collection-targets", get(|| async {
        Json(json!({"onlyMissingSupported":true,"nextAfterInstrumentId":null,
            "targets":(1..8).map(|id|json!({"instrumentId":id,"enabled":true})).collect::<Vec<_>>()}))
    }));
    let mut f = LiveFixture::with_routes("mixed_signal", false, routes).await.unwrap();
    let cold:i64 = sqlx::query_scalar("select max(id) from continuous_slots").fetch_one(&f.db.pool).await.unwrap();
    assert_ne!(cold, f.slot);
    let stopped = AtomicBool::new(false);
    f.runtime.tick_at(&f.db.pool, &f.client, &stopped, f.now).await.unwrap();
    let (initial, cursor) = f.durable().await;
    assert_eq!(cursor.unwrap().state["nextOpenUnix"], f.now);
    let mut stream = tokio::net::UnixStream::connect(path).await.unwrap();
    for i in 1..=10 {
        assert_eq!(stream.read_u8().await.unwrap(), b'L');
        if i == 3 {
            let (spec,result) = scoped_profile(f.now, &["EXTRA4USDT","EXTRA5USDT","EXTRA6USDT","EXTRA7USDT"]);
            f.market.journal.lock().unwrap().history_page_limits.extend((4..8).map(|id|(id,512)));
            activate(&f.db.pool,cold,&spec,&result).await;
        }
        let target = f.now + i * 60;
        let start = std::time::Instant::now();
        f.market.journal.lock().unwrap().available_through = Some(target);
        f.runtime.tick_at(&f.db.pool, &f.client, &stopped, target + 5).await.unwrap();
        let cursor = continuous::get_adaptive_checkpoint(&f.db.pool,f.slot,"bybit/linear/BTCUSDT").await.unwrap();
        let signals:Vec<Value> = sqlx::query_scalar("select recommendation from live_setups where adaptive_slot_id=$1 order by id")
            .bind(f.slot).fetch_all(&f.db.pool).await.unwrap();
        let elapsed = start.elapsed().as_micros() as u64;
        let cursor = cursor.unwrap();
        assert_eq!(cursor.generation_id, f.generation);
        assert_eq!(cursor.state["nextOpenUnix"], target);
        assert_eq!(signals.len(), initial.len() + i as usize);
        assert_eq!(signals.last().unwrap()["rawSignalAt"], target);
        stream.write_u64(elapsed).await.unwrap();
    }
    let caught_up:i64 = sqlx::query_scalar("select count(*) from adaptive_live_checkpoints where slot_id=$1 and (state->>'nextOpenUnix')::bigint=$2")
        .bind(cold).bind(f.now+600).fetch_one(&f.db.pool).await.unwrap();
    assert_eq!(caught_up,4);
    let pages = f.market.reads.lock().unwrap().iter().filter(|&&id| (4..8).contains(&id)).count();
    assert!(pages >= 24);
    eprintln!("mixed cold pages={pages} caught_up={caught_up}");
    f.close().await;
}

async fn assert_cold_start_restores_live(maintenance_paused: bool) {
    use futures::FutureExt;

    let label = if maintenance_paused {
        "paused_cold_start"
    } else {
        "running_cold_start"
    };
    let Some(mut f) = LiveFixture::new(label, false).await else {
        return;
    };
    let control = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(f.db.pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let outcome = std::panic::AssertUnwindSafe(async {
        f.runtime
            .tick_at_on_pools(&f.db.pool, &control, &f.client, &AtomicBool::new(false), f.now)
            .await
            .unwrap();
        let before = f.durable().await;
        assert_eq!(before.1.as_ref().unwrap().state["nextOpenUnix"], f.now);
        let maintenance = continuous::maintenance::set_paused(&f.db.pool, "admin", maintenance_paused)
            .await
            .unwrap();
        assert_eq!(maintenance.state, if maintenance_paused { "drained" } else { "running" });
        let profiles = serde_json::to_value(continuous::active_adaptive_slots(&f.db.pool, "admin").await.unwrap()).unwrap();
        let process: Value = sqlx::query_scalar("select to_jsonb(p) from continuous_processes p where owner_id='admin' and algorithm_id='price_volume_spike'")
            .fetch_one(&f.db.pool).await.unwrap();

        // Discard every detector/ring and restore only from the same durable
        // profile identity, live origin and cursor, like an app-only restart.
        f.runtime = AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
        let target = f.now + 120;
        f.market.journal.lock().unwrap().available_through = Some(target);
        f.runtime
            .tick_at_on_pools(&f.db.pool, &control, &f.client, &AtomicBool::new(false), target + 5)
            .await
            .expect("cold startup must restore live even while research/automatic admission is closed");
        let after = f.durable().await;
        assert_eq!(after.1.as_ref().unwrap().generation_id, f.generation);
        assert_eq!(after.1.as_ref().unwrap().state["nextOpenUnix"], target);
        assert_eq!(&after.0[..before.0.len()], before.0.as_slice(), "previous signals are immutable");
        assert_eq!(after.0.len(), before.0.len() + 2, "both new minutes publish without a new floor or duplicate signals");
        f.runtime
            .tick_at_on_pools(&f.db.pool, &control, &f.client, &AtomicBool::new(false), target + 6)
            .await
            .unwrap();
        assert_eq!(f.durable().await, after, "repeated startup polling must be idempotent");
        assert_eq!(serde_json::to_value(continuous::active_adaptive_slots(&f.db.pool, "admin").await.unwrap()).unwrap(), profiles);
        let retained: Value = sqlx::query_scalar("select to_jsonb(p) from continuous_processes p where owner_id='admin' and algorithm_id='price_volume_spike'")
            .fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(retained, process, "live restoration must not touch research intent/retries/deadlines/history");
        let maintenance = continuous::maintenance::status(&f.db.pool, "admin").await.unwrap();
        assert_eq!(maintenance.admission_paused, maintenance_paused);
        assert_eq!(maintenance.active_chains, 0);
        if maintenance_paused {
            assert!(continuous::scheduler::claim_owner(&f.db.pool, "cold-start-research-probe").await.unwrap().is_none());
            assert!(setups_db::study_actual::continuous::next(&f.db.pool).await.unwrap().is_none());
        }
    }).catch_unwind().await;
    control.close().await;
    f.close().await;
    if let Err(error) = outcome {
        std::panic::resume_unwind(error);
    }
}

#[tokio::test]
async fn paused_drained_cold_start_restores_existing_live_cohort() {
    assert_cold_start_restores_live(true).await;
}

#[tokio::test]
async fn running_cold_start_restores_existing_live_cohort() {
    assert_cold_start_restores_live(false).await;
}

#[tokio::test]
async fn current_live_repair_older_than_retained_baseline_rebuilds_without_research_revalidation() {
    let Some(mut f)=LiveFixture::new("oldrepair",true).await else {return;};
    f.tick().await.unwrap();assert!(f.runtime.retained_history_bytes()>0);
    assert!(f.anchor+60<f.now-86400,"repair lies outside retained baseline but inside the live causal interval");
    let before=f.durable().await;
    let original:Value=sqlx::query_scalar("select result from continuous_generations where id=$1").bind(f.generation).fetch_one(&f.db.pool).await.unwrap();
    f.market.journal.lock().unwrap().repair(f.anchor+60);
    f.tick().await.unwrap();f.tick().await.unwrap();
    assert_eq!(f.durable().await.0,before.0,"repair must not republish historical effects");
    assert_eq!(f.durable().await.1.unwrap().state["nextOpenUnix"],f.now);
    assert_eq!(continuous::active_adaptive_slots(&f.db.pool,"admin").await.unwrap()[0].generation_id,f.generation);
    assert_eq!(sqlx::query_scalar::<_,Value>("select result from continuous_generations where id=$1").bind(f.generation).fetch_one(&f.db.pool).await.unwrap(),original);
    assert_eq!(f.runtime.retained_history_epochs(),1);
    f.close().await;
}

#[tokio::test]
async fn research_prefix_late_insert_allows_independent_candidate_without_stop_or_analytics_rewrite() {
    let Some(mut f)=LiveFixture::new("explicitrecovery",true).await else {return;};
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    let history:Vec<Value>=sqlx::query_scalar("select to_jsonb(s) from live_setups s order by id").fetch_all(&f.db.pool).await.unwrap();
    let original:Value=sqlx::query_scalar("select result->'bootstrap'->'frozenPrefix' from continuous_generations where id=$1")
        .bind(f.generation).fetch_one(&f.db.pool).await.unwrap();
    f.market.journal.lock().unwrap().repair(f.anchor+60);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT","NOTINSTUDYUSDT"]);
    let candidate=stage(&f.db.pool,f.slot,&spec,&result).await;
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+8).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap(),candidate);
    assert_eq!(sqlx::query_scalar::<_,Value>("select result->'bootstrap'->'frozenPrefix' from continuous_generations where id=$1")
        .bind(f.generation).fetch_one(&f.db.pool).await.unwrap(),original,"never rewrite or synthesize the original proof");
    assert_eq!(sqlx::query_scalar::<_,Value>("select result->'bootstrap'->'frozenPrefix' from continuous_generations where id=$1")
        .bind(candidate).fetch_one(&f.db.pool).await.unwrap(),result["bootstrap"]["frozenPrefix"]);
    assert_eq!(sqlx::query_scalar::<_,Value>("select to_jsonb(g)->'accepted' from continuous_generations g where id=$1").bind(f.generation).fetch_one(&f.db.pool).await.unwrap(),true);
    assert_eq!(sqlx::query_scalar::<_,Value>("select to_jsonb(s) from optimization_studies s where id=(select study_id from continuous_generations where id=$1)")
        .bind(f.generation).fetch_one(&f.db.pool).await.unwrap()["status"],"completed");
    assert_eq!(sqlx::query_scalar::<_,Value>("select to_jsonb(s) from live_setups s order by id limit 1").fetch_one(&f.db.pool).await.unwrap(),history[0]);
    assert_eq!(sqlx::query_scalar::<_,Value>("select coalesce(jsonb_agg(to_jsonb(s) order by id),'[]'::jsonb) from live_setups s").fetch_one(&f.db.pool).await.unwrap(),json!(history),
        "verified warmup/activation must not republish any history, including the newly scoped instrument");
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    let generations:Vec<i64>=sqlx::query_scalar("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2")
        .bind(f.slot).bind(f.now+60).fetch_all(&f.db.pool).await.unwrap();assert_eq!(generations,vec![candidate,candidate]);
    f.close().await;
}

#[tokio::test]
async fn irrelevant_backfill_before_original_anchor_is_acknowledged_without_rewarming() {
    let Some(mut f)=LiveFixture::new("irrelevant",false).await else {return;};
    f.market.journal.lock().unwrap().gaps.insert(f.anchor-60);
    f.tick().await.unwrap();let bytes=f.runtime.retained_history_bytes();let before=f.durable().await;
    let reads=f.market.reads.lock().unwrap().len();
    f.market.journal.lock().unwrap().repair(f.anchor-60);
    f.tick().await.unwrap();assert_eq!(f.runtime.retained_history_bytes(),bytes);
    assert_eq!(f.market.reads.lock().unwrap().len(),reads);assert_eq!(f.durable().await,before);
    f.tick().await.unwrap();
    assert_eq!(f.market.journal.lock().unwrap().guard_requests.last().unwrap()["readGuards"][0]["previous"]["revision"],"1");
    assert_eq!(f.market.reads.lock().unwrap().len(),reads);
    f.close().await;
}

#[tokio::test]
async fn warmup_repair_after_legacy_page_snapshot_rejects_before_materialization_or_publication() {
    let Some(mut f)=LiveFixture::new("warmrepair",true).await else {return;};
    f.market.journal.lock().unwrap().repair_during_history=Some(f.anchor+60);
    f.tick().await.unwrap();
    assert_eq!(f.runtime.retained_history_bytes(),0);assert_eq!(f.durable().await,(Vec::new(),None));
    f.tick().await.unwrap();assert!(f.durable().await.1.is_some(),"current-source race recovers from the same live origin");
    {
        let journal=f.market.journal.lock().unwrap();
        assert!(journal.guard_requests[0]["readGuards"][0]["previous"].is_null());
        assert_eq!(journal.guard_requests[1]["readGuards"][0]["previous"]["revision"],"0");
    }
    f.close().await;
}

#[tokio::test]
async fn floor_unknown_null_evidence_and_omitted_guard_all_fail_closed_without_cursor_advance() {
    for (label,mode) in [("guardfloor",0),("guardevidence",1),("guardomit",2)] {
        let Some(mut f)=LiveFixture::new(label,false).await else {return;};
        f.tick().await.unwrap();let before=f.durable().await;
        {
            let mut journal=f.market.journal.lock().unwrap();
            match mode {0=>{journal.revision=2048;journal.floor=1024;},1=>journal.missing_evidence=true,_=>journal.omit_guard=true}
        }
        assert!(f.tick().await.is_err());assert_eq!(f.runtime.retained_history_bytes(),0);
        assert_eq!(f.runtime.retained_profile_bytes(),0);assert_eq!(f.durable().await,before);
        f.close().await;
    }
}

#[tokio::test]
async fn legacy_market_omission_does_not_turn_capture_into_proof_or_fetch_unverified_history() {
    let Some(mut f)=LiveFixture::new("legacyguard",false).await else {return;};
    f.market.journal.lock().unwrap().omit_guard=true;
    assert!(f.tick().await.is_err());assert!(f.market.reads.lock().unwrap().is_empty());
    assert_eq!(f.runtime.retained_history_bytes(),0);assert_eq!(f.durable().await,(Vec::new(),None));
    f.close().await;
}

fn expected_live_setup(raw: setups_domain::SpikeSetup) -> Value {
    // The live writer freezes the chart window around the signal close, unlike raw replay.
    let close = raw.close_time_unix;
    let mut setup = json!(raw);
    setup["details"]["chartContext"] = json!({
        "version": 1,
        "view": {"timeframe": "1m", "from": close - 200 * 60, "to": close + 200 * 60},
        "causes": []
    });
    setup
}

async fn assert_delayed_final(restart:bool) {
    let Some(mut f)=LiveFixture::new(if restart {"delayedrestart"}else{"delayedfinal"},false).await else {return;};
    let t=f.now;
    f.market.journal.lock().unwrap().available_through=Some(t-60);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),t-60).await.unwrap();
    // At close T the store still ends at OPEN T-120. The pending final OPEN
    // T-60 is absent, not a processed historical gap. Exercise the real tick.
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),t).await.unwrap();
    let before=f.durable().await;let reads=f.market.reads.lock().unwrap().len();
    let before_next=before.1.as_ref().unwrap().state["nextOpenUnix"].as_i64().unwrap();
    if restart {f.runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits {max_history_bytes:32*1024*1024,max_symbols:10,
        max_profile_bytes:4*1024*1024,..AdaptiveRuntimeLimits::default()});}
    {
        let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(t);journal.repair(t-60);
    }
    let arrived=f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),t+5).await;
    assert!(arrived.is_ok(),"ordinary delayed final was suppressed: restart={restart} checkpoint_after_empty_poll={before_next} error={arrived:?}");
    assert_eq!(before_next,t-60,"observing absence must not advance the durable processed frontier");
    let after=f.durable().await;assert_eq!(after.0.len(),before.0.len()+1);
    assert_eq!(after.1.as_ref().unwrap().state["nextOpenUnix"],t);
    assert_eq!(f.market.reads.lock().unwrap().len(),reads+usize::from(restart),"ordinary arrival must not cause an extra full rewarm");
    let (_,result)=profile(t);let bootstrap=&result["bootstrap"];
    let mut reference=setups_detector::PriceVolumeSpikeDetector::with_params(params(),None).unwrap();
    let mut expected=Vec::new();
    for open in (f.anchor..t).step_by(60) {
        let bar=setups_domain::DetectorBar {open_time_unix:open,close:"100".into(),quote_turnover:"1".into()};
        if let Some(raw)=reference.push(&bar).unwrap().setup
            && raw.open_time_unix>=bootstrap["nextOpenUnix"].as_i64().unwrap()
            && raw.close_time_unix>=bootstrap["emitFromCloseUnix"].as_i64().unwrap() {expected.push(expected_live_setup(raw));}
    }
    let actual:Vec<Value>=sqlx::query_scalar("select jsonb_build_object('algorithmId',algorithm_id,'algorithmVersion',algorithm_version,'openTimeUnix',extract(epoch from open_time)::bigint,'closeTimeUnix',extract(epoch from close_time)::bigint,'closePrice',close_price,'params',params,'details',details) from live_setups order by close_time")
        .fetch_all(&f.db.pool).await.unwrap();
    assert_eq!(actual,expected,"guarded incremental/restarted publication must match a fresh reference replay exactly");
    for second in [6,10,20] {f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),t+second).await.unwrap();}
    assert_eq!(f.durable().await,after,"the delayed eligible final must publish exactly once");
    f.close().await;
}
#[tokio::test]
async fn ordinary_delayed_final_is_published_once_without_rewarming() {assert_delayed_final(false).await;}
#[tokio::test]
async fn ordinary_delayed_final_is_published_once_after_restart_between_poll_and_arrival() {assert_delayed_final(true).await;}

#[tokio::test]
async fn resumed_accepted_profile_joins_existing_history_via_one_verified_cohort_reconstruction() {
    let Some(mut f)=LiveFixture::new("profilejoin",false).await else {return;};
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    let before=f.durable().await;let reads=f.market.reads.lock().unwrap().len();
    let sibling:i64=sqlx::query_scalar("select max(id) from continuous_slots").fetch_one(&f.db.pool).await.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT"]);activate(&f.db.pool,sibling,&spec,&result).await;
    let generation:i64=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1").bind(sibling).fetch_one(&f.db.pool).await.unwrap();
    let mut state=before.1.unwrap().state;state["generationId"]=generation.into();
    // An accepted profile resumed after a prior promotion has a durable W.
    sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state) values($1,'bybit/linear/BTCUSDT',$2,$3)")
        .bind(sibling).bind(generation).bind(state).execute(&f.db.pool).await.unwrap();
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    assert_eq!(f.durable().await.0,before.0);assert_eq!(f.runtime.retained_history_epochs(),1);
    assert_eq!(f.market.reads.lock().unwrap().len(),reads+1,"rejoin is one cold read for the complete cohort, not one per profile");
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where symbol='BTCUSDT' and extract(epoch from close_time)::bigint=$1")
        .bind(f.now+60).fetch_one(&f.db.pool).await.unwrap(),2);
    f.close().await;
}

#[tokio::test]
async fn cluster_enabled_repair_restart_preserves_chain_and_emits_the_real_next_first_member() {
    let Some(mut f)=LiveFixture::new("clusterrepair",false).await else {return;};
    let (mut spec,mut result)=scoped_profile(f.now,&["BTCUSDT"]);
    spec["analyticsParams"]["clusterEnabled"]=true.into();spec["analyticsParams"]["clusterGapMinutes"]=3.into();
    result["best"]["analytics"]["clusterEnabled"]=true.into();result["best"]["analytics"]["clusterGapMinutes"]=3.into();
    result["recommendation"]["clusterEnabled"]=true.into();result["recommendation"]["clusterGapMinutes"]=3.into();
    sqlx::query("update continuous_generations set spec=$2,result=$3 where id=$1").bind(f.generation).bind(&spec).bind(&result).execute(&f.db.pool).await.unwrap();
    let repaired=f.now-4*60;assert!(repaired>result["bootstrap"]["nextOpenUnix"].as_i64().unwrap());
    f.market.journal.lock().unwrap().gaps.insert(repaired);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    assert!(f.durable().await.0.is_empty(),"the prehistory raw chain must suppress non-first members");
    f.market.journal.lock().unwrap().repair(repaired);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    f.runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits {max_history_bytes:32*1024*1024,max_symbols:10,max_profile_bytes:4*1024*1024,..AdaptiveRuntimeLimits::default()});
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    assert!(f.durable().await.0.is_empty(),"the first fresh raw after restart is STILL not a cluster first");
    assert_eq!(f.durable().await.1.unwrap().state["lastRawClusterTime"],f.now+60);
    let quiet:std::collections::BTreeSet<_>=(f.now+60..f.now+240).step_by(60).collect();
    {
        let mut journal=f.market.journal.lock().unwrap();journal.quiet.extend(&quiet);journal.available_through=Some(f.now+240);
        for open in &quiet {journal.repair(*open);}
    }
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+245).await.unwrap();
    assert_eq!(f.durable().await.1.unwrap().state["lastRawClusterTime"],f.now+60);
    for target in [f.now+300,f.now+360] {
        {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(target);journal.repair(target-60);}
        f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),target+5).await.unwrap();
    }
    let mut reference=setups_detector::PriceVolumeSpikeDetector::with_params(params(),None).unwrap();
    let mut cluster=setups_analytics::CausalCluster::new(180,None).unwrap();let mut expected=Vec::new();
    for open in (f.anchor..f.now+360).step_by(60) {
        let bar=setups_domain::DetectorBar {open_time_unix:open,close:"100".into(),quote_turnover:if quiet.contains(&open){"0"}else{"1"}.into()};
        if let Some(raw)=reference.push(&bar).unwrap().setup
            && cluster.observe_raw(raw.close_time_unix).unwrap()
            && raw.open_time_unix>=result["bootstrap"]["nextOpenUnix"].as_i64().unwrap()
            && raw.close_time_unix>=result["bootstrap"]["emitFromCloseUnix"].as_i64().unwrap() {expected.push(raw.close_time_unix);}
    }
    assert_eq!(expected,vec![f.now+300],"cross a real >3-minute raw-cluster boundary with nonzero first-member output");
    let actual:Vec<i64>=sqlx::query_scalar("select extract(epoch from close_time)::bigint from live_setups where adaptive_slot_id=$1 order by close_time")
        .bind(f.slot).fetch_all(&f.db.pool).await.unwrap();assert_eq!(actual,expected);
    let after=f.durable().await;assert_eq!(after.1.unwrap().state["lastRawClusterTime"],f.now+360,"suppressed raw members still advance the chain");
    assert_eq!(after.0.len(),1);assert_eq!(after.0[0]["clusterEnabled"],true);assert_eq!(after.0[0]["clusterGapMinutes"],3);
    f.close().await;
}

#[tokio::test]
async fn repaired_post_frozen_gap_recomputes_durable_cooldown_phase_and_future_matches_reference() {
    let Some(mut f)=LiveFixture::new("phaserepair",false).await else {return;};
    let (mut spec,mut result)=scoped_profile(f.now,&["BTCUSDT"]);
    let mut parameters=params();if let AlgorithmParams::Spike(params)=&mut parameters {params.cooldown_minutes=7;}
    spec["algorithmParams"]=serde_json::to_value(&parameters).unwrap();result["best"]["params"]=spec["algorithmParams"].clone();
    let boundary=result["bootstrap"]["nextOpenUnix"].as_i64().unwrap();
    let mut reference=setups_detector::PriceVolumeSpikeDetector::with_params(parameters.clone(),None).unwrap();
    let mut seed=None;let mut gap=None;
    for open in (f.anchor..f.now).step_by(60) {
        let bar=setups_domain::DetectorBar {open_time_unix:open,close:"100".into(),quote_turnover:"1".into()};
        if let Some(raw)=reference.push(&bar).unwrap().setup {
            if open<boundary {seed=Some(raw.open_time_unix);} else if open<f.now-60 && gap.is_none() {gap=Some(open);}
        }
    }
    result["bootstrap"]["instruments"][0]["lastRawOpenUnix"]=json!(seed);
    result["bootstrap"]["instruments"][0]["lastRawClusterTime"]=json!(seed.map(|open|open+60));
    sqlx::query("update continuous_generations set spec=$2,result=$3 where id=$1").bind(f.generation).bind(&spec).bind(&result).execute(&f.db.pool).await.unwrap();
    let gap=gap.unwrap();f.market.journal.lock().unwrap().gaps.insert(gap);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();let before=f.durable().await;
    f.market.journal.lock().unwrap().repair(gap);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+6).await.unwrap();
    assert_eq!(f.durable().await.0,before.0,"source repair must not rewrite or republish historical setups");
    assert_ne!(f.durable().await.1.unwrap().state,before.1.unwrap().state,"recomputed cooldown phase must replace the stale derived seed");
    let target=f.now+15*60;f.market.journal.lock().unwrap().available_through=Some(target);
    let mut expected=Vec::new();
    for open in (f.now..target).step_by(60) {
        let bar=setups_domain::DetectorBar {open_time_unix:open,close:"100".into(),quote_turnover:"1".into()};
        if let Some(raw)=reference.push(&bar).unwrap().setup {expected.push(raw.close_time_unix);}
    }
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),target+5).await.unwrap();
    let actual:Vec<i64>=sqlx::query_scalar("select extract(epoch from close_time)::bigint from live_setups where adaptive_slot_id=$1 and extract(epoch from open_time)::bigint >= $2 order by close_time")
        .bind(f.slot).bind(f.now).fetch_all(&f.db.pool).await.unwrap();assert_eq!(actual,expected);
    f.close().await;
}

#[tokio::test]
async fn final_arriving_between_active_hot_and_staging_snapshot_preserves_both_epoch_proofs() {
    let Some(mut f)=LiveFixture::new("interleavedfinal",false).await else {return;};
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT"]);
    sqlx::query("update continuous_generations set spec=$2,result=$3 where id=$1").bind(f.generation).bind(&spec).bind(&result).execute(&f.db.pool).await.unwrap();
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now-60);journal.revision=1;}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now-60).await.unwrap();
    let candidate=stage(&f.db.pool,f.slot,&spec,&result).await;
    {
        let mut journal=f.market.journal.lock().unwrap();journal.guard_requests.clear();
        // Request 1 is the active hot observation, processed before cold work.
        // Request 2 is staging's first source capture. Insert immediately
        // before that snapshot, not before the tick or active observation.
        journal.arrival_before_guard=Some((2,f.now-60));
    }
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    {
        let journal=f.market.journal.lock().unwrap();assert!(journal.arrival_before_guard.is_none());
        assert_eq!(journal.guard_requests[0]["readGuards"][0]["previous"]["revision"],"1");
        assert_eq!(journal.revision,2);
    }
    assert_eq!(f.durable().await.1.unwrap().state["nextOpenUnix"],f.now-60);
    let baseline_reads=f.market.reads.lock().unwrap().len();
    // Canonical still owns the shorter interval at revision 1; staging has
    // consumed the new final at revision 2. Both individual proofs are valid.
    let resumed=f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+6).await;
    assert!(resumed.is_ok(),"independent valid snapshots must not invalidate their union: {resumed:?}");
    assert_eq!(f.market.reads.lock().unwrap().len(),baseline_reads,"no incumbent or candidate baseline reread");
    assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap(),candidate);
    assert_eq!(sqlx::query_scalar::<_,i64>("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2")
        .bind(f.slot).bind(f.now).fetch_one(&f.db.pool).await.unwrap(),f.generation);
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2")
        .bind(f.slot).bind(f.now+60).fetch_one(&f.db.pool).await.unwrap(),candidate);
    assert_eq!(f.market.reads.lock().unwrap().len(),baseline_reads);assert_eq!(f.runtime.retained_history_epochs(),1);
    f.close().await;
}

#[tokio::test]
async fn pending_late_final_preserves_incumbent_through_watermark_and_new_generation_starts_after_it() {
    let Some(mut f)=LiveFixture::new("latepromotion",false).await else {return;};
    // Define this fixture's original accepted scope before any materialization.
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT"]);
    sqlx::query("update continuous_generations set spec=$2,result=$3 where id=$1").bind(f.generation).bind(&spec).bind(&result).execute(&f.db.pool).await.unwrap();
    f.market.journal.lock().unwrap().available_through=Some(f.now-60);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now-60).await.unwrap();
    let candidate=stage(&f.db.pool,f.slot,&spec,&result).await;
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap(),f.generation);
    assert_eq!(f.durable().await.1.unwrap().state["nextOpenUnix"],f.now-60);
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now);journal.repair(f.now-60);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap(),candidate);
    assert_eq!(sqlx::query_scalar::<_,i64>("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2").bind(f.slot).bind(f.now).fetch_one(&f.db.pool).await.unwrap(),f.generation);
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2").bind(f.slot).bind(f.now+60).fetch_one(&f.db.pool).await.unwrap(),candidate);
    assert_eq!(f.runtime.retained_history_epochs(),1);f.close().await;
}

#[tokio::test]
async fn partially_adopted_candidate_survives_delayed_tail_cleanup_and_reconnect() {
    let Some(mut f)=LiveFixture::new("partial_adopt_reconnect",false).await else {return;};
    let limits=AdaptiveRuntimeLimits {max_history_bytes:32*1024*1024,max_symbols:10,
        max_profile_bytes:4*1024*1024,warmup_pages_per_turn:1,..AdaptiveRuntimeLimits::default()};
    f.runtime=AdaptiveLiveRuntime::new(limits);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    let incumbent=f.durable().await;
    let incumbent_bytes=f.runtime.retained_profile_bytes();
    let candidate_slot:i64=sqlx::query_scalar("select max(id) from continuous_slots").fetch_one(&f.db.pool).await.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT","NOTINSTUDYUSDT"]);
    let candidate=stage(&f.db.pool,candidate_slot,&spec,&result).await;
    f.market.journal.lock().unwrap().history_page_limits.insert(3,1);

    // Exactly one page: BTC's verified candidate+incumbent shadow is adopted
    // into the populated canonical ring, but the other instrument is unread.
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    assert_eq!(f.runtime.retained_history_epochs(),1,"the ready staging ring was adopted, not left duplicated");
    assert!(f.runtime.retained_profile_bytes()>incumbent_bytes,"the pending candidate is attached beside the incumbent");
    assert_eq!(f.durable().await,incumbent);
    assert_eq!(sqlx::query_scalar::<_,Option<i64>>("select pending_generation_id from continuous_slots where id=$1")
        .bind(candidate_slot).fetch_one(&f.db.pool).await.unwrap(),Some(candidate));
    assert!(continuous::get_adaptive_checkpoint(&f.db.pool,candidate_slot,"bybit/linear/BTCUSDT").await.unwrap().is_none());

    // New closed frontier, final OPEN now delayed. Real hot-tail parking runs
    // while NOTINSTUDY is still mid-pagination: no promotion can hide refresh.
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+60).await.unwrap();
    assert_eq!(f.durable().await,incumbent,"absence is not a processed minute");
    assert_eq!(sqlx::query_scalar::<_,Option<i64>>("select pending_generation_id from continuous_slots where id=$1")
        .bind(candidate_slot).fetch_one(&f.db.pool).await.unwrap(),Some(candidate));
    let refreshed=f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await;
    assert!(refreshed.is_ok(),"partial adoption -> next frontier -> waiting-tail park -> refresh must preserve the verified candidate: {refreshed:?}");
    let initialization:Value=sqlx::query_scalar("select live_initialization from continuous_generations where id=$1")
        .bind(candidate).fetch_one(&f.db.pool).await.unwrap();
    let btc_reads=||f.market.reads.lock().unwrap().iter().filter(|&&id|id==1).count();
    let before_detach_reads=btc_reads();

    // A real source transport failure on the unresolved instrument exercises
    // report-failure -> discard: remove the candidate scalar and duplicate
    // ring, not accepted research/result or the healthy incumbent's history.
    f.market.journal.lock().unwrap().history_error=true;
    let failed=f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+66).await;
    assert!(failed.is_err(),"the injected HTTP 504 must be a technical retry, not waiting data");
    assert_eq!(f.runtime.retained_history_epochs(),1);
    assert_eq!(f.runtime.retained_profile_bytes(),incumbent_bytes,"discard must actually release candidate and shadow profiles");
    assert_eq!(f.durable().await,incumbent);
    assert_eq!(btc_reads(),before_detach_reads,"cleanup must not reconstruct healthy incumbent history");
    let retry=sqlx::query("select live_init_status,live_init_attempts from continuous_generations where id=$1")
        .bind(candidate).fetch_one(&f.db.pool).await.unwrap();
    assert_eq!(retry.get::<String,_>("live_init_status"),"retry");assert_eq!(retry.get::<i32,_>("live_init_attempts"),1);
    assert!(sqlx::query_scalar::<_,Option<String>>("select lease_owner from adaptive_live_warmup_lane where id=1")
        .fetch_one(&f.db.pool).await.unwrap().is_none());

    // Reclaim exactly the SAME completed candidate after its real DB backoff,
    // without another study/result/replay or resetting any retry counter.
    tokio::time::sleep(std::time::Duration::from_millis(5100)).await;
    {let mut journal=f.market.journal.lock().unwrap();journal.history_error=false;journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+67).await.unwrap();
    assert_eq!(f.runtime.retained_history_epochs(),1,"reconnected ready candidate is verified and adopted again");
    assert!(f.runtime.retained_profile_bytes()>incumbent_bytes);
    assert_eq!(btc_reads(),before_detach_reads+1,"only the deliberately detached candidate needs another verified stage");
    assert_eq!(f.durable().await.1.unwrap().state["nextOpenUnix"],f.now+60);

    // Park that adopted candidate again on the NEXT delayed final, then let
    // the other instrument finish. All-scope promotion is legal with BTC
    // explicitly waiting; it must not leave its retained scalar muted forever.
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+120).await.unwrap();
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+125).await.unwrap();
    {let mut journal=f.market.journal.lock().unwrap();journal.history_page_limits.remove(&3);journal.ends.insert(3,f.now+120);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+126).await.unwrap();
    let active=continuous::active_adaptive_slots(&f.db.pool,"admin").await.unwrap().into_iter()
        .find(|slot|slot.slot_id==candidate_slot).expect("partially ready candidate must activate");
    assert_eq!(active.generation_id,candidate);
    assert_eq!(serde_json::to_value(active.live_initialization.as_ref().unwrap()).unwrap(),initialization);
    assert_eq!(active.live_readiness.len(),2,"scope cannot be reduced to the ready instrument");
    let waiting=active.live_readiness.iter().find(|r|r.instrument_key=="bybit/linear/BTCUSDT").unwrap();
    assert_eq!(waiting.status,"waiting");assert_eq!(waiting.reason.as_deref(),Some("waiting_tail"));
    assert_eq!(waiting.publication_floor_close_unix,f.now+120);
    assert!(continuous::get_adaptive_checkpoint(&f.db.pool,candidate_slot,"bybit/linear/BTCUSDT").await.unwrap().is_none(),"promotion cannot invent a waiting checkpoint");
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where adaptive_slot_id=$1")
        .bind(candidate_slot).fetch_one(&f.db.pool).await.unwrap(),0,"candidate warmup and promotion remain muted");

    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+120);journal.repair(f.now+60);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+127).await.unwrap();
    let joined=continuous::active_adaptive_slots(&f.db.pool,"admin").await.unwrap().into_iter()
        .find(|slot|slot.slot_id==candidate_slot).unwrap();
    let ready=joined.live_readiness.iter().find(|r|r.instrument_key=="bybit/linear/BTCUSDT").unwrap();
    assert_eq!(ready.status,"ready","post-promotion waiting join must unmute the retained pending scalar");
    assert_eq!(ready.publication_floor_close_unix,f.now+120);
    assert_eq!(continuous::get_adaptive_checkpoint(&f.db.pool,candidate_slot,"bybit/linear/BTCUSDT").await.unwrap().unwrap().state["nextOpenUnix"],f.now+120);
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where adaptive_slot_id=$1")
        .bind(candidate_slot).fetch_one(&f.db.pool).await.unwrap(),0,"the late joining minute is not back-published");
    assert_eq!(btc_reads(),before_detach_reads+1,"waiting join reuses verified canonical scalar/history, not another stage");

    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+180);journal.ends.insert(3,f.now+180);journal.repair(f.now+120);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+185).await.unwrap();
    let mut reference=setups_detector::PriceVolumeSpikeDetector::with_params(params(),None).unwrap();
    let (_,original)=profile(f.now);let bootstrap=&original["bootstrap"];
    let mut expected=Vec::new();
    for open in (f.anchor..f.now+180).step_by(60) {
        let bar=setups_domain::DetectorBar {open_time_unix:open,close:"100".into(),quote_turnover:"1".into()};
        if let Some(raw)=reference.push(&bar).unwrap().setup
            && raw.open_time_unix>=bootstrap["nextOpenUnix"].as_i64().unwrap()
            && raw.close_time_unix>=bootstrap["emitFromCloseUnix"].as_i64().unwrap() {expected.push(expected_live_setup(raw));}
    }
    let actual:Vec<Value>=sqlx::query_scalar("select jsonb_build_object('algorithmId',algorithm_id,'algorithmVersion',algorithm_version,'openTimeUnix',extract(epoch from open_time)::bigint,'closeTimeUnix',extract(epoch from close_time)::bigint,'closePrice',close_price,'params',params,'details',details) from live_setups where adaptive_slot_id=$1 order by close_time")
        .bind(f.slot).fetch_all(&f.db.pool).await.unwrap();
    assert_eq!(actual,expected,"incumbent causal future outputs must match uninterrupted reference, without dropped/duplicate minutes");
    let candidate_closes:Vec<i64>=sqlx::query_scalar("select extract(epoch from close_time)::bigint from live_setups where adaptive_slot_id=$1 and symbol='BTCUSDT' order by close_time")
        .bind(candidate_slot).fetch_all(&f.db.pool).await.unwrap();
    assert_eq!(candidate_closes,vec![f.now+180],"retained pending flag must clear and publish only strictly after its own floor");
    assert_eq!(sqlx::query_scalar::<_,Value>("select result from continuous_generations where id=$1").bind(candidate).fetch_one(&f.db.pool).await.unwrap(),result);
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from optimization_studies").fetch_one(&f.db.pool).await.unwrap(),2);
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_runs").fetch_one(&f.db.pool).await.unwrap(),0);
    assert_eq!(f.runtime.retained_history_epochs(),2);assert!(f.runtime.peak_staging_epochs()<=4);
    let steady_bytes=f.runtime.retained_profile_bytes();let before_repeat=f.durable().await;
    for _ in 0..8 {f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+186).await.unwrap();}
    assert_eq!(f.runtime.retained_profile_bytes(),steady_bytes,"repeated turns cannot accumulate candidate copies");
    assert_eq!(f.durable().await,before_repeat);assert_eq!(btc_reads(),before_detach_reads+1);
    settings_set(&f.db.pool,"live",&json!({"enabled":false})).await.unwrap();
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+187).await.unwrap();
    assert_eq!(f.runtime.retained_history_bytes(),0);assert_eq!(f.runtime.retained_profile_bytes(),0);
    f.close().await;
}

#[tokio::test]
async fn shared_control_timeouts_preserve_owned_warmup_but_candidate_source_failure_is_charged() {
    use futures::FutureExt;
    let Some(mut f) = LiveFixture::new("control_failure_ownership", false).await else { return; };
    let control = PgPoolOptions::new().max_connections(1)
        .connect_with(f.db.pool.connect_options().as_ref().clone()
            .options([("statement_timeout", "750ms"), ("lock_timeout", "500ms")]))
        .await.unwrap();
    let outcome = std::panic::AssertUnwindSafe(async {
        f.runtime = AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits { warmup_pages_per_turn: 1,
            max_history_bytes: 32 * 1024 * 1024, ..AdaptiveRuntimeLimits::default() });
        let (spec, result) = scoped_profile(f.now, &["BTCUSDT"]);
        sqlx::query("update continuous_generations set spec=$2,result=$3 where id=$1")
            .bind(f.generation).bind(&spec).bind(&result).execute(&f.db.pool).await.unwrap();
        f.tick().await.unwrap();
        let incumbent = f.durable().await;
        let candidate = stage(&f.db.pool, f.slot, &spec, &result).await;
        f.market.journal.lock().unwrap().history_page_limits.insert(1, 1);
        f.runtime.tick_at_on_pools(&f.db.pool, &control, &f.client, &AtomicBool::new(false), f.now).await.unwrap();
        let bytes = f.runtime.retained_profile_bytes();
        let generation_before: Value = sqlx::query_scalar("select jsonb_build_object('attempts',live_init_attempts,'deadline',live_init_deadline,'initialization',live_initialization,'status',live_init_status) from continuous_generations where id=$1")
            .bind(candidate).fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(generation_before["attempts"], 1);
        assert_eq!(generation_before["status"], "running");
        let lane_before: (Option<i64>, Option<i64>, Option<String>, i64) = sqlx::query_as("select slot_id,generation_id,lease_owner,lease_token from adaptive_live_warmup_lane where id=1")
            .fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(lane_before.1, Some(candidate));

        // Three different shared stages, repeated beyond the three-attempt
        // budget. Only these application tables are blocked, never the private
        // supervisor lane, so shared SQL cancellation is NOT real lease loss.
        for (table, lock_timeout) in [("adaptive_profile_handoffs", "500ms"), ("settings", "500ms"), ("continuous_slots", "500ms"), ("settings", "0")] {
            // Last fault targets the 750ms statement deadline rather than the
            // earlier 500ms lock deadline; production settings stay untouched.
            sqlx::query("select set_config('lock_timeout',$1,false)").bind(lock_timeout).execute(&control).await.unwrap();
            let mut held = f.db.pool.begin().await.unwrap();
            sqlx::query(&format!("lock table {table} in access exclusive mode")).execute(&mut *held).await.unwrap();
            let failed = f.runtime.tick_at_on_pools(&f.db.pool, &control, &f.client, &AtomicBool::new(false), f.now).await;
            held.rollback().await.unwrap();
            assert!(failed.is_err(), "injected control lock must actually fail");
            assert!(matches!(failed, Err(setups_worker::WorkerError::LiveControl { .. })), "shared stage owns the typed error, regardless of SQLSTATE");
            let generation_after: Value = sqlx::query_scalar("select jsonb_build_object('attempts',live_init_attempts,'deadline',live_init_deadline,'initialization',live_initialization,'status',live_init_status) from continuous_generations where id=$1")
                .bind(candidate).fetch_one(&f.db.pool).await.unwrap();
            assert_eq!(generation_after, generation_before, "shared {table} failure must not charge/reset/exhaust or move the deadline");
            assert_eq!(f.runtime.retained_profile_bytes(), bytes, "shared failure cannot discard candidate RAM");
            assert_eq!(f.durable().await, incumbent);
            let pointers: (Option<i64>, Option<i64>) = sqlx::query_as("select active_generation_id,pending_generation_id from continuous_slots where id=$1")
                .bind(f.slot).fetch_one(&f.db.pool).await.unwrap();
            assert_eq!(pointers, (Some(f.generation), Some(candidate)));
            let lane_after: (Option<i64>, Option<i64>, Option<String>, i64) = sqlx::query_as("select slot_id,generation_id,lease_owner,lease_token from adaptive_live_warmup_lane where id=1")
                .fetch_one(&f.db.pool).await.unwrap();
            assert_eq!(lane_after, lane_before, "supervision retains the SAME owned attempt");
        }
        sqlx::query("select set_config('lock_timeout','500ms',false)").execute(&control).await.unwrap();
        // Same warmup, now a genuine candidate history HTTP failure: must
        // report retry, release staging and preserve the accepted incumbent.
        f.market.journal.lock().unwrap().history_error = true;
        let error = f.runtime.tick_at_on_pools(&f.db.pool, &control, &f.client, &AtomicBool::new(false), f.now).await.unwrap_err();
        assert!(matches!(error, setups_worker::WorkerError::WarmupFailure { .. }));
        let failed: (String, i32) = sqlx::query_as("select live_init_status,live_init_attempts from continuous_generations where id=$1")
            .bind(candidate).fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(failed, ("retry".into(), 1));
        assert!(f.runtime.retained_profile_bytes() < bytes);
        assert_eq!(f.durable().await, incumbent);
        let lane_owner: Option<String> = sqlx::query_scalar("select lease_owner from adaptive_live_warmup_lane where id=1").fetch_one(&f.db.pool).await.unwrap();
        assert!(lane_owner.is_none());
    }).catch_unwind().await;
    let _ = f.runtime.shutdown_warmup(&control).await;
    control.close().await;
    f.close().await;
    if let Err(error) = outcome { std::panic::resume_unwind(error); }
}

#[tokio::test]
async fn research_hash_and_raw_seeds_are_not_live_admission_conditions() {
    let Some(mut f)=LiveFixture::new("badcandidate",false).await else {return;};
    f.tick().await.unwrap();let before=f.durable().await.0;
    let (spec,mut result)=scoped_profile(f.now,&["BTCUSDT"]);
    result["bootstrap"]["frozenPrefix"]["instruments"][0]["sha256"]="0".repeat(64).into();
    result["bootstrap"]["instruments"][0]["lastRawOpenUnix"]=Value::Null;
    result["bootstrap"]["instruments"][0]["lastRawClusterTime"]=Value::Null;
    let candidate=stage(&f.db.pool,f.slot,&spec,&result).await;
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    let row=sqlx::query("select active_generation_id,pending_generation_id,pending_status,pending_error from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap();
    assert_eq!(row.get::<i64,_>("active_generation_id"),candidate);assert!(row.get::<Option<i64>,_>("pending_generation_id").is_none());
    assert!(row.get::<Option<Value>,_>("pending_error").is_none());
    assert_eq!(sqlx::query_scalar::<_,Value>("select result from continuous_generations where id=$1").bind(candidate).fetch_one(&f.db.pool).await.unwrap(),result);
    assert_eq!(f.durable().await.0,before);
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2").bind(f.slot).bind(f.now+60).fetch_one(&f.db.pool).await.unwrap(),candidate);
    assert_eq!(f.runtime.retained_history_epochs(),1);f.close().await;
}

#[tokio::test]
async fn promotion_cas_conflict_is_reread_and_never_blindly_activates_candidate() {
    let Some(mut f)=LiveFixture::new("promotioncas",false).await else {return;};
    f.tick().await.unwrap();let old=f.durable().await.1.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT","NOTINSTUDYUSDT"]);let candidate=stage(&f.db.pool,f.slot,&spec,&result).await;
    sqlx::raw_sql("create function fixture_cursor_race() returns trigger language plpgsql as $$ begin update adaptive_live_checkpoints set state=jsonb_set(state,'{lastRawClusterTime}','1'::jsonb) where slot_id=new.id and instrument_key='bybit/linear/BTCUSDT'; return new; end $$; create trigger fixture_cursor_race after update of pending_status on continuous_slots for each row when (new.pending_status='ready') execute function fixture_cursor_race();")
        .execute(&f.db.pool).await.unwrap();
    f.tick().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap(),f.generation);
    sqlx::raw_sql("drop trigger fixture_cursor_race on continuous_slots; drop function fixture_cursor_race();").execute(&f.db.pool).await.unwrap();
    sqlx::query("update adaptive_live_checkpoints set state=$2 where slot_id=$1 and instrument_key='bybit/linear/BTCUSDT'").bind(f.slot).bind(&old.state).execute(&f.db.pool).await.unwrap();
    f.tick().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap(),candidate);
    f.close().await;
}

#[tokio::test]
async fn pending_promotes_explicit_candidate_with_union_absence_and_reuses_one_epoch_across_replacements() {
    let Some(mut f)=LiveFixture::new("promotion",false).await else {return;};
    let sibling:i64=sqlx::query_scalar("select max(id) from continuous_slots").fetch_one(&f.db.pool).await.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT"]);activate(&f.db.pool,sibling,&spec,&result).await;
    f.tick().await.unwrap();let original=f.durable().await.0;
    let mut final_generation=0;
    for round in 0..4 {
        let scope=if round%2==0 {vec!["BTCUSDT","EXTRA4USDT","EXTRA5USDT","EXTRA6USDT","EXTRA7USDT","EXTRA8USDT","EXTRA9USDT"]}
            else {vec!["BTCUSDT","NOTINSTUDYUSDT"]};
        let (spec,result)=scoped_profile(f.now,&scope);
        final_generation=stage(&f.db.pool,f.slot,&spec,&result).await;
        for _ in 0..10 {
            f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
            let active:i64=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap();
            if active==final_generation {break;}
        }
        let row=sqlx::query("select active_generation_id,pending_generation_id,live_watermark from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(row.get::<i64,_>("active_generation_id"),final_generation);
        assert!(row.get::<Option<i64>,_>("pending_generation_id").is_none());assert_eq!(row.get::<i64,_>("live_watermark"),f.now);
        assert_eq!(f.runtime.retained_history_epochs(),scope.len(),"drained old-only rings and all duplicate staging epochs must be released");
        assert!(f.runtime.peak_staging_epochs()<=4);assert!(f.runtime.retained_history_bytes()<4*1024*1024);
        assert_eq!(f.durable().await.0,original,"muted warmup/replacement must never republish history");
        let checkpoints:Vec<String>=sqlx::query_scalar("select instrument_key from adaptive_live_checkpoints where slot_id=$1 order by instrument_key")
            .bind(f.slot).fetch_all(&f.db.pool).await.unwrap();
        let mut wanted:Vec<_>=scope.iter().map(|symbol|format!("bybit/linear/{symbol}")).collect();wanted.sort();assert_eq!(checkpoints,wanted);
    }
    // Old owns <=W; only the promoted generation owns the next real close.
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    let generations:Vec<i64>=sqlx::query_scalar("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2")
        .bind(f.slot).bind(f.now+60).fetch_all(&f.db.pool).await.unwrap();
    assert_eq!(generations,vec![final_generation,final_generation]);
    assert_eq!(continuous::get_adaptive_checkpoint(&f.db.pool,sibling,"bybit/linear/BTCUSDT").await.unwrap().unwrap().state["nextOpenUnix"],f.now+60);
    f.close().await;
}

#[tokio::test]
async fn mixed_scope_fifth_ready_activates_and_waiting_listing_joins_without_back_publication() {
    let Some(db)=Database::new("mixed_scope").await else {return;};configure(&db.pool).await;
    let now=chrono::Utc::now().timestamp().div_euclid(60)*60;
    let scope=["EXTRA4USDT","EXTRA5USDT","EXTRA6USDT","EXTRA7USDT","EXTRA8USDT","EXTRA9USDT","MISSINGUSDT","DELISTUSDT"];
    let (spec,result)=scoped_profile(now,&scope);
    let slot:i64=sqlx::query_scalar("select min(id) from continuous_slots").fetch_one(&db.pool).await.unwrap();
    let candidate=stage(&db.pool,slot,&spec,&result).await;
    let market=Market::new(now);
    {
        let mut journal=market.journal.lock().unwrap();
        for id in 4..=7 {journal.ends.insert(id,now-600);}
        journal.starts.insert(9,now-120);
    }
    let (url,server)=spawn_market(market.clone()).await;
    let client=setups_mdclient::MarketDataClient::new(url,"fixture");
    let limits=AdaptiveRuntimeLimits {max_history_bytes:32*1024*1024,max_symbols:10,max_profile_bytes:4*1024*1024,..AdaptiveRuntimeLimits::default()};
    let mut runtime=AdaptiveLiveRuntime::new(limits.clone());
    for _ in 0..12 {
        runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),now+5).await.unwrap();
        if !continuous::active_adaptive_slots(&db.pool,"admin").await.unwrap().is_empty() {break;}
    }
    let active=continuous::active_adaptive_slots(&db.pool,"admin").await.unwrap().remove(0);
    assert_eq!(active.generation_id,candidate,"four stale staging rings cannot starve the fifth ready symbol");
    assert!(runtime.peak_staging_epochs()<=4);
    assert_eq!(active.live_readiness.len(),scope.len(),"never trim the configured universe");
    assert_eq!(active.live_readiness.iter().filter(|entry|entry.status=="ready").count(),1);
    for (symbol,reason) in [("EXTRA4USDT","waiting_tail"),("EXTRA9USDT","insufficient_history"),("MISSINGUSDT","unavailable_catalog"),("DELISTUSDT","not_listed")] {
        let entry=active.live_readiness.iter().find(|entry|entry.instrument_key.ends_with(&format!("/{symbol}"))).unwrap();
        assert_eq!(entry.status,"waiting");assert_eq!(entry.reason.as_deref(),Some(reason));
        assert_eq!(entry.publication_floor_close_unix,now);
    }
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_live_checkpoints where slot_id=$1").bind(slot).fetch_one(&db.pool).await.unwrap(),1);
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&db.pool).await.unwrap(),0);
    assert_eq!(sqlx::query_scalar::<_,Value>("select result from continuous_generations where id=$1").bind(candidate).fetch_one(&db.pool).await.unwrap(),result);
    let initialization=active.live_initialization.unwrap();
    // A no-checkpoint waiting instrument must remain schedulable after crash.
    runtime=AdaptiveLiveRuntime::new(limits.clone());
    {
        let mut journal=market.journal.lock().unwrap();journal.starts.insert(9,now-2*86400);
        journal.ends.insert(9,now+60);journal.available_through=Some(now+60);
    }
    // Cold recovery is time-sliced; retry at the same observation until this
    // waiting instrument joins, without advancing its publication frontier.
    for _ in 0..12 {
        runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),now+65).await.unwrap();
        let active=continuous::active_adaptive_slots(&db.pool,"admin").await.unwrap().remove(0);
        if active.live_readiness.iter().any(|entry|entry.instrument_key=="bybit/linear/EXTRA9USDT" && entry.status=="ready") {break;}
    }
    let active=continuous::active_adaptive_slots(&db.pool,"admin").await.unwrap().remove(0);
    assert_eq!(active.live_initialization.as_ref(),Some(&initialization),"restart must not move the live origin");
    let joined=active.live_readiness.iter().find(|entry|entry.instrument_key=="bybit/linear/EXTRA9USDT").unwrap();
    assert_eq!(joined.status,"ready");assert_eq!(joined.publication_floor_close_unix,now+60);
    assert_eq!(continuous::get_adaptive_checkpoint(&db.pool,slot,"bybit/linear/EXTRA9USDT").await.unwrap().unwrap().state["nextOpenUnix"],now+60);
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where symbol='EXTRA9USDT'").fetch_one(&db.pool).await.unwrap(),0);
    for target in [now+120,now+180] {
        {let mut journal=market.journal.lock().unwrap();journal.ends.insert(9,target);journal.available_through=Some(target);}
        runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),target+5).await.unwrap();
        runtime=AdaptiveLiveRuntime::new(limits.clone());
        runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),target+10).await.unwrap();
    }
    let closes:Vec<i64>=sqlx::query_scalar("select extract(epoch from close_time)::bigint from live_setups where symbol='EXTRA9USDT' order by close_time").fetch_all(&db.pool).await.unwrap();
    assert_eq!(closes,vec![now+120,now+180],"join and restart preserve the durable floor and emit each fresh signal once");
    assert!(runtime.retained_history_bytes()<32*1024*1024);
    server.abort();let _=server.await;db.close().await;
}

#[tokio::test]
async fn actual_legacy_migration_restores_incumbent_and_sibling_without_duplicate_effects() {
    let Some(mut f)=LiveFixture::new("migrated_active",false).await else {return;};
    let sibling:i64=sqlx::query_scalar("select max(id) from continuous_slots").fetch_one(&f.db.pool).await.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT"]);activate(&f.db.pool,sibling,&spec,&result).await;
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    let history:Value=sqlx::query_scalar("select coalesce(jsonb_agg(to_jsonb(s) order by id),'[]') from live_setups s").fetch_one(&f.db.pool).await.unwrap();
    let checkpoints:Value=sqlx::query_scalar("select jsonb_agg(to_jsonb(c) order by slot_id,instrument_key) from adaptive_live_checkpoints c").fetch_one(&f.db.pool).await.unwrap();
    let research:Value=sqlx::query_scalar("select jsonb_agg(jsonb_build_object('id',id,'spec',spec,'result',result) order by id) from continuous_generations").fetch_one(&f.db.pool).await.unwrap();
    // Recreate the actual shipped pre-0016 schema/state, then execute the real
    // migration. Neither a hand-built DTO nor anchor-only SQL is sufficient.
    sqlx::raw_sql("alter table continuous_generations drop column live_initialization,drop column live_readiness,drop column live_init_attempts,drop column live_init_status,drop column live_init_deadline,drop column live_init_next_attempt_at,drop column live_init_error; delete from kysely_migration where name='0016_independent_live_initialization.sql';")
        .execute(&f.db.pool).await.unwrap();
    setups_db::migrate::ensure_migrations(&f.db.pool).await.unwrap();
    f.runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits {max_history_bytes:32*1024*1024,max_symbols:10,max_profile_bytes:4*1024*1024,..AdaptiveRuntimeLimits::default()});
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    assert_eq!(f.runtime.retained_history_epochs(),1);
    assert_eq!(sqlx::query_scalar::<_,Value>("select coalesce(jsonb_agg(to_jsonb(s) order by id),'[]') from live_setups s").fetch_one(&f.db.pool).await.unwrap(),history);
    assert_eq!(sqlx::query_scalar::<_,Value>("select jsonb_agg(to_jsonb(c) order by slot_id,instrument_key) from adaptive_live_checkpoints c").fetch_one(&f.db.pool).await.unwrap(),checkpoints);
    assert_eq!(sqlx::query_scalar::<_,Value>("select jsonb_agg(jsonb_build_object('id',id,'spec',spec,'result',result) order by id) from continuous_generations").fetch_one(&f.db.pool).await.unwrap(),research);
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    let count=sqlx::query_scalar::<_,i64>("select count(*) from live_setups where extract(epoch from close_time)::bigint=$1").bind(f.now+60).fetch_one(&f.db.pool).await.unwrap();
    assert_eq!(count,2,"both migrated incumbent and sibling continue exactly once");
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+66).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where extract(epoch from close_time)::bigint=$1").bind(f.now+60).fetch_one(&f.db.pool).await.unwrap(),2);
    f.close().await;
}

#[tokio::test]
async fn source_timeout_is_a_released_retryable_error_not_a_waiting_data_success() {
    let Some(db)=Database::new("source_timeout").await else {return;};configure(&db.pool).await;
    let now=chrono::Utc::now().timestamp().div_euclid(60)*60;
    let (spec,result)=scoped_profile(now,&["BTCUSDT"]);
    let slot:i64=sqlx::query_scalar("select min(id) from continuous_slots").fetch_one(&db.pool).await.unwrap();
    let generation=stage(&db.pool,slot,&spec,&result).await;
    let market=Market::new(now);market.journal.lock().unwrap().history_error=true;
    let (url,server)=spawn_market(market).await;let client=setups_mdclient::MarketDataClient::new(url,"fixture");
    let mut runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits {max_history_bytes:8*1024*1024,..AdaptiveRuntimeLimits::default()});
    assert!(runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),now).await.is_err());
    assert!(continuous::active_adaptive_slots(&db.pool,"admin").await.unwrap().is_empty());
    let row=sqlx::query("select live_init_status,live_init_attempts,live_readiness from continuous_generations where id=$1").bind(generation).fetch_one(&db.pool).await.unwrap();
    assert_eq!(row.get::<String,_>("live_init_status"),"retry");assert_eq!(row.get::<i32,_>("live_init_attempts"),1);
    assert_eq!(row.get::<Value,_>("live_readiness"),json!([]));
    assert!(sqlx::query_scalar::<_,Option<String>>("select lease_owner from adaptive_live_warmup_lane where id=1").fetch_one(&db.pool).await.unwrap().is_none());
    assert_eq!(runtime.retained_history_bytes(),0);
    server.abort();let _=server.await;db.close().await;
}

#[tokio::test]
async fn replacement_retires_delisted_old_only_cursor_without_faking_frontier() {
    let Some(mut f)=LiveFixture::new("retired_old_only",false).await else {return;};
    f.tick().await.unwrap();let history=f.durable().await.0;
    let retained=json!({"generationId":f.generation,"nextOpenUnix":f.now-600,"lastRawOpenUnix":null,"lastRawClusterTime":null});
    sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state) values($1,'bybit/linear/DELISTUSDT',$2,$3)")
        .bind(f.slot).bind(f.generation).bind(&retained).execute(&f.db.pool).await.unwrap();
    sqlx::raw_sql("create table fixture_retired(state jsonb); create function fixture_retired_cursor() returns trigger language plpgsql as $$ begin if old.instrument_key='bybit/linear/DELISTUSDT' then insert into fixture_retired values(old.state); end if; return old; end $$; create trigger fixture_retired before delete on adaptive_live_checkpoints for each row execute function fixture_retired_cursor();")
        .execute(&f.db.pool).await.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT"]);let candidate=stage(&f.db.pool,f.slot,&spec,&result).await;
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    let active=continuous::active_adaptive_slots(&f.db.pool,"admin").await.unwrap().remove(0);
    assert_eq!(active.generation_id,candidate);assert_eq!(active.live_readiness.len(),1);
    assert_eq!(active.live_readiness[0].instrument_key,"bybit/linear/BTCUSDT");
    assert_eq!(sqlx::query_scalar::<_,Value>("select state from fixture_retired").fetch_one(&f.db.pool).await.unwrap(),retained,"exact old cursor is retired, not advanced through absent candles");
    assert!(continuous::get_adaptive_checkpoint(&f.db.pool,f.slot,"bybit/linear/DELISTUSDT").await.unwrap().is_none());
    assert_eq!(f.durable().await.0,history);
    f.close().await;
}

#[tokio::test]
async fn replacement_preserves_a_waiting_sibling_and_does_not_publish_its_warmup() {
    let Some(mut f)=LiveFixture::new("waiting_sibling",false).await else {return;};
    let sibling:i64=sqlx::query_scalar("select max(id) from continuous_slots").fetch_one(&f.db.pool).await.unwrap();
    let (mut spec,mut result)=scoped_profile(f.now,&["BTCUSDT"]);
    let mut params=params();if let AlgorithmParams::Spike(p)=&mut params {p.baseline_long_days=2;}
    spec["algorithmParams"]=serde_json::to_value(&params).unwrap();result["best"]["params"]=spec["algorithmParams"].clone();
    activate(&f.db.pool,sibling,&spec,&result).await;
    sqlx::query("update continuous_generations set live_readiness=jsonb_set(jsonb_set(live_readiness,'{0,status}','\"waiting\"'),'{0,reason}','\"insufficient_history\"') where id=(select active_generation_id from continuous_slots where id=$1)")
        .bind(sibling).execute(&f.db.pool).await.unwrap();
    f.market.journal.lock().unwrap().starts.insert(1,f.now-86400-120);
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now).await.unwrap();
    let (spec,result)=scoped_profile(f.now,&["BTCUSDT"]);let candidate=stage(&f.db.pool,f.slot,&spec,&result).await;
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+5).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_slots where id=$1").bind(f.slot).fetch_one(&f.db.pool).await.unwrap(),candidate);
    {let mut journal=f.market.journal.lock().unwrap();journal.available_through=Some(f.now+60);journal.repair(f.now);}
    f.runtime.tick_at(&f.db.pool,&f.client,&AtomicBool::new(false),f.now+65).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where adaptive_slot_id=$1").bind(sibling).fetch_one(&f.db.pool).await.unwrap(),0);
    assert!(continuous::get_adaptive_checkpoint(&f.db.pool,sibling,"bybit/linear/BTCUSDT").await.unwrap().is_none());
    assert_eq!(sqlx::query_scalar::<_,i64>("select adaptive_generation_id from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2").bind(f.slot).bind(f.now+60).fetch_one(&f.db.pool).await.unwrap(),candidate);
    assert_eq!(f.runtime.retained_history_epochs(),1);
    f.close().await;
}

pub async fn live_during_cold(acquire: setups_worker::live::TryLiveExtra) {
    let now = chrono::Utc::now().timestamp().div_euclid(60)*60;
    let scope: Vec<_> = (4..12).map(|id| format!("EXTRA{id}USDT")).collect();
    let names: Vec<_> = scope.iter().map(String::as_str).collect();
    let mut baseline = None;
    for parallel in [false, true, true, false] {
        let db = Database::new("busy_live").await.unwrap();
        configure(&db.pool).await;
        let (hot,cold):(i64,i64) = sqlx::query_as("select min(id),max(id) from continuous_slots").fetch_one(&db.pool).await.unwrap();
        let (spec,result) = scoped_profile(now, &["BTCUSDT"]);
        activate(&db.pool,hot,&spec,&result).await;
        let market = Market::new(now - 6*86400);
        market.journal.lock().unwrap().available_through = Some(now);
        let routes = Router::new().route("/v1/collection-targets", get(|| async {
            Json(json!({"onlyMissingSupported":true,"nextAfterInstrumentId":null,
                "targets":(1..12).map(|id|json!({"instrumentId":id,"enabled":true})).collect::<Vec<_>>()}))
        }));
        let (url,server) = spawn_market_with_routes(market.clone(), routes).await;
        let client = setups_mdclient::MarketDataClient::new(url,"fixture");
        let mut runtime = AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
        if parallel { runtime = runtime.with_extra_workers(acquire); }
        let stopped = AtomicBool::new(false);
        runtime.tick_at(&db.pool,&client,&stopped,now+5).await.unwrap();
        assert_eq!(continuous::get_adaptive_checkpoint(&db.pool,hot,"bybit/linear/BTCUSDT").await.unwrap().unwrap().state["nextOpenUnix"],now);
        let (mut spec,mut result) = scoped_profile(now,&names);
        let mut long = params();
        if let AlgorithmParams::Spike(p) = &mut long { p.baseline_long_days = 8; }
        spec["algorithmParams"] = json!(long);
        result["best"]["params"] = json!(long);
        activate(&db.pool,cold,&spec,&result).await;
        sqlx::query("update continuous_generations set live_initialization=jsonb_set(live_initialization,'{detectorFromOpenUnix}',to_jsonb($2::bigint)) where id=(select active_generation_id from continuous_slots where id=$1)")
            .bind(cold).bind(now-8*86400-3600).execute(&db.pool).await.unwrap();
        market.journal.lock().unwrap().cold_arrival = Some((now+60,None));
        let start = std::time::Instant::now();
        let scan = async {
            runtime.tick_at(&db.pool,&client,&stopped,now+5).await.unwrap();
            for _ in 0..12 {
                runtime.tick_at(&db.pool,&client,&stopped,now+65).await.unwrap();
                let n:i64 = sqlx::query_scalar("select count(*) from adaptive_live_checkpoints where slot_id=$1 and (state->>'nextOpenUnix')::bigint=$2").bind(cold).bind(now+60).fetch_one(&db.pool).await.unwrap();
                if n == 8 { return start.elapsed().as_millis(); }
            }
            panic!("cold cohort did not advance");
        };
        let reader = db.pool.clone();
        let observed_market = market.clone();
        let observe = tokio::spawn(async move {
            loop {
                if sqlx::query_scalar::<_,bool>("select exists(select 1 from live_setups where adaptive_slot_id=$1 and close_time=to_timestamp($2))").bind(hot).bind((now+60) as f64).fetch_one(&reader).await.unwrap() {
                    return observed_market.journal.lock().unwrap().cold_arrival.unwrap().1.unwrap().elapsed().as_millis();
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        });
        let (total,lag) = tokio::time::timeout(std::time::Duration::from_secs(40),async { tokio::join!(scan,observe) }).await.unwrap();
        let lag = lag.unwrap();
        let full = market.journal.lock().unwrap().full_pages;
        assert_eq!(full,16);
        let signals:Vec<Value> = sqlx::query_scalar("select jsonb_build_array(symbol,close_time,close_price,recommendation) from live_setups where close_time=to_timestamp($1) order by symbol").bind((now+60) as f64).fetch_all(&db.pool).await.unwrap();
        assert_eq!(signals.len(),9);
        assert_eq!(&signals,baseline.get_or_insert_with(||signals.clone()));
        eprintln!("BUSY_PROBE parallel={parallel} full={full} pairs={} total_ms={total} lag_ms={lag}",runtime.warm_pairs());
        server.abort();let _=server.await;db.close().await;
    }
}

pub async fn compare_cold(acquire: setups_worker::live::TryLiveExtra) {
    cold_runs(acquire, &[false,true,true,false,false,true], |_, _| ()).await;
}

pub async fn cold_runs<T>(acquire: setups_worker::live::TryLiveExtra, modes: &[bool], mut reserve: impl FnMut(usize, Arc<Mutex<Vec<i64>>>) -> T) -> Vec<usize> {
    let mut pairs = Vec::new();
    let now = chrono::Utc::now().timestamp().div_euclid(60)*60;
    let scope: Vec<_> = (4..20).map(|id| format!("EXTRA{id}USDT")).collect();
    let names: Vec<_> = scope.iter().map(String::as_str).collect();
    let (spec, result) = scoped_profile(now, &names);
    let mut baseline = None;
    for (run, &parallel) in modes.iter().enumerate() {
        let db = Database::new("cold_probe").await.unwrap();
        configure(&db.pool).await;
        let slot:i64=sqlx::query_scalar("select min(id) from continuous_slots").fetch_one(&db.pool).await.unwrap();
        activate(&db.pool,slot,&spec,&result).await;
        let market = Market::new(now);
        market.journal.lock().unwrap().history_page_limits.extend((4..20).map(|id|(id,512)));
        let routes = Router::new().route("/v1/collection-targets", get(|| async {
            Json(json!({"onlyMissingSupported":true,"nextAfterInstrumentId":null,
                "targets":(4..20).map(|id|json!({"instrumentId":id,"enabled":true})).collect::<Vec<_>>()}))
        }));
        let (url,server)=spawn_market_with_routes(market.clone(), routes).await;
        let client=setups_mdclient::MarketDataClient::new(url,"fixture");
        let mut runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
        if parallel { runtime=runtime.with_extra_workers(acquire); }
        let stopped=AtomicBool::new(false);
        let reservation = reserve(run, market.reads.clone());
        let start=std::time::Instant::now();
        for _ in 0..16 {
            runtime.tick_at(&db.pool,&client,&stopped,now+5).await.unwrap();
            if sqlx::query_scalar::<_,i64>("select count(*) from adaptive_live_checkpoints").fetch_one(&db.pool).await.unwrap()==16 {break;}
        }
        let cold=start.elapsed().as_millis();
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_live_checkpoints").fetch_one(&db.pool).await.unwrap(),16);
        let reads=market.reads.lock().unwrap().len();
        assert_eq!(reads, 96);
        market.journal.lock().unwrap().available_through=Some(now+60);
        let start=std::time::Instant::now();
        runtime.tick_at(&db.pool,&client,&stopped,now+65).await.unwrap();
        let hot=start.elapsed().as_millis();
        let cursors:Value=sqlx::query_scalar("select jsonb_object_agg(instrument_key,state) from adaptive_live_checkpoints").fetch_one(&db.pool).await.unwrap();
        let signals:Vec<Value>=sqlx::query_scalar("select jsonb_build_array(symbol,close_time,close_price,recommendation) from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2 order by symbol").bind(slot).bind(now+60).fetch_all(&db.pool).await.unwrap();
        assert_eq!(signals.len(),16);
        assert_eq!(cursors.as_object().unwrap().len(),16);
        let snapshot=(cursors,signals);
        assert_eq!(&snapshot,baseline.get_or_insert_with(||snapshot.clone()));
        eprintln!("COLD_PROBE parallel={parallel} reads={reads} cold_ms={cold} hot_ms={hot} pairs={}",runtime.warm_pairs());
        pairs.push(runtime.warm_pairs() as usize);
        drop(reservation);
        server.abort();let _=server.await;db.close().await;
    }
    pairs
}

#[tokio::test]
async fn hot_microbatches_and_delayed_join_cohort_keep_servicing_ready_instrument() {
    let Some(db)=Database::new("bounded_hot_join").await else {return;};configure(&db.pool).await;
    let now=chrono::Utc::now().timestamp().div_euclid(60)*60;
    let mut scope=vec!["BTCUSDT".to_string()];scope.extend((4..44).map(|id|format!("EXTRA{id}USDT")));
    let names:Vec<_>=scope.iter().map(String::as_str).collect();
    let (spec,result)=scoped_profile(now,&names);
    let slot:i64=sqlx::query_scalar("select min(id) from continuous_slots").fetch_one(&db.pool).await.unwrap();
    activate(&db.pool,slot,&spec,&result).await;
    let generation:i64=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1").bind(slot).fetch_one(&db.pool).await.unwrap();
    let market=Market::new(now);let (url,server)=spawn_market(market.clone()).await;
    let client=setups_mdclient::MarketDataClient::new(url,"fixture");
    let mut runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits {max_history_bytes:128*1024*1024,max_symbols:64,
        max_profile_bytes:32*1024*1024,..AdaptiveRuntimeLimits::default()});
    for _ in 0..16 {
        runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),now+5).await.unwrap();
        let count:i64=sqlx::query_scalar("select count(*) from adaptive_live_checkpoints where slot_id=$1").bind(slot).fetch_one(&db.pool).await.unwrap();
        if count==41 {break;}
    }
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_live_checkpoints where slot_id=$1").bind(slot).fetch_one(&db.pool).await.unwrap(),41);
    // Statement-level instrumentation distinguishes a genuine multirow commit
    // from 41 ordinary transactions without a wall-clock performance assertion.
    sqlx::raw_sql("create table fixture_hot_calls(id bigserial); create function fixture_hot_call() returns trigger language plpgsql as $$ begin insert into fixture_hot_calls default values; return null; end $$; create trigger fixture_hot_call after insert on adaptive_live_checkpoints for each statement execute function fixture_hot_call();")
        .execute(&db.pool).await.unwrap();
    settings_set(&db.pool,"algorithm:price_volume_spike",&json!({"enabled":false,"externalName":"Captured batch name"})).await.unwrap();
    market.journal.lock().unwrap().available_through=Some(now+60);
    runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),now+65).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from fixture_hot_calls").fetch_one(&db.pool).await.unwrap(),2,
        "41 hot symbols require two 32-instrument microbatches, not 41 transactions");
    let rows=sqlx::query("select external_name,recommendation from live_setups where adaptive_slot_id=$1 and extract(epoch from close_time)::bigint=$2")
        .bind(slot).bind(now+60).fetch_all(&db.pool).await.unwrap();
    assert_eq!(rows.len(),41);
    for row in rows {assert_eq!(row.get::<String,_>("external_name"),"Captured batch name");assert_eq!(row.get::<Value,_>("recommendation")["externalName"],"Captured batch name");}
    runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),now+66).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from fixture_hot_calls").fetch_one(&db.pool).await.unwrap(),2,"unchanged hot polls do not write checkpoints");
    // Own-fixture operational state: a large cohort is warm in RAM but waiting
    // for its fenced join. A delay on each readiness write reproduces the old
    // monopolizing loop. Assertions use counts/progress, not timing thresholds.
    sqlx::query("update continuous_generations set live_readiness=(select jsonb_agg(case when e->>'instrumentKey'='bybit/linear/BTCUSDT' then e else e||'{\"status\":\"waiting\",\"reason\":\"waiting_tail\"}'::jsonb end) from jsonb_array_elements(live_readiness) e) where id=$1")
        .bind(generation).execute(&db.pool).await.unwrap();
    sqlx::raw_sql("create function fixture_slow_join() returns trigger language plpgsql as $$ begin if new.live_readiness is distinct from old.live_readiness then perform pg_sleep(0.02); end if; return new; end $$; create trigger fixture_slow_join before update of live_readiness on continuous_generations for each row execute function fixture_slow_join();")
        .execute(&db.pool).await.unwrap();
    let mut previous=1i64;let mut complete=false;
    for turn in 2..=49 {
        let target=now+turn*60;
        market.journal.lock().unwrap().available_through=Some(target);
        runtime.tick_at(&db.pool,&client,&AtomicBool::new(false),target+5).await.unwrap();
        let ready:i64=sqlx::query_scalar("select count(*) from continuous_generations g cross join lateral jsonb_array_elements(g.live_readiness) e where g.id=$1 and e->>'status'='ready'")
            .bind(generation).fetch_one(&db.pool).await.unwrap();
        assert!(ready>previous && ready-previous<=8,"join quantum must make progress without draining the entire cohort: previous={previous}, ready={ready}");
        assert_eq!(continuous::get_adaptive_checkpoint(&db.pool,slot,"bybit/linear/BTCUSDT").await.unwrap().unwrap().state["nextOpenUnix"],target,
            "the ready instrument must be serviced between delayed join quanta");
        previous=ready;if ready==41 {complete=true;break;}
    }
    assert!(complete,"persistent join cursor must eventually reach the last waiting symbol");
    assert!(runtime.retained_history_bytes()<128*1024*1024);
    server.abort();let _=server.await;db.close().await;
}
