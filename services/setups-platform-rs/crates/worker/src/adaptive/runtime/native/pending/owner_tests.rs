//! Actual Warmup adoption -> MarketSource HTTP -> page/commit -> durable ACK ->
//! paid permit credit. Detailed DB-only corruption cases live in the engine seam.
use super::*;
use axum::{
    Json, Router,
    extract::Query,
    routing::{get, post},
};
use engine::{
    VerifiedSource,
    tests::{Source, accepted},
};
use futures::FutureExt;
use serde::Deserialize;
use setups_mdclient::TailReadGuardQuery;
use setups_replay::{OhlcBarDto, OhlcSource, OhlcSourceQuery};
use sqlx::Connection;
use std::sync::atomic::AtomicUsize;

#[path = "recovery_tests.rs"]
mod recovery_tests;

#[path = "custody_tests.rs"]
mod custody_tests;

#[path = "stopped_binding_tests.rs"]
mod stopped_binding_tests;

#[path = "combined_tests.rs"]
mod combined_tests;

#[path = "strong_tests.rs"]
mod strong_tests;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PageQuery {
    instrument_id: i64,
    from_unix: i64,
    to_unix: i64,
    after_unix: Option<i64>,
    limit: Option<u32>,
}
fn candle(bar: OhlcBarDto, instrument_id: i64) -> Value {
    let value = serde_json::to_value(bar).unwrap();
    json!({"instrumentId":instrument_id,"source":"bybit","openTimeUnix":value["openTimeUnix"],
        "open":value["close"],"high":value["high"],"low":value["low"],"close":value["close"],
        "volume":"1","quoteTurnover":"1"})
}
struct MdFixture {
    client: MarketDataClient,
    source: Arc<Source>,
    waiting_source: Arc<Source>,
    pages: Arc<AtomicUsize>,
    guards: Arc<AtomicUsize>,
    invalid_guard: Arc<AtomicBool>,
    guard_delay_ms: Arc<AtomicUsize>,
    catalog_fault: Arc<AtomicUsize>,
    guard_queries: Arc<std::sync::Mutex<Vec<Value>>>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    server: Option<tokio::task::JoinHandle<()>>,
}
impl MdFixture {
    async fn new(base: i64) -> Self {
        Self::with_waiting(base, false).await
    }
    async fn with_waiting(base: i64, listed_waiting: bool) -> Self {
        Self::with_shape(base, listed_waiting, true).await
    }
    async fn with_shape(base: i64, listed_waiting: bool, short_waiting: bool) -> Self {
        let source = Arc::new(Source::new(base));
        let waiting = Arc::new(Source::new(if short_waiting { base + 3540 } else { base }));
        let pages = Arc::new(AtomicUsize::new(0));
        let guards = Arc::new(AtomicUsize::new(0));
        let page_source = source.clone();
        let guard_source = source.clone();
        let page_waiting = waiting.clone();
        let guard_waiting = waiting.clone();
        let invalid_guard = Arc::new(AtomicBool::new(false));
        let invalid = invalid_guard.clone();
        let guard_delay_ms=Arc::new(AtomicUsize::new(0));let delay=guard_delay_ms.clone();
        let catalog_fault=Arc::new(AtomicUsize::new(0));let catalog_mode=catalog_fault.clone();
        let guard_queries=Arc::new(std::sync::Mutex::new(Vec::new()));let queries_seen=guard_queries.clone();
        let page_calls = pages.clone();
        let guard_calls = guards.clone();
        let mut listing=vec![json!({"id":1,"exchange":"bybit","category":"linear","symbol":"TEST","status":"active"})];
        if listed_waiting {listing.push(json!({"id":2,"exchange":"bybit","category":"linear","symbol":"OTHER","status":"active"}));}
        let app=Router::new()
            .route("/v1/instruments",get(move ||{let mut listing=listing.clone();let mode=catalog_mode.load(Ordering::SeqCst);async move {match mode {1=>listing[0]["symbol"]=json!("RELISTED"),2=>{listing.remove(0);},3=>listing.push(listing[0].clone()),4=>{listing.iter_mut().find(|row|row["symbol"]=="OTHER").unwrap()["symbol"]=json!("RELISTED");},5=>listing.push(json!({"id":3,"exchange":"bybit","category":"linear","symbol":"NEW","status":"active"})),6|7=>listing.push(json!({"id":3,"exchange":"bybit","category":"linear","symbol":if mode==6 {"MISSING"}else{"missing"},"status":"inactive"})),_=>{}}let mut body=json!({"instruments":listing});if mode==8 {body["nextCursor"]=json!("more");}Json(body)}}))
            .route("/v1/candles",get(move |Query(query):Query<PageQuery>| {
                let source=if matches!(query.instrument_id,1|3) {page_source.clone()}else{assert_eq!(query.instrument_id,2);page_waiting.clone()};let calls=page_calls.clone();
                async move {
                    assert!(calls.fetch_add(1,Ordering::SeqCst)<16);
                    let page=source.read(&OhlcSourceQuery {from_unix:query.from_unix,to_unix:query.to_unix,
                        after_unix:query.after_unix,limit:query.limit}).await.unwrap();
                    Json(json!({"candles":page.bars.into_iter().map(|bar|candle(bar,query.instrument_id)).collect::<Vec<_>>(),"nextCursorUnix":page.next_cursor_unix}))
                }
            }))
            .route("/v1/candles/tail-batch",post(move |Json(request):Json<Value>| {
                let id=request["instrumentIds"][0].as_i64().unwrap();
                let source=if matches!(id,1|3) {guard_source.clone()}else{assert_eq!(id,2);guard_waiting.clone()};let calls=guard_calls.clone();let invalid=invalid.clone();let delay=delay.clone();let seen=queries_seen.clone();
                async move {
                    assert!(calls.fetch_add(1,Ordering::SeqCst)<128);assert_eq!(request["instrumentIds"],json!([id]));
                    let queries:Vec<TailReadGuardQuery>=serde_json::from_value(request["readGuards"].clone()).unwrap();
                    assert_eq!(queries.len(),1);
                    let from=request["fromUnix"].as_i64().unwrap();let to=request["toUnix"].as_i64().unwrap();
                    let record={let mut rows=seen.lock().unwrap();assert!(rows.len()<128);rows.push(json!({"query":queries[0],"cutoff":to}));rows.len()-1};
                    let ms=delay.load(Ordering::SeqCst);if ms>0 {tokio::time::sleep(Duration::from_millis(ms as u64)).await;}
                    let mut observation=source.observe(&queries[0],to).await.unwrap();
                    if invalid.load(Ordering::SeqCst) {observation.guard.status=setups_mdclient::TailReadGuardStatus::Invalid;}
                    seen.lock().unwrap()[record]["returnedToken"]=json!(observation.guard.token);
                    let page=source.read(&OhlcSourceQuery {from_unix:from,to_unix:to,after_unix:None,limit:Some(1000)}).await.unwrap();
                    let rows=page.bars.into_iter().map(|bar|candle(bar,id)).collect::<Vec<_>>();
                    let mut missing=Vec::new();let mut cursor=from;let mut contiguous=None;
                    for row in &rows {
                        let open=row["openTimeUnix"].as_i64().unwrap();
                        if cursor<open {missing.push(json!({"fromUnix":cursor,"toUnix":open}));}
                        if missing.is_empty() {contiguous=Some(open);}
                        cursor=open+60;
                    }
                    if cursor<to {missing.push(json!({"fromUnix":cursor,"toUnix":to}));}
                    Json(json!({"checkedAt":"native-owner-fixture","instruments":[{"instrumentId":id,"status":"known",
                        "earliestStoredOpenTimeUnix":observation.earliest_open,
                        "latestStoredOpenTimeUnix":rows.last().map(|row|row["openTimeUnix"].as_i64().unwrap()),
                        "contiguousThroughOpenTimeUnix":contiguous,"missingRanges":missing,"candles":rows,"readGuard":observation.guard}]}))
                }
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = MarketDataClient::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "native-owner-fixture",
        );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        Self {
            client,
            source,
            waiting_source:waiting,
            pages,
            guards,
            invalid_guard,
            guard_delay_ms,
            catalog_fault,
            guard_queries,
            stop: Some(stop),
            server: Some(server),
        }
    }
    async fn close(&mut self) -> bool {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let Some(mut server) = self.server.take() else {
            return true;
        };
        match tokio::time::timeout(Duration::from_secs(2), &mut server).await {
            Ok(result) => {
                result.unwrap();
                true
            }
            Err(_) => {
                server.abort();
                let _ = server.await;
                false
            }
        }
    }
}
impl Drop for MdFixture {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}

async fn claim_snapshot(pool: &PgPool, generation: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('attempt',g.live_init_attempts,'deadline',g.live_init_deadline,'initializer',g.live_initialization,'slot',w.slot_id,'generation',w.generation_id,'worker',w.lease_owner,'token',w.lease_token) from continuous_generations g cross join adaptive_live_warmup_lane w where g.id=$1 and w.id=1")
        .bind(generation).fetch_one(pool).await.unwrap()
}
async fn round(
    owner: &mut AdaptiveLiveRuntime,
    pool: &PgPool,
    md: &MdFixture,
    catalog: &[CatalogInstrument],
    target: i64,
) {
    // The genuine accepted scope also contains OTHER. It is not listed, and
    // gets its real fair turn before TEST; no scope is narrowed for the test.
    for _ in 0..2 {
        owner
            .native_pending_tick(pool, &md.client, catalog, target, &AtomicBool::new(false))
            .await
            .unwrap();
    }
}
fn replay_without_credit(owner: &mut AdaptiveLiveRuntime) -> (u64, u64) {
    let warmup = owner.warmup.as_mut().unwrap();
    let before = warmup.supervisor.permit().fixture_progress_stamp();
    let ack = warmup
        .native
        .as_mut()
        .unwrap()
        .fixture
        .last_ack
        .take()
        .expect("actual page driver captured its sealed ACK");
    let duplicate = ack.fixture_replay();
    assert!(!warmup.accept_native_ack(ack).unwrap());
    assert!(!warmup.accept_native_ack(duplicate).unwrap());
    (before, warmup.supervisor.permit().fixture_progress_stamp())
}

async fn fixture_previously_admitted_profile(pool: &PgPool) {
    let permission = continuous::profiles::set_permission(pool, "admin", "resistance_short", true)
        .await
        .unwrap();
    assert!(matches!(
        permission,
        continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")
    ));
    // Model a previously admitted profile in the disposable database only.
    let changed = sqlx::query(
        "update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id='resistance_short' and not enabled",
    )
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
}

#[tokio::test]
async fn native_pending_owner_md_pg_actual_driver_lost_ack_and_claim_invariance() {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("isolated TEST_DATABASE_URL required; this test never silently skips");
    let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
    assert!(matches!(
        options.get_host(),
        "127.0.0.1" | "localhost" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "native_pending_owner_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(6)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let mut owner = AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
    let mut md = None;
    let result=std::panic::AssertUnwindSafe(async {
        let baseline=include_str!("../../../../../../db/migrations/0010_baseline.sql").lines()
            .filter(|line|!line.starts_with('\\') && !line.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        continuous::configure(&pool,"admin","resistance_short",&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
        fixture_previously_admitted_profile(&pool).await;
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let slot:i64=sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();
        let base=(chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;
        let accepted=accepted(&pool,slot,"OTHER",false,base).await;
        let candidate=native_store::slot_projections(&pool,"admin").await.unwrap().pending.remove(0);
        let dto=live::PendingAdaptiveSlot {profile:accepted.clone(),expected_active_generation_id:None,warmup_status:"warming".into(),readiness_frontier:None};
        let lease=live::claim_pending_warmup_at(&pool,&dto,&owner.worker,base+3600).await.unwrap().unwrap();
        let original=claim_snapshot(&pool,lease.generation_id).await;
        let mut foreign=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
        foreign.worker=format!("{}:foreign",lease.worker);
        assert!(foreign.adopt_native_pending_claim(&pool,candidate.clone(),&lease).await.is_err());
        assert!(foreign.warmup.is_none());
        let mut wrong=lease.clone();wrong.token+=1;
        assert!(!owner.adopt_native_pending_claim(&pool,candidate.clone(),&wrong).await.unwrap());
        assert!(owner.warmup.is_none());
        let mut foreign_candidate=candidate.clone();foreign_candidate.profile.slot.owner_id="not-the-owner".into();
        assert!(owner.adopt_native_pending_claim(&pool,foreign_candidate,&lease).await.is_err());
        assert!(owner.warmup.is_none());
        assert!(owner.adopt_native_pending_claim(&pool,candidate.clone(),&lease).await.unwrap());
        let permit=owner.warmup.as_ref().unwrap().supervisor.permit().clone();
        assert!(!owner.adopt_native_pending_claim(&pool,candidate,&lease).await.unwrap(),"occupied Warmup cannot start another owner");
        assert!(owner.warmup.as_ref().unwrap().supervisor.permit().fixture_same_owner(&permit));
        assert_eq!(claim_snapshot(&pool,lease.generation_id).await,original);
        md=Some(MdFixture::new(base).await);let md=md.as_ref().unwrap();
        let catalog=md.client.instruments().await.unwrap();
        tokio::time::sleep(Duration::from_millis(3)).await;
        round(&mut owner,&pool,md,&catalog,base+3600).await;
        let first=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap();
        assert_eq!(first.head.next_open_unix,base+3600);
        assert_eq!(state::load_head(&pool,&first.head).await.unwrap().head,first.head);
        let warmup=owner.warmup.as_ref().unwrap();let native=warmup.native.as_ref().unwrap();
        assert_eq!(native.credited_pages,1);assert_eq!(native.credited.get("bybit/linear/TEST"),Some(&first.head));
        assert!(warmup.supervisor.permit().fixture_progress_stamp()>0);
        assert!(warmup.supervisor.permit().fixture_same_owner(&permit));
        assert!(same_claim(&warmup.lease,&lease));
        assert_eq!(native.fixture.discarded_commit_replies,0);
        let stamp=warmup.supervisor.permit().fixture_progress_stamp();
        tokio::time::sleep(Duration::from_millis(3)).await;
        round(&mut owner,&pool,md,&catalog,base+3600).await;
        assert_eq!(owner.warmup.as_ref().unwrap().supervisor.permit().fixture_progress_stamp(),stamp,"already-current polling earns no credit");
        assert_eq!(replay_without_credit(&mut owner),(stamp,stamp));
        assert_eq!(native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap(),first);
        md.source.append(65);
        owner.warmup.as_mut().unwrap().native.as_mut().unwrap().fixture.discard_next_commit_reply=true;
        round(&mut owner,&pool,md,&catalog,base+3900).await;
        let next=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap();
        assert_eq!(next.head.id,first.head.id);assert_eq!(next.head.sequence,first.head.sequence+1);assert_eq!(next.head.next_open_unix,base+3900);
        let warmup=owner.warmup.as_ref().unwrap();let native=warmup.native.as_ref().unwrap();
        assert_eq!(native.credited_pages,2);assert_eq!(native.credited.len(),1);
        assert_eq!(native.fixture.discarded_commit_replies,1,"the page really committed before its reply was replaced by a transport error");
        assert_eq!(native.credited.get("bybit/linear/TEST"),Some(&state::load_head(&pool,&next.head).await.unwrap().head));
        assert!(same_claim(&warmup.lease,&lease));
        assert!(warmup.supervisor.permit().fixture_same_owner(&permit));
        let stamp=warmup.supervisor.permit().fixture_progress_stamp();
        tokio::time::sleep(Duration::from_millis(3)).await;
        assert_eq!(replay_without_credit(&mut owner),(stamp,stamp));
        assert_eq!(owner.warmup.as_ref().unwrap().native.as_ref().unwrap().credited_pages,2);
        assert_eq!(claim_snapshot(&pool,lease.generation_id).await,original,"no new attempt/deadline/anchor/token was manufactured by real pages, polling, lost ACK or replay");
        assert!(md.pages.load(Ordering::SeqCst)>=2 && md.guards.load(Ordering::SeqCst)>0,"actual MarketSource HTTP page and source-guard routes were exercised");
    }).catch_unwind().await;
    // Cleanup runs for successful assertions and panics. Only this fixture's
    // actual supervisor is stopped; no caller or production PostgreSQL is used.
    let released = owner.shutdown_warmup(&pool).await;
    if released.is_err() {
        let _ = owner.discard_warmup("fixture_cleanup").await;
    }
    let md_stopped = if let Some(md) = md.as_mut() {
        md.close().await
    } else {
        true
    };
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    admin.close().await.unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    assert!(
        released.unwrap(),
        "the owned current claim was released through its common owner"
    );
    assert!(md_stopped, "fixture HTTP server required forced cleanup");
}

async fn paid_generation(pool: &PgPool, generation: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('attempt',live_init_attempts,'deadline',live_init_deadline,'initializer',live_initialization) from continuous_generations where id=$1")
        .bind(generation).fetch_one(pool).await.unwrap()
}
async fn assert_active(pool: &PgPool, slot: i64, generation: i64, head: &state::Head, frontier: i64) {
    let active=native_store::slot_projections(pool,"admin").await.unwrap().active.into_iter().find(|p|p.slot.slot_id==slot).unwrap();
    assert_eq!(active.slot.generation_id,generation);
    assert_eq!(active.slot.live_readiness.len(),2,"complete declared candidate scope");
    assert_eq!(active.slot.live_readiness.iter().filter(|v|v.status=="ready"&&v.publication_floor_close_unix==frontier).count(),1);
    assert_eq!(active.slot.live_readiness.iter().filter(|v|v.status=="waiting"&&v.reason.as_deref()==Some("not_listed")&&v.publication_floor_close_unix==frontier).count(),1);
    let progress=native_store::load_progress(pool,generation,"bybit/linear/TEST").await.unwrap().unwrap();
    assert_eq!(progress.head,*head);
    assert_eq!(state::load_head(pool,head).await.unwrap().head,*head);
    let reference:i64=sqlx::query_scalar("select state_id from resistance_live_references where owner_id='admin' and lane_key=$1 and instrument_key='bybit/linear/TEST' and role='active'")
        .bind(format!("adaptive:{slot}")).fetch_one(pool).await.unwrap();
    assert_eq!(reference,head.id);
    let checkpoint=continuous::get_adaptive_checkpoint(pool,slot,"bybit/linear/TEST").await.unwrap().unwrap();
    assert_eq!(checkpoint.generation_id,generation);assert_eq!(checkpoint.state,progress.checkpoint(generation));
}

#[tokio::test]
async fn native_pending_promotion_actual_caller_md_pg_lost_ack_and_full_scope_readiness() {
    let options:sqlx::postgres::PgConnectOptions=std::env::var("TEST_DATABASE_URL").expect("explicit private TEST_DATABASE_URL required").parse().unwrap();
    assert!(matches!(options.get_host(),"127.0.0.1"|"localhost"|"::1"));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name=format!("native_promotion_{}_{:x}_test",std::process::id(),rand::random::<u64>());
    let mut admin=sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}")).execute(&mut admin).await.unwrap();
    let pool=sqlx::postgres::PgPoolOptions::new().max_connections(6).connect_with(options.database(&name)).await.unwrap();
    let mut owner=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());let mut md=None;
    let result=std::panic::AssertUnwindSafe(async {
        let baseline=include_str!("../../../../../../db/migrations/0010_baseline.sql").lines()
            .filter(|line|!line.starts_with('\\')&&!line.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        continuous::configure(&pool,"admin","resistance_short",&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
        fixture_previously_admitted_profile(&pool).await;
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let slot:i64=sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();
        let base=(chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;
        md=Some(MdFixture::new(base).await);let md=md.as_ref().unwrap();let catalog=md.client.instruments().await.unwrap();
        let stopped=AtomicBool::new(false);
        let first=accepted(&pool,slot,"OLD",false,base).await;
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],base+3600,&stopped).await.unwrap();
        let lease=owner.warmup.as_ref().unwrap().lease.clone();let permit=owner.warmup.as_ref().unwrap().supervisor.permit().clone();
        assert_eq!(lease.generation_id,first.generation_id);assert_eq!(lease.attempt,1);
        let original=paid_generation(&pool,lease.generation_id).await;
        owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,base+3600,&stopped).await.unwrap();
        assert!(owner.warmup.is_some(),"no scientific ACK means no ready membership");
        round(&mut owner,&pool,md,&catalog,base+3600).await;
        let head=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap().head;
        let native=owner.warmup.as_ref().unwrap().native.as_ref().unwrap();
        assert!(matches!(native.confirmed_disposition("bybit/linear/TEST"),Some((seen,engine::Disposition::Ready)) if *seen==head));
        let hooks=native.promotion_fixture.clone();
        let stamp=permit.fixture_progress_stamp();assert_eq!(replay_without_credit(&mut owner),(stamp,stamp));
        assert_eq!(paid_generation(&pool,lease.generation_id).await,original,"same original deadline until promotion commits");
        owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,base+3600,&stopped).await.unwrap();
        assert!(owner.warmup.is_none());assert!(!permit.current(),"same supervisor stopped at promotion");
        assert_eq!(hooks.attempts.load(Ordering::SeqCst),1);assert_eq!(hooks.committed.load(Ordering::SeqCst),1);assert_eq!(hooks.rereads.load(Ordering::SeqCst),0);
        assert_active(&pool,slot,lease.generation_id,&head,base+3600).await;
        // Existing promote_pending clears the finished deadline, never resets
        // the paid attempt or the captured initializer for an active generation.
        let mut completed=original;completed["deadline"]=Value::Null;
        assert_eq!(paid_generation(&pool,lease.generation_id).await,completed);

        // Native Active must load the promoted physical body, not seed a new run.
        md.source.append(65);
        owner.native_active_tick(&pool,&pool,&md.client,None,Some(&catalog),base+3900,&stopped).await.unwrap();
        let old=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap().head;
        assert_eq!(old.id,head.id);assert_eq!(old.identity_hash,head.identity_hash);assert_eq!(old.sequence,head.sequence+1);assert_eq!(old.next_open_unix,base+3900);

        let next=accepted(&pool,slot,"OTHER",false,base).await;
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],base+3900,&stopped).await.unwrap();
        let lease=owner.warmup.as_ref().unwrap().lease.clone();let permit=owner.warmup.as_ref().unwrap().supervisor.permit().clone();
        assert_eq!(lease.generation_id,next.generation_id);assert_eq!(lease.attempt,1);
        assert_eq!(owner.warmup.as_ref().unwrap().pending.expected_active_generation_id,Some(first.generation_id));
        let original=paid_generation(&pool,lease.generation_id).await;
        owner.warmup.as_mut().unwrap().native.as_mut().unwrap().fixture.discard_next_commit_reply=true;
        round(&mut owner,&pool,md,&catalog,base+3900).await;
        let next_head=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap().head;
        let native=owner.warmup.as_ref().unwrap().native.as_ref().unwrap();
        assert_eq!(native.fixture.discarded_commit_replies,1);
        assert!(matches!(native.confirmed_disposition("bybit/linear/TEST"),Some((seen,engine::Disposition::Ready)) if *seen==next_head));
        let hooks=native.promotion_fixture.clone();let stamp=permit.fixture_progress_stamp();assert_eq!(replay_without_credit(&mut owner),(stamp,stamp));
        assert_eq!(super::super::promotion::fixture_barrier_counts(owner.warmup.as_ref().unwrap(),&pool,&md.client,&catalog,base+3900,&stopped).await,
            (3,2,1,1,1),"full old/new scope, absent cursors, ready/waiting/retired");
        stopped.store(true,Ordering::SeqCst);
        owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,base+3900,&stopped).await.unwrap();
        stopped.store(false,Ordering::SeqCst);assert_eq!(hooks.attempts.load(Ordering::SeqCst),0);
        owner.warmup.as_mut().unwrap().lease.token+=1;
        let binding = owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,base+3900,&stopped).await;
        owner.warmup.as_mut().unwrap().lease.token=lease.token;
        assert!(matches!(&binding, Err(WorkerError::Source(message)) if message == "adaptive: supervisor snapshot claim binding"), "{binding:?}");
        assert_eq!(hooks.attempts.load(Ordering::SeqCst),0);assert_active(&pool,slot,first.generation_id,&old,base+3600).await;
        assert_eq!(paid_generation(&pool,lease.generation_id).await,original,"fenced/Stop probes cannot reset paid claim");
        hooks.discard_successful_reply.store(true,Ordering::SeqCst);
        owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,base+3900,&stopped).await.unwrap();
        assert!(owner.warmup.is_none());assert!(!permit.current());
        assert_eq!(hooks.attempts.load(Ordering::SeqCst),1);assert_eq!(hooks.committed.load(Ordering::SeqCst),1);assert_eq!(hooks.rereads.load(Ordering::SeqCst),1,"actual committed lost reply used strong native reread");
        assert_active(&pool,slot,lease.generation_id,&next_head,base+3900).await;
        let mut completed=original;completed["deadline"]=Value::Null;
        assert_eq!(paid_generation(&pool,lease.generation_id).await,completed);
        let retired:i64=sqlx::query_scalar("select count(*) from resistance_live_states where id=$1").bind(old.id).fetch_one(&pool).await.unwrap();assert_eq!(retired,0,"only exact old reference/body is retired");
        let rows:i64=sqlx::query_scalar("select count(*) from adaptive_live_checkpoints where slot_id=$1").bind(slot).fetch_one(&pool).await.unwrap();assert_eq!(rows,1);
        let pending_refs:i64=sqlx::query_scalar("select count(*) from resistance_live_references where owner_id='admin' and lane_key=$1 and role='pending'").bind(format!("adaptive:{slot}")).fetch_one(&pool).await.unwrap();assert_eq!(pending_refs,0);

        // A genuine new paid candidate may warm, but disabled live or lost
        // supervision must not activate it or replace the healthy incumbent.
        let third=accepted(&pool,slot,"THIRD",false,base).await;
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],base+3900,&stopped).await.unwrap();
        round(&mut owner,&pool,md,&catalog,base+3900).await;
        setups_db::settings_set(&pool,"live",&json!({"enabled":false})).await.unwrap();
        assert!(owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,base+3900,&stopped).await.is_err());
        owner.warmup.as_mut().unwrap().supervisor.stop().await.unwrap();
        assert!(matches!(owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,base+3900,&stopped).await,Err(WorkerError::WarmupControl(_))));
        let active:Option<i64>=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1").bind(slot).fetch_one(&pool).await.unwrap();assert_eq!(active,Some(next.generation_id));assert_ne!(active,Some(third.generation_id));
    }).catch_unwind().await;
    let released=owner.shutdown_warmup(&pool).await;
    if released.is_err(){let _=owner.discard_warmup("promotion_fixture_cleanup").await;}
    let md_stopped=if let Some(md)=md.as_mut(){md.close().await}else{true};
    pool.close().await;sqlx::query(&format!("drop database {name} with (force)")).execute(&mut admin).await.unwrap();admin.close().await.unwrap();
    if let Err(panic)=result{std::panic::resume_unwind(panic);}
    released.unwrap();assert!(md_stopped);
}
