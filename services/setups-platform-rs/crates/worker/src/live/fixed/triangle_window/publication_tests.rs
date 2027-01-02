use super::*;
use serde_json::json;

#[test]
fn publication_latency_includes_late_closes_and_evicts_old_samples() {
    let mut latency = PublicationLatency::default();
    assert!(latency.status().is_none());
    latency.committed((1..=20).collect(), 20_250, Duration::from_millis(32));
    assert_eq!(latency.status().unwrap(), json!({"samples":20,"invalid":0,
        "closeToCommitP95Ms":18250,"lastCloseToCommitMs":250,"lastBatchWriteMs":32}));
    latency.committed(VecDeque::from([21]), 20_250, Duration::ZERO);
    assert!(latency.status().unwrap()["closeToCommitP95Ms"].is_null());
    latency.committed(vec![22; PUBLICATION_SAMPLES].into(), 22_500, Duration::ZERO);
    let status = latency.status().unwrap();
    assert_eq!(status["samples"], PUBLICATION_SAMPLES);
    assert_eq!(status["closeToCommitP95Ms"], 500);
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn atomic_fixed_publication() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    setups_db::settings_set(pool, "live", &json!({"enabled":true}))
        .await
        .unwrap();
    setups_db::settings_set(pool, "instrument-list:live", &json!({"configured":true}))
        .await
        .unwrap();
    sqlx::raw_sql("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1;
        update telegram_registry set channels='[{\"id\":\"fixture\",\"name\":\"Fixture\"}]' where owner_id='admin';
        insert into instrument_lists(list_type,exchange_code,category,symbol) values('live','fixture','linear','ONE')")
        .execute(pool).await.unwrap();
    exercise::<true>(pool).await;
    exercise::<false>(pool).await;
    db.close().await;
}

async fn exercise<const B: bool>(pool: &PgPool) {
    let params = VersionedTrianglesParams::V1(DirectionalTrianglesParams::<B>::default());
    let id = params.identity().algorithm_id;
    let key = format!("algorithm:{id}");
    let expected = json!({"enabled":true,"algorithmVersion":"1","params":params});
    let mut stored = expected.clone();
    stored["fixedAnalytics"] =
        json!({"tpPct":12.0,"slPct":4.0,"timeShiftMinutes":15,"priceChangePct":-2.0});
    setups_db::settings_set(pool, &key, &stored).await.unwrap();
    sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) values('admin',$1,array['fixture'],'immediate')").bind(id).execute(pool).await.unwrap();
    let mut engine = Engine::new(pool.clone(), pool.clone(), params, id, "1".into(), None, serde_json::Value::Null);
    let selected = ["ONE", "TWO"].map(|symbol| CatalogInstrument {
        id: if symbol == "ONE" { 1 } else { 2 },
        exchange: "fixture".into(),
        category: "linear".into(),
        symbol: symbol.into(),
        status: "active".into(),
    });
    let end = chrono::Utc::now().timestamp().div_euclid(60) * 60;
    let frames = engine.frames(end).unwrap();
    engine.admit(&selected, end - 600);
    engine.load_states(&selected, &frames).await.unwrap();
    for state in engine.states.values_mut() {
        state.last_close.fill(end);
    }
    let price = Fixed::from_units(100 * Fixed::SCALE).unwrap();
    let setup:TriangleSetup=serde_json::from_value(json!({
        "openTimeUnix":end-60,"closeTimeUnix":end,"closePrice":price,"direction":if B {"long"} else {"short"},"signalMode":"recognition",
        "figure":{"id":"fixture","timeframe":"5m","kind":"symmetrical","direction":if B {"bullish"} else {"bearish"},"state":"active",
        "startAt":end-600,"availableAt":end,"endAt":end,"upperStart":price,"upperEnd":price,"lowerStart":price,"lowerEnd":price,
        "touches":[],"compressionPct":20.0,"poleRatio":1.0}
    })).unwrap();
    let recent = RecentSetup {
        fingerprint: fingerprint(&engine.params, &setup).unwrap(),
        expires_at: end + 3600,
    };
    let mut batch = BatchOutcome {
        failed: HashSet::new(),
        recovered: None,
        setups: vec![(0, 2, setup)],
        recent: HashMap::from([((0, 2), vec![recent])]),
        late: 0,
    };
    let stop = AtomicBool::new(false);
    let err = engine
        .persist(&selected, end, &mut batch, std::slice::from_ref(&expected), &stop)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("deselected"), "{err}");
    sqlx::query("insert into instrument_lists(list_type,exchange_code,category,symbol) values('live','fixture','linear','TWO')").execute(pool).await.unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(
        engine
            .persist(&selected, end, &mut batch, std::slice::from_ref(&expected), &stop)
            .await
            .is_err()
    );
    stop.store(false, Ordering::SeqCst);
    sqlx::query(
        "alter table telegram_delivery_outbox add constraint reject_fixture check(false) not valid",
    )
    .execute(pool)
    .await
    .unwrap();
    let err = engine
        .persist(&selected, end, &mut batch, std::slice::from_ref(&expected), &stop)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("reject_fixture"), "{err}");
    assert!(engine.publication.status().is_none());
    assert_eq!(engine.detectors[0].states[&2].generation, 0);
    assert!(engine.detectors[0].states[&2].recent.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "select count(*) from triangle_fixed_checkpoints where algorithm_id=$1"
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from live_setups where algorithm_id=$1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap(),
        0
    );
    sqlx::query("alter table telegram_delivery_outbox drop constraint reject_fixture")
        .execute(pool)
        .await
        .unwrap();
    engine
        .persist(&selected, end, &mut batch, std::slice::from_ref(&expected), &stop)
        .await
        .unwrap();
    assert_eq!(engine.detectors[0].states[&2].recent.len(), 1);
    let latency = engine.status(0, end, Instant::now(), None)["publicationLatency"].clone();
    assert_eq!(latency["samples"], 1);
    assert!(latency["closeToCommitP95Ms"].is_u64());
    engine
        .persist(&selected, end, &mut batch, std::slice::from_ref(&expected), &stop)
        .await
        .unwrap();
    assert_eq!(engine.publication.status().unwrap(), latency);
    let rows=sqlx::query_as::<_,(Value,Value,String)>("select s.fixed_recommendation,o.payload->'fixedRecommendation',o.payload->>'externalName' from live_setups s join telegram_delivery_outbox o on o.setup_id=s.id where s.algorithm_id=$1").bind(id).fetch_all(pool).await.unwrap();
    let fixed =
        setups_domain::parameter_metadata::fixed_analytics(id, stored.get("fixedAnalytics"))
            .unwrap();
    let expected_name = if B { "Бычьи треугольники" } else { "Медвежьи треугольники" };
    assert_eq!(rows, vec![(fixed.clone(), fixed, expected_name.to_owned())]);
    sqlx::query("update triangle_fixed_checkpoints set next_open=next_open+60 where algorithm_id=$1 and instrument='linear:TWO'").bind(id).execute(pool).await.unwrap();
    let err = engine
        .persist(&selected, end, &mut batch, std::slice::from_ref(&expected), &stop)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("CAS lost"), "{err}");
    assert!(engine.states.is_empty());
    engine.admitted.clear();
    engine.admit(&selected, end);
    engine.load_states(&selected, &frames).await.unwrap();
    assert_eq!(engine.detectors[0].states[&1].emit_from, end - 600);
    assert_eq!(engine.detectors[0].states[&1].generation, 2);
    assert_eq!(engine.detectors[0].states[&2].committed_open, end + 60);
    sqlx::query("update triangle_fixed_checkpoints set generation=generation+1 where algorithm_id=$1 and instrument='linear:TWO'").bind(id).execute(pool).await.unwrap();
    batch.setups[0].2.figure.id = "stale".into();
    let err = engine
        .persist(&selected, end, &mut batch, std::slice::from_ref(&expected), &stop)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("CAS lost"), "{err}");
    engine.load_states(&selected, &frames).await.unwrap();
    assert_eq!(engine.detectors[0].states[&1].generation, 2);
    assert_eq!(engine.detectors[0].states[&2].generation, 3);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from live_setups where algorithm_id=$1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap(),
        1
    );
    sqlx::query("delete from instrument_lists where symbol='TWO'")
        .execute(pool)
        .await
        .unwrap();
    if B {
        tokio::time::timeout(Duration::from_secs(12), selection_cleanup(engine, selected, stored))
            .await.unwrap();
    }
}

async fn selection_cleanup<const B: bool>(mut engine: Engine<B>, mut catalog: [CatalogInstrument; 2], stored: Value) {
    let pool = engine.pool.clone();
    empty_aggregates(&pool).await;
    let id = engine.algorithm_id;
    let key = format!("algorithm:{id}");
    let minute = chrono::Utc::now().timestamp().div_euclid(60) * 60;
    catalog[1].symbol = "NEW".into();
    engine.catalog = Some((Instant::now(), catalog.to_vec()));
    let permits = Arc::new(tokio::sync::Semaphore::new(1));
    let available = permits.clone();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts = calls.clone();
    let reserve: crate::live::FixedReserve = Arc::new(move |_| {
        attempts.fetch_add(1, Ordering::SeqCst);
        let held = available.clone().try_acquire_owned().ok()?;
        Some(Box::new(move || { let _ = &held; Some(Box::new(())) }))
    });
    assert!(engine.resize(window_bytes(&engine.params, minute, 1).unwrap(), &reserve));
    let selected = engine.select(&catalog, minute).await.unwrap();
    assert_eq!(selected, catalog[..1]);
    engine.load_states(&selected, &engine.frames(minute).unwrap()).await.unwrap();
    engine.states.get_mut(&1).unwrap().windows[0].push_back(missing_event(0, "5m", minute - 300, minute));
    let notify = Arc::new(Notify::new());
    let (tx, mut observed) = tokio::sync::mpsc::channel(4);
    engine.observed = Some(tx);
    let wake = notify.clone();
    let run = async move {
        let market = Arc::new(MarketDataClient::new("http://127.0.0.1:0", "fixture"));
        assert!(!engine.run(market, Arc::new(AtomicBool::new(false)), notify, &reserve).await.unwrap());
        assert_eq!(engine.states.keys().copied().collect::<Vec<_>>(), [2]);
        assert_eq!(engine.admitted.keys().copied().collect::<Vec<_>>(), [2]);
    };
    let change = async {
        assert_eq!(observed.recv().await.unwrap(), (vec![1], vec![(1, 2)]));
        for expected_calls in 1..=2 {
            if expected_calls == 1 {
                sqlx::query("update instrument_lists set symbol='NEW' where symbol='ONE'").execute(&pool).await.unwrap();
            } else {
                sqlx::query("delete from instrument_lists where symbol='NEW'").execute(&pool).await.unwrap();
                wake.notify_one();
                drop(permits.acquire().await.unwrap());
                sqlx::query("insert into instrument_lists(list_type,exchange_code,category,symbol) values('live','fixture','linear','NEW')").execute(&pool).await.unwrap();
            }
            wake.notify_one();
            let (admitted, states) = observed.recv().await.unwrap();
            assert_eq!(admitted, [2]);
            assert_eq!(states.len(), 1);
            assert_eq!(states[0].0, 2);
            assert!(states[0].1 > 0);
            assert_eq!(permits.available_permits(), 0);
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
        }
        let mut disabled = stored;
        disabled["enabled"] = json!(false);
        setups_db::settings_set(&pool, &key, &disabled).await.unwrap();
        wake.notify_one();
    };
    tokio::join!(run, change);
    assert_eq!(permits.available_permits(), 1);
    assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from triangle_fixed_checkpoints where algorithm_id=$1").bind(id).fetch_one(&pool).await.unwrap(), 3);
    assert_eq!(sqlx::query_scalar::<_, String>("select symbol from live_setups where algorithm_id=$1").bind(id).fetch_all(&pool).await.unwrap(), ["TWO"]);
    sqlx::query("update instrument_lists set symbol='ONE' where symbol='NEW'").execute(&pool).await.unwrap();
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn first_admitted_close() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    recognition::<true>(&db.pool).await;
    recognition::<false>(&db.pool).await;
    db.close().await;
}

fn figure_settings(version: &str, mode: &str) -> Value {
    let mut stored = json!({"enabled":true,"algorithmVersion":version,"params":{
        "signalMode":mode,"timeframes":["5m"],"atrPeriod":2,
        "leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
        "breakoutAtr":0.0,"minCompressionPct":20.0
    }});
    if version == "2" {
        let geometry = json!({"multiScale":true,"useWicks":true,"minAmplitudePct":60,
            "minWaveTransitions":2,"minQuality":0});
        stored["params"].as_object_mut().unwrap().extend(geometry.as_object().unwrap().clone());
    }
    stored
}

fn figure_window<const B: bool>(end: i64, stop: i64, bars: i64) -> VecDeque<TriangleFrameEvent> {
    let price = |n: i128| Fixed::from_units(n * Fixed::SCALE).unwrap();
    (stop - bars..stop).map(|i| {
        let (h, l, c) = match i {
            ..=0 => (72, 68, 70),
            2 | 6 | 10 => (120, 98, 100),
            4 => (102, 80, 100),
            8 => (102, 88, 100),
            12 => (145, 98, 100),
            13 => (145, 98, 140),
            14 => (145, 139, 140),
            15 => (145, 90, 135),
            _ => (102, 98, 100),
        };
        let (h, l, c) = if B { (h, l, c) } else { (200 - l, 200 - h, 200 - c) };
        let at = end + (i - stop) * 300;
        TriangleFrameEvent {
            frame_index: 0, timeframe: "5m".into(), open_at: at, close_at: at + 300,
            extrema: Some((at, at)),
            bar: Some(TriangleBar {
                open_at: at, open: price(c), high: price(h), low: price(l),
                close: price(c), volume: price(1),
            }),
        }
    }).collect()
}

pub(in crate::live::fixed) struct Market848 {
    pub(in crate::live::fixed) end: i64,
    pub(in crate::live::fixed) stored: Value,
    pub(in crate::live::fixed) items: Vec<CatalogInstrument>,
    pub(in crate::live::fixed) groups: [VecDeque<TriangleFrameEvent>; 4],
}

impl Market848 {
    pub(in crate::live::fixed) fn new() -> Self {
        let end = 1_800_000_000;
        let stored = figure_settings("2", "recognition");
        let params = super::super::triangle_frames::decode_params::<true>(&stored).unwrap().unwrap();
        let frames = params.indicator_params().warmup_frames(end).unwrap();
        let n = (end - frames[0].start_unix) / 300;
        let groups = [figure_window::<true>(end, 12, n), figure_window::<false>(end, 12, n),
                      figure_window::<true>(end, 0, n), figure_window::<false>(end, 0, n)];
        let items = (1..=848).map(|id| CatalogInstrument {
            id, exchange: "fixture".into(), category: "linear".into(),
            symbol: format!("AB{id}"), status: "active".into(),
        }).collect();
        Self { end, stored, items, groups }
    }

    async fn load(&self, pool: &PgPool) {
        empty_aggregates(pool).await;
        // The warm test reloads the same tables; TRUNCATE preserves both keys.
        sqlx::raw_sql("do $$ begin
            if to_regclass('aggregated_candles_pkey') is null then
                alter table aggregated_candles add primary key (instrument_id, timeframe, open_time_unix);
            end if;
            if to_regclass('aggregation_heads_pkey') is null then
                alter table aggregation_heads add primary key (instrument_id, timeframe);
            end if;
        end $$").execute(pool).await.unwrap();
        self.insert_groups(pool, &self.groups).await;
        sqlx::raw_sql("analyze aggregated_candles; analyze aggregation_heads").execute(pool).await.unwrap();
    }

    async fn insert_groups(&self, pool: &PgPool, groups: &[VecDeque<TriangleFrameEvent>; 4]) {
        for (group, events) in groups.iter().enumerate() {
            let rows: Vec<_> = events.iter().map(|event| {
                let b = event.bar.unwrap();
                json!({"tf":event.timeframe,"t":event.open_at,"e":event.close_at,"o":b.open.to_string(),"h":b.high.to_string(),
                       "l":b.low.to_string(),"c":b.close.to_string(),"v":b.volume.to_string()})
            }).collect();
            let ids: Vec<_> = self.items.iter().skip(group).step_by(self.groups.len()).map(|i| i.id).collect();
            let inserted = sqlx::query("insert into aggregated_candles
                select id,tf,t,e,o,h,l,c,v,(e-t)/60,(e-t)/60,jsonb_build_object('highTimeUnix',t,'lowTimeUnix',t)
                from unnest($1::bigint[]) id cross join jsonb_to_recordset($2)
                as bars(tf text,t bigint,e bigint,o numeric,h numeric,l numeric,c numeric,v numeric)")
                .bind(&ids).bind(json!(rows)).execute(pool).await.unwrap();
            assert_eq!(inserted.rows_affected(), (ids.len() * events.len()) as u64);
        }
    }

    fn check<const B: bool>(&self, engine: &Engine<true>) {
        let params = super::super::triangle_frames::decode_params::<B>(&self.stored).unwrap().unwrap();
        let end = self.end;
        let warmup = params.indicator_params().warmup_frames(end).unwrap();
        assert_eq!(warmup.len(), 1);
        assert_eq!(warmup[0].start_unix, self.groups[0][0].open_at);
        let mut counts = [0usize; 4];
        for (index, item) in self.items.iter().enumerate() {
            let group = index % self.groups.len();
            let snapshot = crate::triangle_frames::TriangleFrameSnapshot {
                instrument_id: item.id, target_unix: end, warmup_target_unix: end, warmup: warmup.clone(),
                readiness: vec![], events: self.groups[group].iter().cloned().collect(),
                snapshot_tokens: vec![], ranges: vec![], retained_bytes: 0,
            };
            let replay = crate::triangle_frames::replay_versioned_frames(
                &snapshot, &params, end - 60, end, 100, || false,
            ).unwrap();
            let windows = &engine.states[&item.id].windows;
            assert_eq!(windows[0].len(), snapshot.events.len());
            let live = evaluate_instrument(&params, windows, &HashSet::from([end]), end - 60).unwrap();
            assert_eq!(live, replay, "bullish={B} instrument={}", item.id);
            assert!(live.iter().all(|s| s.close_time_unix == end));
            counts[group] += live.len();
        }
        eprintln!("bullish={B} signals by group={counts:?}");
        assert_eq!(counts, if B { [212,0,0,0] } else { [0,212,0,0] });
    }
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16 and loopback catalog, 848 instruments"]
async fn shared_market_848_batch_live() {
    batch_market(0, false, None).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16, 20 consecutive warm boundaries per direction"]
async fn shared_market_848_batch_warm() {
    batch_market(20, false, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "isolated PostgreSQL 16, concurrent LONG/SHORT on one budget"]
async fn shared_market_848_batch_joint() {
    batch_market(20, true, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "isolated PostgreSQL 16, joint 15m/30m/1h"]
async fn shared_market_848_batch_joint_htf() {
    batch_market(20, true, Some(figure_settings("2", "recognition"))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "isolated PostgreSQL 16, default V1 with competing CPU and memory leases"]
async fn shared_market_848_batch_default_v1() {
    batch_market(20, true, Some(json!({"enabled":true,"algorithmVersion":"1","params":{}}))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "isolated PostgreSQL 16, V1 profile publication under load"]
async fn shared_market_848_profile_signals_v1() {
    let mut stored = figure_settings("1", "recognition");
    stored["params"]["timeframes"] = json!(["5m", "15m", "30m", "1h", "4h"]);
    batch_market(20, true, Some(stored)).await;
}

fn htf_groups(frames: &[TriangleWarmupFrame], end: i64, at: i64) -> [VecDeque<TriangleFrameEvent>; 4] {
    std::array::from_fn(|group| {
        let mut events = Vec::new();
        for (index, frame) in frames.iter().enumerate() {
            let step = timeframe_seconds(&frame.timeframe).unwrap();
            let closes = frame.boundaries_until(at).unwrap();
            // Stagger the synthetic recognitions so each resolution exercises publication.
            let base = match step { 300 => 9, 900 if group < 2 => 12, 900 => -1, 1800 => 11, 3600 => 10, 14400 => 8, _ => unreachable!() };
            let stop = base + (at-end)/step;
            let n = closes.len() as i64;
            let bars = if group % 2 == 0 { figure_window::<true>(at,stop,n) } else { figure_window::<false>(at,stop,n) };
            for (mut event, close) in bars.into_iter().zip(closes) {
                let open = close-step;
                event.frame_index = index;
                event.timeframe = frame.timeframe.clone();
                event.open_at = open;
                event.close_at = close;
                event.extrema = Some((open,open));
                event.bar.as_mut().unwrap().open_at = open;
                events.push(event);
            }
        }
        events.sort_by_key(|e| (e.close_at, e.frame_index));
        events.into()
    })
}

async fn batch_market(steps: usize, joint: bool, multi: Option<Value>) {
    use axum::{Json, Router, routing::get};
    use std::sync::atomic::AtomicUsize;
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let mut input = Market848::new();
    if let Some(stored) = multi {
        input.stored = stored;
        let v1 = input.stored["algorithmVersion"] == "1";
        if !v1 { input.stored["params"]["timeframes"] = json!(["15m","30m","1h"]); }
        let params = super::super::triangle_frames::decode_params::<true>(&input.stored).unwrap().unwrap();
        let frames = params.indicator_params().warmup_frames(input.end).unwrap();
        assert_eq!(frames.len(), if v1 { 5 } else { 3 });
        input.groups = htf_groups(&frames, input.end, input.end);
        eprintln!("htf cold rows per instrument={}", input.groups[0].len());
    }
    input.load(&db.pool).await;
    setups_db::settings_set(&db.pool, "live", &json!({"enabled":true})).await.unwrap();
    let catalog = json!({"instruments":input.items});
    let hits = Arc::new(AtomicUsize::new(0));
    let requests = hits.clone();
    let app = Router::new().route("/v1/instruments", get(move || {
        requests.fetch_add(1, Ordering::Relaxed);
        let body = catalog.clone();
        async move { Json(body) }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Arc::new(MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture"));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    if joint {
        tokio::time::timeout(Duration::from_secs(720), batch_joint(&db.pool, &input, client, &hits, steps)).await.unwrap();
    } else {
        batch_side::<true>(&db.pool, &input, client.clone(), &hits, steps).await;
        if steps > 0 { input.load(&db.pool).await; }
        batch_side::<false>(&db.pool, &input, client, &hits, steps).await;
    }
    server.abort();
    db.close().await;
}

async fn batch_joint(pool: &PgPool, input: &Market848, client: Arc<MarketDataClient>,
                     hits: &std::sync::atomic::AtomicUsize, steps: usize) {
    use super::super::triangle_frames::{ROUTE_TIME, decode_params};
    let long = decode_params::<true>(&input.stored).unwrap().unwrap();
    let short = decode_params::<false>(&input.stored).unwrap().unwrap();
    let ids = [long.identity().algorithm_id, short.identity().algorithm_id];
    let mut profiles = [None; 2];
    for (i, id) in ids.into_iter().enumerate() {
        if input.stored["algorithmVersion"] == "1" && input.stored["params"]["signalMode"] == "recognition" {
            profiles[i] = Some(sqlx::query_scalar::<_, i64>("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,enabled)
                values('admin',$1,'1',$2,true) returning id")
                .bind(id).bind(&input.stored["params"]).fetch_one(pool).await.unwrap());
        } else {
            setups_db::settings_set(pool, &format!("algorithm:{id}"), &input.stored).await.unwrap();
        }
    }
    let end = input.end;
    let floor = end - 60;
    let bytes = window_bytes(&long, floor, input.items.len()).unwrap() + window_bytes(&short, floor, input.items.len()).unwrap();
    let version = long.identity().version;
    let v1 = version == "1";
    let extra = if v1 { 64 << 20 } else { 0 };
    let budget = setups_api::resources::ComputeBudget::new(1, if v1 { 512 << 20 } else { 0 }, bytes + extra);
    let competitor = v1.then(|| budget.try_reserve_memory(extra).unwrap());
    let cpu = competitor.as_ref().map(|lease| lease.try_reserved_cpu().unwrap());
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(floor));
    let stop = Arc::new(AtomicBool::new(false));
    let wakes = [Arc::new(Notify::new()), Arc::new(Notify::new())];
    let mut groups = input.groups.clone();
    let mut verified = [0; 2];
    let mut times = Vec::with_capacity(steps);
    let start = Instant::now();
    let tasks = [true, false].map(|bullish| {
        let pool = pool.clone();
        let client = client.clone();
        let reserve = budget.fixed_reserve();
        let stop = stop.clone();
        let i = usize::from(!bullish);
        let wake = wakes[i].clone();
        let (long, short) = (long.clone(), short.clone());
        tokio::spawn(ROUTE_TIME.scope(clock.clone(), async move {
            if bullish {
                Engine::new(pool.clone(), pool, long, ids[i], version.into(), profiles[i], Value::Null).run(client, stop, wake, &reserve).await
            } else {
                Engine::new(pool.clone(), pool, short, ids[i], version.into(), profiles[i], Value::Null).run(client, stop, wake, &reserve).await
            }
        }))
    });
    let htf = long.indicator_params().timeframes.len() == 3;
    let step = if htf { 900 } else { 300 };
    for at in std::iter::once(floor).chain((end..=end+step*steps as i64).step_by(step as usize)) {
        if at > end && (htf || v1) {
            let frames = long.indicator_params().warmup_frames(at).unwrap();
            groups = htf_groups(&frames, end, at);
            let next = std::array::from_fn(|i| groups[i].iter().filter(|e| e.close_at == at).cloned().collect());
            input.insert_groups(pool, &next).await;
        } else if at > end { advance_market(pool, input, &mut groups, at).await; }
        let started = if at == floor { start } else {
            let now = Instant::now();
            clock.store(at, Ordering::SeqCst);
            for wake in &wakes { wake.notify_one(); }
            now
        };
        let wait = async |id: &str| {
            let key = format!("live-directional-status:{id}");
            let mut last = Value::Null;
            let mut sql = 0;
            loop {
                if let Some(s) = setups_db::settings_get(pool, &key).await.unwrap()
                    && s["targetUnix"] == at && s["lastScanAt"] != last {
                    last = s["lastScanAt"].clone();
                    sql += s["sqlRequests"].as_u64().unwrap();
                    if s["waitingReason"] != "cpu" { break (s, sql); }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let (a,b) = tokio::join!(wait(ids[0]), wait(ids[1]));
        let elapsed = started.elapsed();
        let http = hits.swap(0, Ordering::Relaxed);
        if at == floor { eprintln!("pre-close ready={}/{}", a.0["ready"], b.0["ready"]); }
        eprintln!("joint at={at} elapsed={elapsed:?} sql={}/{} http={http} boundaryMs={}/{}", a.1,b.1,a.0["boundaryMs"],b.0["boundaryMs"]);
        if at > end { times.push(elapsed); }
        for (s, sql) in [a,b] {
            assert_eq!(s["errors"], 0, "{s}");
            assert_eq!(s["total"], 848);
            assert_ne!(s["waitingReason"], "memory", "{s}");
            // Cold reads combine stamps and bars. At the first common close every
            // warmed timeframe reads stamps and then its new archive bars.
            if at <= end {
                let passes = if at == floor { 1 } else { 2 };
                assert_eq!(sql as usize, passes * input.items.len().div_ceil(READ_BATCH) * long.indicator_params().timeframes.len());
            } else { assert!(sql >= 10); }
            if at >= end {
                assert_eq!(s["ready"], 848, "{s}");
                if htf {
                    for tf in ["15m","30m","1h"] { assert_eq!(s["readyFrames"][tf], 848, "{s}"); }
                }
            }
        }
        for (i,id) in ids.into_iter().enumerate() {
            let committed: i64 = sqlx::query_scalar("select count(*) from (
                select instrument from triangle_fixed_checkpoints where $5::bigint is null and algorithm_id=$1 and algorithm_version=$4 and emit_from_open=$2 and next_open=$3
                union all select instrument from triangle_fixed_profile_checkpoints where profile_id=$5 and algorithm_id=$1 and algorithm_version=$4 and emit_from_open=$2 and next_open=$3
                ) c")
                .bind(id).bind(floor).bind(at).bind(version).bind(profiles[i]).fetch_one(pool).await.unwrap();
            assert_eq!(committed, 848);
        }
        if at == floor {
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), 0);
        } else {
            verified[0] += verify_market(pool, input, &groups, at, &long).await;
            verified[1] += verify_market(pool, input, &groups, at, &short).await;
        }
    }
    stop.store(true, Ordering::SeqCst);
    for wake in &wakes { wake.notify_one(); }
    for task in tasks { assert!(!task.await.unwrap().unwrap()); }
    drop(cpu);
    drop(competitor);
    assert_eq!(Arc::strong_count(&budget), 1);
    if v1 { assert!(budget.try_reserve_memory(bytes + extra).is_some()); }
    for (i,id) in ids.iter().enumerate() {
        let count: i64 = sqlx::query_scalar("select count(*) from live_setups where algorithm_id=$1 and fixed_profile_id is not distinct from $2").bind(id).bind(profiles[i]).fetch_one(pool).await.unwrap();
        assert_eq!(count, verified[i]);
        if profiles[i].is_some() { assert!(count > 0, "{id} did not publish"); }
        if !v1 { assert!(count > 212); }
    }
    times.sort_unstable();
    let rank = |p: usize| times[(p * steps).div_ceil(100) - 1];
    eprintln!("joint bytes={bytes} warm={steps} p50={:?} p95={:?} p99={:?} signals={verified:?}", rank(50), rank(95), rank(99));
}

async fn advance_market(pool: &PgPool, input: &Market848, groups: &mut [VecDeque<TriangleFrameEvent>; 4], at: i64) {
    let n = (at - input.end) / 300;
    let next = [figure_window::<true>(at, 12+n, 1), figure_window::<false>(at, 12+n, 1),
                figure_window::<true>(at, n, 1), figure_window::<false>(at, n, 1)];
    input.insert_groups(pool, &next).await;
    for (window, bar) in groups.iter_mut().zip(next) {
        window.pop_front();
        window.extend(bar);
    }
}

async fn batch_side<const B: bool>(pool: &PgPool, input: &Market848, client: Arc<MarketDataClient>,
                                   hits: &std::sync::atomic::AtomicUsize, steps: usize) {
    use super::super::triangle_frames::{ROUTE_TIME, decode_params};
    let params = decode_params::<B>(&input.stored).unwrap().unwrap();
    let id = params.identity().algorithm_id;
    let end = input.end;
    let floor = end - 60;
    setups_db::settings_set(pool, &format!("algorithm:{id}"), &input.stored).await.unwrap();
    let key = format!("live-directional-status:{id}");
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(floor));
    let stop = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(Notify::new());
    let bytes = window_bytes(&params, floor, input.items.len()).unwrap();
    eprintln!("{id} window_bytes={bytes}");
    let reserve = setups_api::resources::ComputeBudget::new(1, 0, bytes * 2).fixed_reserve();
    let mut engine = Engine::new(pool.clone(), pool.clone(), params.clone(), id, "2".into(), None, serde_json::Value::Null);
    let run = ROUTE_TIME.scope(clock.clone(), engine.run(client, stop.clone(), wake.clone(), &reserve));
    let mut groups = input.groups.clone();
    let mut times = Vec::with_capacity(steps);
    let mut verified = 0i64;
    let last = end + steps as i64 * 300;
    let start = Instant::now();
    let observe = async {
        for at in std::iter::once(floor).chain((end..=last).step_by(300)) {
            if at > end {
                advance_market(pool, input, &mut groups, at).await;
            }
            let started = if at == floor { start } else {
                let now = Instant::now();
                clock.store(at, Ordering::SeqCst);
                wake.notify_one();
                now
            };
            let status = loop {
                if let Some(s) = setups_db::settings_get(pool, &key).await.unwrap()
                    && s["targetUnix"] == at { break s; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            let elapsed = started.elapsed();
            let http = hits.swap(0, Ordering::Relaxed);
            eprintln!("{id} at={at} elapsed={elapsed:?} boundaryMs={} sql={} http={} catalog={http}",
                status["boundaryMs"], status["sqlRequests"], status["httpRequests"]);
            assert_eq!(status["errors"], 0, "{status}");
            assert_eq!(status["total"], 848);
            assert_ne!(status["waitingReason"], "memory", "{status}");
            assert_eq!(status["httpRequests"], http);
            let passes = if at == floor { 1 } else { 2 };
            assert_eq!(status["sqlRequests"], passes * input.items.len().div_ceil(READ_BATCH));
            if at >= end {
                assert_eq!(status["ready"], 848, "{status}");
            }
            if at == last {
                stop.store(true, Ordering::SeqCst);
                wake.notify_one();
            }
            let committed: i64 = sqlx::query_scalar("select count(*) from triangle_fixed_checkpoints
                where algorithm_id=$1 and algorithm_version='2' and emit_from_open=$2 and next_open=$3")
                .bind(id).bind(floor).bind(at).fetch_one(pool).await.unwrap();
            assert_eq!(committed, 848);
            if at == floor {
                assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from live_setups where algorithm_id=$1")
                    .bind(id).fetch_one(pool).await.unwrap(), 0);
            } else if steps > 0 {
                if at > end { times.push(elapsed); }
                verified += verify_market(pool, input, &groups, at, &params).await;
            }
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(120 + steps as u64 * 30), async { tokio::join!(run, observe) }).await.unwrap();
    assert!(!result.unwrap());

    if steps > 0 {
        assert_eq!(times.len(), steps);
        times.sort_unstable();
        let rank = |p: usize| times[(p * steps).div_ceil(100) - 1];
        let total: i64 = sqlx::query_scalar("select count(*) from live_setups where algorithm_id=$1")
            .bind(id).fetch_one(pool).await.unwrap();
        eprintln!("{id} warm={steps} p50={:?} p95={:?} p99={:?} total_signals={total}", rank(50), rank(95), rank(99));
        assert_eq!(total, verified);
        assert!(total > 212);
        return;
    }
    verify_cold(pool, input, &params).await;
}

async fn verify_market<const B: bool>(pool: &PgPool, input: &Market848, groups: &[VecDeque<TriangleFrameEvent>; 4],
                                      at: i64, params: &VersionedTrianglesParams<B>) -> i64 {
                let id = params.identity().algorithm_id;
                let end = input.end;
                let warmup = params.indicator_params().warmup_frames(at).unwrap();
                let mut expected = Vec::new();
                for events in groups {
                    for (i,frame) in warmup.iter().enumerate() {
                        assert_eq!(events.iter().find(|e| e.frame_index == i).unwrap().open_at, frame.start_unix);
                    }
                    assert_eq!(events.back().unwrap().close_at, at);
                    let snapshot = crate::triangle_frames::TriangleFrameSnapshot {
                        instrument_id: input.items[expected.len()].id, target_unix: at, warmup_target_unix: at,
                        warmup: warmup.clone(), readiness: vec![], events: events.iter().cloned().collect(),
                        snapshot_tokens: vec![], ranges: vec![], retained_bytes: 0,
                    };
                    let replay = crate::triangle_frames::replay_versioned_frames(&snapshot, &params, at-60, at, 100, || false).unwrap();
                    assert!(replay.len() <= 1);
                    expected.push(replay.first().map(|s| json!(s)));
                }
                let rows = sqlx::query_as::<_, (String, Value)>("select symbol,details from live_setups
                    where algorithm_id=$1 and close_time=to_timestamp($2)")
                    .bind(id).bind(at as f64).fetch_all(pool).await.unwrap();
                eprintln!("{id} at={at} signals={}", rows.len());
                if at == end && warmup.len() == 1 { assert_eq!(rows.len(), 212); }
                let verified = rows.len() as i64;
                let mut published = HashMap::new();
                for (symbol, details) in rows { assert!(published.insert(symbol, details).is_none()); }
                for (index, item) in input.items.iter().enumerate() {
                    assert_eq!(published.remove(&item.symbol).as_ref(), expected[index%4].as_ref(), "{id} {} {at}", item.symbol);
                }
                assert!(published.is_empty());
                verified
}

async fn verify_cold<const B: bool>(pool: &PgPool, input: &Market848, params: &VersionedTrianglesParams<B>) {
    let id = params.identity().algorithm_id;
    let end = input.end;
    let floor = end - 60;

    let rows = sqlx::query_as::<_, (String, i64, Value)>("select symbol,extract(epoch from close_time)::bigint,details
        from live_setups where algorithm_id=$1").bind(id).fetch_all(pool).await.unwrap();
    assert_eq!(rows.len(), 212);
    let mut published = HashMap::new();
    for (symbol, at, details) in rows {
        assert_eq!(at, end);
        assert!(published.insert(symbol, details).is_none());
    }
    let warmup = params.indicator_params().warmup_frames(end).unwrap();
    for (index, item) in input.items.iter().enumerate() {
        let snapshot = crate::triangle_frames::TriangleFrameSnapshot {
            instrument_id: item.id, target_unix: end, warmup_target_unix: end, warmup: warmup.clone(),
            readiness: vec![], events: input.groups[index % 4].iter().cloned().collect(),
            snapshot_tokens: vec![], ranges: vec![], retained_bytes: 0,
        };
        let replay = crate::triangle_frames::replay_versioned_frames(&snapshot, &params, floor, end, 100, || false).unwrap();
        assert_eq!(replay.len(), usize::from(index % 4 == usize::from(!B)));
        assert_eq!(published.remove(&item.symbol), replay.first().map(|s| json!(s)), "{id} {}", item.symbol);
    }
    assert!(published.is_empty());
    eprintln!("{id} checkpoints=848 signals=212 replay=848");
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16, shared cold batch input"]
async fn shared_market_848_batch_replay() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let market = Market848::new();
    market.load(&db.pool).await;
    let params = super::super::triangle_frames::decode_params::<true>(&market.stored).unwrap().unwrap();
    let id = params.identity().algorithm_id;
    let mut engine = Engine::new(db.pool.clone(), db.pool.clone(), params, id, "2".into(), None, serde_json::Value::Null);
    let frames = engine.frames(market.end).unwrap();
    engine.admit(&market.items, market.end - 60);
    engine.load_states(&market.items, &frames).await.unwrap();
    let (sql, rows) = engine.refresh(&market.items, &frames, market.end, &mut BTreeSet::new()).await.unwrap();
    eprintln!("bars={} start={} end={} full={} sql={sql} rows={rows}", frames[0].bars,
              frames[0].start_unix, market.end, market.groups[0].len());
    assert_eq!(sql, market.items.len().div_ceil(READ_BATCH));
    assert_eq!(rows, market.items.len() * market.groups[0].len());
    market.check::<true>(&engine);
    market.check::<false>(&engine);
    db.close().await;
}

#[test]
fn nonempty_parity_with_replay() {
    fn check<const B: bool>() {
        for version in ["1", "2"] {
            for (mode, stop) in [("recognition", 12), ("breakout", 14), ("retest", 16)] {
                let stored = figure_settings(version, mode);
                let params = super::super::triangle_frames::decode_params::<B>(&stored).unwrap().unwrap();
                let end = 1_800_000_000 + stop * 300;
                let warmup = params.indicator_params().warmup_frames(end).unwrap();
                let window = figure_window::<B>(end, stop, (end - warmup[0].start_unix) / 300);
                assert_eq!(window.back().unwrap().close_at, end);
                let snapshot = crate::triangle_frames::TriangleFrameSnapshot {
                    instrument_id: 7, target_unix: end, warmup_target_unix: end, warmup,
                    readiness: vec![], events: window.iter().cloned().collect(),
                    snapshot_tokens: vec![], ranges: vec![], retained_bytes: 0,
                };
                let replay = crate::triangle_frames::replay_versioned_frames(
                    &snapshot, &params, end - 60, end, 100, || false,
                ).unwrap();
                let live = evaluate_instrument(&params, &[window], &HashSet::from([end]), end - 60).unwrap();
                assert_eq!(replay.len(), 1, "v{version} bullish={B} {mode}");
                assert_eq!(replay[0].close_time_unix, end);
                assert_eq!(live, replay, "v{version} bullish={B} {mode}");
            }
        }
    }
    check::<true>();
    check::<false>();
}

async fn recognition<const B: bool>(pool: &PgPool) {
    let stored = figure_settings("2", "recognition");
    assert!(stored_timeframes_supported(&stored));
    let params = super::super::triangle_frames::decode_params::<B>(&stored)
        .unwrap()
        .unwrap();
    let id = params.identity().algorithm_id;
    let mut engine = Engine::new(pool.clone(), pool.clone(), params, id, "2".into(), None, serde_json::Value::Null);
    let catalog = [1, 2].map(|id| CatalogInstrument {
        id,
        exchange: "fixture".into(),
        category: "linear".into(),
        symbol: format!("T{id}"),
        status: "active".into(),
    });
    let end = (chrono::Utc::now().timestamp() - 53 * 60).div_euclid(900) * 900;
    assert!(!engine.boundary(end - 180).unwrap());
    engine.select(&catalog[..1], end - 180).await.unwrap();
    assert!(engine.states.is_empty());
    assert!(engine.boundary(end).unwrap());
    let selected = engine.select(&catalog, end).await.unwrap();
    let frames = engine.frames(end).unwrap();
    engine.load_states(&selected, &frames).await.unwrap();
    assert_eq!(engine.detectors[0].states[&1].emit_from, end - 180);
    assert_eq!(engine.detectors[0].states[&2].emit_from, end);
    let window = figure_window::<B>(end, 12, frames[0].bars.into());
    let windows = [window];
    let evaluate = |id: i64| {
        evaluate_instrument(
            &engine.params,
            &windows,
            &HashSet::from([end]),
            engine.detectors[0].states[&id].emit_from,
        )
        .unwrap()
    };
    let first = evaluate(1);
    assert_eq!(first.len(), 1);
    assert_eq!(
        (first[0].open_time_unix, first[0].close_time_unix),
        (end - 60, end)
    );
    assert!(evaluate(2).is_empty());
    let mut mixed = stored.clone();
    mixed["params"]["timeframes"] = json!(["5m", "15m"]);
    let mixed = super::super::triangle_frames::decode_params::<B>(&mixed)
        .unwrap()
        .unwrap();
    let mixed_windows = [
        windows[0].clone(),
        VecDeque::from([missing_event(1, "15m", end - 900, end)]),
    ];
    assert_eq!(
        evaluate_instrument(&mixed, &mixed_windows, &HashSet::from([end]), end - 180).unwrap(),
        first
    );
    let mut late = windows[0].clone();
    let last = late.pop_back().unwrap();
    late.push_back(missing_event(0, "5m", end - 300, end));
    engine.states.get_mut(&1).unwrap().windows = vec![late];
    assert_eq!(
        engine.pending_frames(&selected, end),
        BTreeSet::from([(1, 0, end)])
    );
    let b = last.bar.unwrap();
    let row = FrameRow {
        instrument_id: 1,
        timeframe: "5m".into(),
        open_time_unix: end - 300,
        end_time_unix: end,
        open: b.open.to_string(),
        high: b.high.to_string(),
        low: b.low.to_string(),
        close: b.close.to_string(),
        volume: b.volume.to_string(),
        real_minutes: 5,
        expected_minutes: 5,
        high_time_unix: Some(end - 300),
        low_time_unix: Some(end - 300),
    };
    let rows = HashMap::from([((1, "5m".to_string()), row)]);
    setups_db::settings_set(pool, "live", &json!({"enabled":true}))
        .await
        .unwrap();
    setups_db::settings_set(pool, &format!("algorithm:{id}"), &stored)
        .await
        .unwrap();
    for _ in 0..2 {
        engine
            .append_boundary(&selected[..1], &frames, end, &rows)
            .await
            .unwrap();
        assert!(engine.pending_frames(&selected[..1], end).is_empty());
        let state = &engine.states[&1];
        let detector = &engine.detectors[0].states[&1];
        let signals = evaluate_instrument(
            &engine.params,
            &state.windows,
            &HashSet::from([end]),
            detector.emit_from,
        )
        .unwrap();
        assert_eq!(signals, first);
        for n in [1, 2] {
            let slots = Arc::new(tokio::sync::Semaphore::new(n));
            let cpu = slots.clone();
            let memory: crate::live::FixedMemory = Box::new(move || {
                Some(Box::new(cpu.clone().try_acquire_owned().ok()?))
            });
            let params = &engine.params;
            let outputs = compute_batch(&memory, &catalog, |_| {
                evaluate_instrument(params, &state.windows, &HashSet::from([end]), detector.emit_from)
            }).unwrap().unwrap();
            assert_eq!(outputs.len(), 2);
            for output in outputs {
                assert_eq!(output.unwrap(), first);
            }
            assert_eq!(slots.available_permits(), n);
        }
        let mut batch = BatchOutcome {
            failed: HashSet::new(),
            recovered: None,
            setups: vec![(0, 1, signals[0].clone())],
            recent: HashMap::new(),
            late: 0,
        };
        engine
            .persist(
                &selected[..1],
                end,
                &mut batch,
                std::slice::from_ref(&stored),
                &AtomicBool::new(false),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from live_setups where algorithm_id=$1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap(),
        1
    );
    engine.select(&catalog[1..], end + 60).await.unwrap();
    engine.select(&catalog, end + 120).await.unwrap();
    assert_eq!(engine.admitted[&1], end + 120);
    assert_eq!(engine.admitted[&2], end);
    engine.admit(&[], end + 180);
    engine.select(&catalog, end + 240).await.unwrap();
    assert_eq!(engine.admitted[&2], end + 240);
    restart_pair(pool, &stored, &windows[0], &first[0], &engine.params).await;
}

async fn restart_pair<const B: bool>(
    pool: &PgPool,
    stored: &Value,
    window: &VecDeque<TriangleFrameEvent>,
    signal: &TriangleSetup,
    params: &VersionedTrianglesParams<B>,
) {
    let end = signal.close_time_unix;
    let id = params.identity().algorithm_id;
    let stop = AtomicBool::new(false);
    let make = || {
        let mut engine = Engine::new(pool.clone(), pool.clone(), params.clone(), id, "2".into(), None, serde_json::Value::Null);
        let slots = Arc::new(tokio::sync::Semaphore::new(2));
        engine.lease = Some((Box::new(move || Some(Box::new(slots.clone().try_acquire_owned().ok()?))), 1));
        engine
    };
    let items: Vec<_> = (1..=201)
        .rev()
        .map(|id| CatalogInstrument {
            id,
            exchange: "fixture".into(),
            category: "linear".into(),
            symbol: format!("R{id}"),
            status: "active".into(),
        })
        .collect();
    setups_db::settings_set(pool, "live", &json!({"enabled":true}))
        .await
        .unwrap();
    setups_db::settings_set(pool, &format!("algorithm:{id}"), stored)
        .await
        .unwrap();
    empty_aggregates(pool).await;
    let mut engine = make();
    engine.admit(&items, end - 180);
    engine
        .admit_durable(&items, end - 180, std::slice::from_ref(stored), &stop)
        .await
        .unwrap();
    drop(engine);
    for event in window {
        insert_event(pool, event).await;
    }
    delayed_closes(make(), stored, signal).await;
    let mut engine = make();
    engine.admit(&items, end + 60);
    engine
        .admit_durable(&items, end + 60, std::slice::from_ref(stored), &stop)
        .await
        .unwrap();
    assert_eq!(engine.detectors[0].states[&201].emit_from, end - 180);
    let mut after = (0, 0);
    engine
        .recover(&items, end + 60, std::slice::from_ref(stored), &stop, &mut after)
        .await
        .unwrap();
    assert_eq!(after, (end, 200));
    assert_eq!(engine.detectors[0].states[&201].committed_open, end - 180);
    assert_eq!(engine.detectors[0].states[&1].pending, [(end, end)]);
    engine
        .recover(&items, end + 60, std::slice::from_ref(stored), &stop, &mut after)
        .await
        .unwrap();
    assert_eq!(after, (end, 201));
    assert_eq!(engine.detectors[0].states[&201].recent.len(), 1);
    engine
        .recover(&items, end + 60, std::slice::from_ref(stored), &stop, &mut after)
        .await
        .unwrap();
    assert!(engine.recovery_resume.unwrap() > Instant::now());
    engine
        .recover(&items, end + 60, std::slice::from_ref(stored), &stop, &mut after)
        .await
        .unwrap();
    assert_eq!(after, (0, 0));
    let mut engine = make();
    engine.admit(&items, end + 120);
    engine
        .admit_durable(&items, end + 120, std::slice::from_ref(stored), &stop)
        .await
        .unwrap();
    assert_eq!(engine.detectors[0].states[&201].recent.len(), 1);
    assert_eq!(engine.detectors[0].states[&1].pending, [(end, end)]);
    engine
        .recover(&items, end + 120, std::slice::from_ref(stored), &stop, &mut after)
        .await
        .unwrap();
    let rows = sqlx::query_scalar::<_, Value>(
        "select details from live_setups where algorithm_id=$1 and symbol='R201'",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows, vec![json!(signal)]);
    let one = &items[..1];
    let mut priority = make();
    let mut fresh = one.to_vec();
    fresh[0].symbol = "PRIORITY".into();
    priority.admit(&fresh, end - 180);
    priority.admit_durable(&fresh, end - 180, std::slice::from_ref(stored), &stop).await.unwrap();
    let denied: crate::live::FixedMemory = Box::new(|| None);
    assert!(compute_batch(&denied, &fresh, |_| unreachable!()).unwrap().is_none());
    assert_eq!(priority.live_target(end + 60, Some(end), Some(end)).unwrap(), end);
    let next_close = priority.live_target(end + 300, Some(end), Some(end)).unwrap();
    assert_eq!(next_close, end + 300);
    assert_eq!(priority.live_target(next_close, None, Some(end)).unwrap(), next_close);
    sqlx::query("insert into aggregated_candles select instrument_id,timeframe,$1,$1+300,open,high,low,close,volume,real_minutes,expected_minutes,jsonb_build_object('highTimeUnix',$1::bigint,'lowTimeUnix',$1::bigint),5 from aggregated_candles where end_time_unix=$1").bind(end).execute(pool).await.unwrap();
    priority.warmup(&fresh, &priority.frames(next_close).unwrap(), next_close).await.unwrap();
    priority.persist(&fresh, next_close, &mut BatchOutcome::default(), std::slice::from_ref(stored), &stop).await.unwrap();
    assert_eq!(priority.detectors[0].states[&201].committed_open, next_close);
    assert_eq!(priority.detectors[0].states[&201].pending, [(end, next_close - 60)]);
    let mut cursor = (0, 0);
    for _ in 0..2 {
        priority.recover(&fresh, next_close, std::slice::from_ref(stored), &stop, &mut cursor).await.unwrap();
        assert!(priority.detectors[0].states[&201].pending.is_empty());
        assert_eq!(priority.detectors[0].states[&201].committed_open, next_close);
    }
    let published = sqlx::query_scalar::<_, Value>("select details from live_setups where algorithm_id=$1 and symbol='PRIORITY'")
        .bind(id).fetch_all(pool).await.unwrap();
    assert_eq!(published, vec![json!(signal)]);
    sqlx::query("delete from aggregated_candles where open_time_unix=$1").bind(end).execute(pool).await.unwrap();
    let mut cached = make();
    cached.admit(one, end);
    let frames = cached.frames(end).unwrap();
    cached.load_states(one, &frames).await.unwrap();
    sqlx::query("with moved as (delete from aggregated_candles where end_time_unix=$1 returning *) insert into aggregation_heads select * from moved").bind(end).execute(pool).await.unwrap();
    let old = end - 600;
    sqlx::query("update aggregated_candles set revision=999 where end_time_unix=$1")
        .bind(end - 300)
        .execute(pool)
        .await
        .unwrap();
    cached.warmup(one, &frames, end).await.unwrap();
    for sql in [
        "update aggregated_candles set revision=2,provenance=jsonb_build_object('highTimeUnix',open_time_unix+60,'lowTimeUnix',open_time_unix+120) where end_time_unix=$1",
        "update aggregated_candles set revision=3,high=200,low=1 where end_time_unix=$1",
        "with moved as (delete from aggregation_heads returning *) insert into aggregated_candles select instrument_id,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume+1,real_minutes,expected_minutes,provenance,revision from moved where end_time_unix>$1",
    ] {
        sqlx::query(sql).bind(old).execute(pool).await.unwrap();
        assert_eq!(
            cached
                .refresh(one, &frames, end, &mut BTreeSet::new())
                .await
                .unwrap()
                .1,
            1
        );
        let mut fresh = make();
        fresh.admit(one, end);
        fresh.load_states(one, &frames).await.unwrap();
        fresh.warmup(one, &frames, end).await.unwrap();
        let a = &cached.states[&201].windows;
        let b = &fresh.states[&201].windows;
        let event = |w: &Vec<VecDeque<TriangleFrameEvent>>| {
            let e = w[0].iter().find(|e| e.close_at == old).unwrap();
            (e.extrema, e.bar)
        };
        assert_eq!(event(a), event(b));
        assert_eq!(a[0].back().unwrap().bar, b[0].back().unwrap().bar);
        let eval = |w: &Vec<VecDeque<TriangleFrameEvent>>| {
            evaluate_instrument(params, w, &HashSet::from([end]), end - 180).unwrap()
        };
        assert_eq!(eval(a), eval(b));
    }
    sqlx::query("insert into aggregated_candles select instrument_id,timeframe,$1,$1+300,open,high,low,close,volume,real_minutes,expected_minutes,jsonb_build_object('highTimeUnix',$1::bigint,'lowTimeUnix',$1::bigint),5 from aggregated_candles where end_time_unix=$1").bind(end).execute(pool).await.unwrap();
    let next = cached.frames(end + 300).unwrap();
    for expected in [1, 0] {
        assert_eq!(
            cached
                .refresh(one, &next, end + 300, &mut BTreeSet::new())
                .await
                .unwrap()
                .1,
            expected
        );
    }
    sqlx::query("delete from aggregated_candles where open_time_unix=$1")
        .bind(end)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("update aggregated_candles set high=$1::text::numeric,low=$2::text::numeric,provenance=jsonb_build_object('highTimeUnix',open_time_unix,'lowTimeUnix',open_time_unix) where end_time_unix=$3").bind(window[window.len()-3].bar.unwrap().high.to_string()).bind(window[window.len()-3].bar.unwrap().low.to_string()).bind(old).execute(pool).await.unwrap();
    let mut late = items[..1].to_vec();
    late[0].symbol = "GAP".into();
    let mut engine = make();
    let deny: crate::live::FixedReserve = Arc::new(|_| None);
    let market = Arc::new(MarketDataClient::new("http://127.0.0.1:0", "fixture"));
    engine.catalog = Some((Instant::now(), late.clone()));
    let fallback = engine.run(market.clone(), Arc::new(AtomicBool::new(false)), Arc::new(Notify::new()), &deny);
    assert!(tokio::time::timeout(Duration::from_secs(3), fallback).await.unwrap().unwrap());
    let mut engine = make();
    engine.admit(&late, end - 180);
    engine
        .admit_durable(&late, end - 180, std::slice::from_ref(stored), &stop)
        .await
        .unwrap();
    sqlx::query("delete from aggregated_candles where end_time_unix=$1")
        .bind(end - 300)
        .execute(pool)
        .await
        .unwrap();
    let frames = engine.frames(end).unwrap();
    engine.warmup(&late, &frames, end).await.unwrap();
    let state = &engine.states[&201];
    assert!(state.windows[0].len() > frames[0].bars as usize);
    assert_eq!(
        state.windows[0].front().unwrap().open_at,
        frames[0].start_unix
    );
    assert!(state.windows[0].back().unwrap().bar.is_some());
    assert!(
        evaluate_instrument(
            params,
            &state.windows,
            &HashSet::from([end]),
            engine.detectors[0].states[&201].emit_from
        )
        .unwrap()
        .is_empty()
    );
    engine
        .persist(&late, end, &mut BatchOutcome::default(), std::slice::from_ref(stored), &stop)
        .await
        .unwrap();
    assert_eq!(
        engine.detectors[0].states[&201].pending,
        [(end, end)],
        "live lost warmup gap"
    );
    let later = end + 50 * 60;
    engine
        .warmup(&late, &engine.frames(later).unwrap(), later)
        .await
        .unwrap();
    engine
        .persist(&late, later, &mut BatchOutcome::default(), std::slice::from_ref(stored), &stop)
        .await
        .unwrap();
    drop(engine);
    let now = end + 53 * 60;
    let mut engine = make();
    engine.catalog = Some((Instant::now(), late.clone()));
    assert!(engine.has_window_checkpoint(&late).await.unwrap());
    let denied = engine.run(market, Arc::new(AtomicBool::new(false)), Arc::new(Notify::new()), &deny);
    assert!(tokio::time::timeout(Duration::from_millis(250), denied).await.is_err());
    assert!(engine.states.is_empty() && engine.lease.is_none());
    let mut engine = make();
    engine.admit(&late, now);
    engine
        .admit_durable(&late, now, std::slice::from_ref(stored), &stop)
        .await
        .unwrap();
    let mut cursor = (0, 0);
    engine
        .recover(&late, now, std::slice::from_ref(stored), &stop, &mut cursor)
        .await
        .unwrap();
    assert_eq!(cursor, (end, 201));
    assert_eq!(
        engine.detectors[0].states[&201].pending[0].0, end,
        "recovery lost warmup gap"
    );
    sqlx::raw_sql("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1;update telegram_registry set channels='[{\"id\":\"fixture\",\"name\":\"Fixture\"}]' where owner_id='admin'").execute(pool).await.unwrap();
    sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) values('admin',$1,array['fixture'],'immediate')").bind(id).execute(pool).await.unwrap();
    let bar = window[window.len() - 2].bar.unwrap();
    sqlx::query("insert into aggregated_candles values(201,'5m',$1,$2,$3::text::numeric,$4::text::numeric,$5::text::numeric,$6::text::numeric,1,5,5,jsonb_build_object('highTimeUnix',$1::bigint,'lowTimeUnix',$1::bigint)),(201,'5m',$7,$8,'NaN',1,1,1,1,5,5,'{}')").bind(bar.open_at).bind(end-300).bind(bar.open.to_string()).bind(bar.high.to_string()).bind(bar.low.to_string()).bind(bar.close.to_string()).bind(end).bind(end+300).execute(pool).await.unwrap();
    for until in [now, end] {
        let mut engine = make();
        engine.admit(&late, now);
        engine
            .admit_durable(&late, now, std::slice::from_ref(stored), &stop)
            .await
            .unwrap();
        let mut cursor = (0, 0);
        engine
            .recover(&late, until, std::slice::from_ref(stored), &stop, &mut cursor)
            .await
            .unwrap();
        if until == now {
            assert_eq!(cursor, (end, 201));
            assert_eq!(engine.detectors[0].states[&201].recent.len(), 1);
        }
        assert_eq!(engine.detectors[0].states[&201].committed_open, later);
        assert_eq!(engine.detectors[0].states[&201].pending[0].0, end + 300);
    }
    let rows=sqlx::query_as::<_,(Value,String)>("select details,telegram_delivery_status from live_setups where algorithm_id=$1 and symbol='GAP'").bind(id).fetch_all(pool).await.unwrap();
    assert_eq!(rows, vec![(json!(signal), "expired".into())]);
}

pub(in crate::live::fixed) async fn route_figure<const B: bool>(pool: &PgPool, end: i64) -> (Value, Value) {
    empty_aggregates(pool).await;
    let stored = figure_settings("2", "recognition");
    let params = super::super::triangle_frames::decode_params::<B>(&stored).unwrap().unwrap();
    let bars = params.indicator_params().warmup_frames(end).unwrap()[0].bars;
    let window = figure_window::<B>(end, 12, bars.into());
    for event in &window { insert_event(pool, event).await; }
    let expected = evaluate_instrument(&params, &[window], &HashSet::from([end]), end-60).unwrap();
    assert_eq!(expected.len(), 1);
    (stored, json!(expected[0]))
}

async fn insert_event(pool: &PgPool, event: &TriangleFrameEvent) {
    let b = event.bar.unwrap();
    sqlx::query("insert into aggregated_candles values(201,'5m',$1,$2,$3::text::numeric,$4::text::numeric,$5::text::numeric,$6::text::numeric,1,5,5,jsonb_build_object('highTimeUnix',$1::bigint,'lowTimeUnix',$1::bigint))").bind(event.open_at).bind(event.close_at).bind(b.open.to_string()).bind(b.high.to_string()).bind(b.low.to_string()).bind(b.close.to_string()).execute(pool).await.unwrap();
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn missing_floor_isolated_through_rotation_and_recovery() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
    let end = 1_800_000_000;
    let (stored, expected) = route_figure::<true>(pool, end).await;
    let mut specs = Vec::new();
    for tp in [4, 6] {
        let plan = json!({"direction":"long","tpPct":tp,"slPct":2,"timeShiftMinutes":0,"priceChangePct":null});
        let id = sqlx::query_scalar("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,fixed_analytics,enabled)
            values('admin','triangles_bullish','2',$1,$2,true) returning id")
            .bind(&stored["params"]).bind(&plan).fetch_one(pool).await.unwrap();
        specs.push(profile_spec(id, "2", stored["params"].clone(), plan));
    }
    let bad = specs[0].profile_id.unwrap();
    let good = specs[1].profile_id.unwrap();
    sqlx::query("insert into triangle_fixed_profile_checkpoints(profile_id,algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open)
        values($1,'triangles_bullish','2','fixture','linear:S201',7,$2,$3,null)")
        .bind(bad).bind(end-60).bind(vec![7u8;64]).execute(pool).await.unwrap();
    let mut engine = Engine::with_detectors(pool.clone(),pool.clone(),"triangles_bullish",specs);
    let slots = Arc::new(tokio::sync::Semaphore::new(2));
    engine.lease = Some((Box::new(move || Some(Box::new(slots.clone().try_acquire_owned().ok()?))), 1));
    let current = engine.current_stored_all().await.unwrap().unwrap();
    let stop = AtomicBool::new(false);
    let items = [201,202,203].map(|id| CatalogInstrument { id, exchange:"fixture".into(),
        category:"linear".into(), symbol:format!("S{id}"), status:"active".into() });
    for (index, pair) in [&items[..2], &items[1..], &items[..2]].into_iter().enumerate() {
        let now = end - 60 + index as i64 * 60;
        engine.admit(pair, now);
        engine.admit_durable(pair, now, &current, &stop).await.unwrap();
        for detector in &engine.detectors {
            assert_eq!(detector.states.len() + detector.missing_floor.len(), 2);
            assert_eq!(detector.states[&202].emit_from, end - 60);
        }
        assert_eq!(engine.status(0, now, Instant::now(), None)["missingEmissionFloor"], usize::from(index != 1));
        assert_eq!(engine.status(1, now, Instant::now(), None)["missingEmissionFloor"], 0);
    }
    assert_eq!(engine.detectors[1].states[&201].emit_from, end-60);
    engine.recover(&items[..1], end, &current, &stop, &mut (0,0)).await.unwrap();
    let rows: Vec<(i64,Value)> = sqlx::query_as("select fixed_profile_id,details from live_setups").fetch_all(pool).await.unwrap();
    assert_eq!(rows, [(good,expected)]);
    assert_eq!(engine.detectors[1].states[&201].committed_open, end);
    assert_eq!(sqlx::query_as::<_,(i64,i64,Option<i64>)>("select generation,next_open,emit_from_open from triangle_fixed_profile_checkpoints where profile_id=$1 and instrument='linear:S201'")
        .bind(bad).fetch_one(pool).await.unwrap(), (7,end-60,None));
    engine.admit(&[],end);
    assert!(engine.detectors.iter().all(|d| d.states.is_empty() && d.missing_floor.is_empty()));
    db.close().await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn live_detector_failure_isolated_across_restart() {
    detector_failure_across_restart(false, false).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn recovery_yields_then_isolates_detector_failure() {
    detector_failure_across_restart(true, false).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn cold_start_between_closes_warms_without_publication() {
    check_between_closes(false).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn late_warmup_bar_before_admission_updates_ready_without_publication() {
    check_between_closes(true).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn window_gap_rotation_and_reenable() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    let params = super::super::triangle_frames::decode_params::<true>(&figure_settings("2", "recognition")).unwrap().unwrap();
    let id = params.identity().algorithm_id;
    let mut engine = Engine::new(pool.clone(), pool.clone(), params, id, "2".into(), None, serde_json::Value::Null);
    let items = [CatalogInstrument { id:201, exchange:"fixture".into(), category:"linear".into(), symbol:"T201".into(), status:"active".into() }];
    let end = 1_800_000_000;
    let frames = engine.frames(end).unwrap();
    let mut state = InstrumentState::new(1);
    state.windows[0] = figure_window::<true>(end, 12, 130);
    for event in state.windows[0].iter_mut().rev().step_by(2) { event.bar = None; }
    engine.states.insert(201, state);
    engine.detectors[0].states.insert(201, DetectorState::new(end, engine.config_hash.clone()));
    let mut cursor = (0, 0);
    let gaps = engine.warmup_gaps(&items, &frames, end, &mut cursor);
    assert_eq!(gaps.len(), 64);
    assert_eq!(engine.warmup_gaps(&items, &frames, end, &mut cursor),
        vec![(201, "5m".into(), end - 129*300, end - 128*300)]);
    assert_eq!(cursor, (0, 0));
    sqlx::raw_sql("create table aggregation_targets(instrument_id int,timeframe text,enabled boolean,revision bigint);
        create table instrument_watermarks(instrument_id int,latest_open_time timestamptz);
        create table aggregation_jobs(idempotency_key text unique,status text,kind text,instrument_id int,
            timeframes text[],from_unix bigint,to_unix bigint);
        insert into aggregation_targets values(201,'5m',true,7);
        insert into instrument_watermarks values(201,to_timestamp(1799999400));
        insert into aggregation_jobs values('live-warmup:window:201:5m:1799999100:1799999400:7','done'),
            ('live-warmup:window:201:5m:1799998500:1799998800:7','failed')").execute(pool).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let app = axum::Router::new().route("/v1/aggregates/jobs", axum::routing::post(move |axum::Json(body): axum::Json<Value>| async move {
        tx.send(body).await.unwrap();
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = Arc::new(MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture"));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let send = || recovery::request_windows(pool.clone(), market.clone(), gaps[..4].to_vec());
    send().await.unwrap();
    assert_eq!(rx.try_recv().unwrap()["fromUnix"], end - 2100);
    assert!(rx.try_recv().is_err());
    sqlx::query("update aggregation_targets set enabled=false,revision=8").execute(pool).await.unwrap();
    send().await.unwrap();
    assert!(rx.try_recv().is_err());
    sqlx::query("update aggregation_targets set enabled=true,revision=9").execute(pool).await.unwrap();
    send().await.unwrap();
    assert_eq!(rx.len(), 3);
    while let Ok(body) = rx.try_recv() { assert!(body["idempotencyKey"].as_str().unwrap().ends_with(":9")); }
    sqlx::query("insert into aggregation_jobs values('live-warmup:window:201:5m:1799997900:1799999400:9',
        'running','history',201,array['5m'],1799997900,1799999400)").execute(pool).await.unwrap();
    let remaining = || recovery::request_windows(pool.clone(), market.clone(), vec![
        (201, "5m".into(), 1799998500, 1799999400),
        (201, "5m".into(), 1799997000, 1799997600),
    ]);
    remaining().await.unwrap();
    assert_eq!(rx.try_recv().unwrap()["fromUnix"], 1799997000);
    assert!(rx.try_recv().is_err());
    sqlx::query("update aggregation_jobs set status='failed' where status='running'").execute(pool).await.unwrap();
    remaining().await.unwrap();
    assert_eq!(rx.len(), 2);
    server.abort();
    db.close().await;
}

async fn check_between_closes(late: bool) {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    empty_aggregates(pool).await;
    let stored = figure_settings("2", "recognition");
    let params = super::super::triangle_frames::decode_params::<true>(&stored).unwrap().unwrap();
    let id = params.identity().algorithm_id;
    setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
    setups_db::settings_set(pool, &format!("algorithm:{id}"), &stored).await.unwrap();
    let end = chrono::Utc::now().timestamp().div_euclid(300) * 300;
    let minute = end + 120;
    let mut engine = Engine::new(pool.clone(), pool.clone(), params, id, "2".into(), None, serde_json::Value::Null);
    let events = figure_window::<true>(end, 12, engine.frames(minute).unwrap()[0].bars.into());
    let delayed = &events[events.len() - 2];
    for event in &events {
        if !late || event.close_at != delayed.close_at {
            insert_event(pool, event).await;
        }
    }
    engine.catalog = Some((Instant::now(), vec![CatalogInstrument {
        id: 201, exchange:"fixture".into(), category:"linear".into(), symbol:"T201".into(), status:"active".into()
    }]));
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    engine.timed_scan = Some((minute, Instant::now(), tx));
    sqlx::raw_sql("create table aggregation_targets(instrument_id int,timeframe text,enabled boolean,revision bigint);
        create table instrument_watermarks(instrument_id int,latest_open_time timestamptz);
        create table aggregation_jobs(idempotency_key text unique,status text,kind text,instrument_id int,
            timeframes text[],from_unix bigint,to_unix bigint);
        insert into aggregation_targets values(201,'5m',true,7)").execute(pool).await.unwrap();
    sqlx::query("insert into instrument_watermarks values(201,to_timestamp($1))").bind(end as f64).execute(pool).await.unwrap();
    let (sent, mut received) = tokio::sync::mpsc::channel(2);
    let app = axum::Router::new().route("/v1/aggregates/jobs", axum::routing::post(move |axum::Json(body): axum::Json<Value>| async move {
        sent.send(body).await.unwrap();
        std::future::pending::<()>().await
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = Arc::new(MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture"));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let stop = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());
    let reserve: crate::live::FixedReserve = Arc::new(|_| Some(Box::new(|| Some(Box::new(())))));
    let observe = async {
        if late {
            let (_, recovery, initial) = rx.recv().await.unwrap();
            assert_eq!(recovery, None);
            assert_eq!(initial["ready"], 0);
            assert_eq!(initial["waitingFrames"]["5m"], 1);
            assert_eq!(initial["pendingInstruments"], 0);
            let request = received.recv().await.unwrap();
            assert_eq!(request, json!({"instrumentId":201,"timeframes":["5m"],"fromUnix":delayed.open_at,
                "toUnix":delayed.close_at,"idempotencyKey":format!("live-warmup:window:201:5m:{}:{}:7", delayed.open_at, delayed.close_at)}));
            insert_event(pool, delayed).await;
            notify.notify_one();
        }
        let (_, _, status) = rx.recv().await.unwrap();
        stop.store(true, Ordering::SeqCst);
        notify.notify_one();
        status
    };
    let (result, status) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(engine.run(market, stop.clone(), notify.clone(), &reserve), observe)
    }).await.unwrap();
    server.abort();
    let count = sqlx::query_scalar::<_, i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap();
    db.close().await;
    assert!(!result.unwrap());
    assert_eq!(status["ready"], 1, "{status}");
    assert_eq!(status["readyFrames"]["5m"], 1);
    let state = &engine.states[&201];
    assert_eq!(state.last_close, [end]);
    assert!(state.windows[0].iter().any(|e| e.close_at == delayed.close_at && e.bar.is_some()));
    let detector = &engine.detectors[0].states[&201];
    assert_eq!((detector.emit_from, detector.committed_open, detector.generation), (minute, minute, 1));
    assert_eq!(count, 0);
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn shared_detector_failure_preserves_sibling_live_and_recovery() {
    detector_failure_across_restart(false, true).await;
    detector_failure_across_restart(true, true).await;
}

async fn detector_failure_across_restart(recovery: bool, shared: bool) {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    empty_aggregates(pool).await;
    let stored = figure_settings("2", "recognition");
    let params = super::super::triangle_frames::decode_params::<true>(&stored).unwrap().unwrap();
    let id = params.identity().algorithm_id;
    setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
    setups_db::settings_set(pool, &format!("algorithm:{id}"), &stored).await.unwrap();
    let end = chrono::Utc::now().timestamp().div_euclid(300) * 300;
    let items: Vec<_> = (201..=202).map(|id| CatalogInstrument {
        id, exchange:"fixture".into(), category:"linear".into(), symbol:format!("T{id}"), status:"active".into()
    }).collect();
    let mut profiles = Vec::new();
    if shared {
        for tp in [4, 6] {
            let plan = json!({"direction":"long","tpPct":tp,"slPct":2,"timeShiftMinutes":0,"priceChangePct":null});
            let profile: i64 = sqlx::query_scalar("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,fixed_analytics,enabled)
                values('admin',$1,'2',$2,$3,true) returning id")
                .bind(id).bind(&stored["params"]).bind(&plan).fetch_one(pool).await.unwrap();
            profiles.push((profile, plan));
        }
    }
    let fresh = || if shared {
        Engine::with_detectors(pool.clone(), pool.clone(), id, profiles.iter()
            .map(|(key, plan)| profile_spec(*key, "2", stored["params"].clone(), plan.clone())).collect())
    } else {
        Engine::new(pool.clone(), pool.clone(), params.clone(), id, "2".into(), None, serde_json::Value::Null)
    };
    let mut engine = fresh();
    for event in figure_window::<true>(end, 12, engine.frames(end).unwrap()[0].bars.into()) {
        insert_event(pool, &event).await;
    }
    sqlx::query("insert into aggregated_candles select 202,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume,real_minutes,expected_minutes,provenance from aggregated_candles").execute(pool).await.unwrap();
    engine.admit(&items, end-60);
    let current = engine.current_stored_all().await.unwrap().unwrap();
    engine.admit_durable(&items, end-60, &current, &AtomicBool::new(false)).await.unwrap();
    for (failed, published) in [(vec![201,202],0), (vec![201],1), (vec![],2)] {
        let mut run = fresh();
        run.catalog = Some((Instant::now(), items.clone()));
        run.fail_evaluation.extend(failed.iter().map(|&id| (0, id)));
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        run.timed_scan = Some((if recovery { end + 60 } else { end }, Instant::now(), tx));
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let reserve: crate::live::FixedReserve = Arc::new(move |_| {
            let deny_once = AtomicBool::new(!recovery);
            Some(Box::new(move || {
                if deny_once.swap(false, Ordering::SeqCst) { return None; }
                Some(Box::new(()))
            }))
        });
        let market = Arc::new(MarketDataClient::new("http://127.0.0.1:1", "fixture"));
        let priority = recovery.then(setups_domain::live_priority::Guard::acquire);
        let observe = async {
            if recovery {
                assert!(tokio::time::timeout(Duration::from_millis(250), rx.recv()).await.is_err());
                drop(priority);
                notify.notify_one();
            }
            let (_, _, status) = rx.recv().await.unwrap();
            stop.store(true, Ordering::SeqCst);
            notify.notify_one();
            status
        };
        let (result, status) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(run.run(market, stop.clone(), notify.clone(), &reserve), observe)
        }).await.unwrap();
        assert!(!result.unwrap());
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), published + if shared { 2 } else { 0 }, "{status}");
        if shared {
            let sibling = profiles[1].0;
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(distinct symbol) from live_setups where fixed_profile_id=$1")
                .bind(sibling).fetch_one(pool).await.unwrap(), 2);
            assert_eq!(sqlx::query_scalar::<_,i32>("select errors from fixed_live_profile_status where profile_id=$1")
                .bind(sibling).fetch_one(pool).await.unwrap(), 0);
            for key in [201,202] {
                assert_eq!(run.detectors[1].states[&key].committed_open, end);
                if failed.contains(&key) { assert_eq!(run.detectors[0].states[&key].generation, 1); }
            }
        }
        assert_eq!(status["errors"], failed.len());
        assert_eq!(status["evaluationErrors"], failed.len());
        assert_eq!(status["liveBoundaryMs"].is_null(), recovery);
        for field in ["windowRefreshMs", "cpuRetryWaitMs", "batchEvaluationMs"] {
            assert_eq!(status[field].is_null(), recovery, "{status}");
        }
        if !recovery {
            let wait = status["cpuRetryWaitMs"].as_u64().unwrap();
            assert!(wait >= 200);
            assert!(wait + status["batchEvaluationMs"].as_u64().unwrap()
                + status["windowRefreshMs"].as_u64().unwrap() <= status["liveBoundaryMs"].as_u64().unwrap());
        }
        if failed.len() == 1 {
            assert_eq!(status["state"], "lagging");
            if !recovery { assert_eq!(status["ready"], 1); }
        }
        if recovery {
            assert_eq!(status["targetUnix"], end);
            assert_eq!(status["lateSetups"], if shared && published == 0 { 2 } else { i64::from(published > 0) });
        }
        for key in failed {
            assert_eq!(run.detectors[0].states[&key].committed_open, end-60);
            assert!(run.detectors[0].states[&key].recent.is_empty());
        }
    }
    db.close().await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16, physical 30s readiness window"]
async fn physical_polling_then_recovery() {
    check_polling_then_recovery(RetryCase::Polling).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn fresh_pending_retries_during_history_backoff() {
    check_polling_then_recovery(RetryCase::Pending).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn fresh_cursor_retries_during_history_backoff() {
    check_polling_then_recovery(RetryCase::Cursor).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn fresh_batch_minute_boundary() {
    for offset in [0, 60] {
        check_polling_then_recovery(RetryCase::Batch(offset)).await;
    }
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn first_retry_minute_boundary() {
    for offset in [0, 60] {
        check_polling_then_recovery(RetryCase::First(offset)).await;
    }
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16 load test"]
async fn dense_tail_publication() {
    check_polling_then_recovery(RetryCase::DenseTail).await;
}

enum RetryCase { Polling, Pending, Cursor, Batch(i64), First(i64), DenseTail }

async fn check_polling_then_recovery(case: RetryCase) {
    use axum::{Json, Router, routing::get};
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    empty_aggregates(pool).await;
    let stored = figure_settings("2", "recognition");
    let params = super::super::triangle_frames::decode_params::<true>(&stored).unwrap().unwrap();
    let id = params.identity().algorithm_id;
    setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
    setups_db::settings_set(pool, &format!("algorithm:{id}"), &stored).await.unwrap();
    let mut engine = Engine::new(pool.clone(), pool.clone(), params, id, "2".into(), None, serde_json::Value::Null);
    let end = chrono::Utc::now().timestamp().div_euclid(300) * 300;
    let mut window = figure_window::<true>(end, 12, engine.frames(end).unwrap()[0].bars.into());
    let expected = evaluate_instrument(&engine.params, std::slice::from_ref(&window), &HashSet::from([end]), end-60).unwrap();
    assert_eq!(expected.len(), 1);
    let last = window.pop_back().unwrap();
    for event in &window { insert_event(pool, event).await; }
    let tail = if matches!(case, RetryCase::DenseTail) { 825 } else { 201 };
    let item = CatalogInstrument { id:tail, exchange:"fixture".into(), category:"linear".into(), symbol:"POLL".into(), status:"active".into() };
    let stop = Arc::new(AtomicBool::new(false));
    let start = if matches!(case, RetryCase::Cursor) { end - 960 } else { end - 60 };
    engine.admit(std::slice::from_ref(&item), start);
    engine.admit_durable(&[item.clone()], start, std::slice::from_ref(&stored), &stop).await.unwrap();
    if !matches!(case, RetryCase::Polling) {
        engine.lease = Some((Box::new(|| Some(Box::new(()))), 1));
        let items = [item];
        let mut after = (0, 0);
        if let RetryCase::First(offset) = case {
            insert_event(pool, &last).await;
            assert_eq!(engine.fresh_cursor, (0, 0));
            assert!(engine.detectors[0].states[&201].pending.is_empty());
            let resume = Instant::now() + Duration::from_secs(60);
            engine.recovery_resume = Some(resume);
            engine.recover(&items, end + offset, std::slice::from_ref(&stored), &stop, &mut after).await.unwrap();
            assert!(Instant::now() < resume);
            let rows = sqlx::query_scalar::<_, Value>("select details from live_setups").fetch_all(pool).await.unwrap();
            let lag = end - engine.detectors[0].states[&201].committed_open;
            assert_eq!(lag, 0, "offset={offset}");
            assert_eq!(rows, vec![json!(expected[0])]);
            db.close().await;
            return;
        }
        if matches!(case, RetryCase::Batch(_) | RetryCase::DenseTail) {
            let offset = if let RetryCase::Batch(offset) = case { offset } else { 0 };
            let mut batch = items.to_vec();
            for id in 1..tail {
                let mut other = items[0].clone();
                other.id = id;
                other.symbol = format!("BATCH{id}");
                batch.push(other);
            }
            let settings = std::slice::from_ref(&stored);
            engine.admit(&batch, start);
            engine.admit_durable(&batch, start, settings, &stop).await.unwrap();
            insert_event(pool, &last).await;
            if tail == 825 {
                sqlx::raw_sql("update aggregated_candles set instrument_id=825;
                    insert into aggregated_candles select i,'5m',t,t+300,70,72,68,70,1,
                    case when t=last_open-300 then 4 else 5 end,5,jsonb_build_object('highTimeUnix',t,'lowTimeUnix',t),1,now()
                    from generate_series(1,824)i cross join (select open_time_unix t,max(open_time_unix) over() last_open from aggregated_candles) bars;
                    create index on aggregated_candles(instrument_id,timeframe,open_time_unix); analyze aggregated_candles").execute(pool).await.unwrap();
            }
            let resume = Instant::now() + Duration::from_secs(60);
            engine.recovery_resume = Some(resume);
            let started = Instant::now();
            for last_id in (200..tail).step_by(200) {
                engine.recover(&batch, end, settings, &stop, &mut after).await.unwrap();
                assert_eq!(engine.fresh_cursor, (end, last_id));
                assert!(engine.detectors[0].states[&tail].committed_open < end);
            }
            engine.recover(&batch, end + offset, settings, &stop, &mut after).await.unwrap();
            assert!(Instant::now() < resume);
            let count = sqlx::query_scalar::<_, i64>("select count(*) from live_setups where symbol='POLL'").fetch_one(pool).await.unwrap();
            eprintln!("tail={tail} SQL visible {:?}", started.elapsed());
            if tail == 825 {
                assert_eq!(engine.detectors[0].states.values().filter(|s| !s.pending.is_empty()).count(), 824);
            }
            let lag = end - engine.detectors[0].states[&tail].committed_open;
            assert_eq!(engine.fresh_cursor, (end, tail));
            assert_eq!((lag, count), (0, 1), "offset={offset}");
            db.close().await;
            return;
        }
        if matches!(case, RetryCase::Cursor) {
            let mut older = items[0].clone();
            older.id = 202;
            older.symbol = "OLDER".into();
            let both = [items[0].clone(),older];
            engine.admit(&both, end-12000);
            engine.admit_durable(&both, end-60, std::slice::from_ref(&stored), &stop).await.unwrap();
            let old = engine.detectors[0].states.get_mut(&202).unwrap();
            old.committed_open = end;
            old.emit_from = end - 12000;
            old.pending = (1..=39).rev().map(|n| (end-n*300,end-n*300)).collect();
            insert_event(pool, &last).await;
            let mut history = (end - 11700, 202);
            // The previous fresh sweep stopped just before instrument 201.
            engine.fresh_cursor = (end - 300, 200);
            engine.recover(&both, end - 300, std::slice::from_ref(&stored), &stop, &mut history).await.unwrap();
            assert_eq!(history, (end - 11400, 202));
            assert_eq!(engine.fresh_cursor, (end - 300, 200));
            assert!(engine.fresh_turn);
            let before = engine.detectors[0].states[&201].committed_open;
            assert!(before < end);
            assert!(engine.detectors[0].states[&201].pending.is_empty());
            engine.recover(&both,end,std::slice::from_ref(&stored),&stop,&mut history).await.unwrap();
            assert_eq!(engine.detectors[0].states[&201].committed_open,end);
            assert_eq!(engine.detectors[0].states[&201].pending, [(end - 900, end - 60)]);
            assert_eq!(history, (end - 11400, 202));
            assert_eq!(engine.fresh_cursor, (end, 201));
            assert!(engine.recovery_resume.is_none());
            assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), 1);
            engine.recover(&both, end, std::slice::from_ref(&stored), &stop, &mut history).await.unwrap();
            assert_eq!(history, (end - 11100, 202));
            engine.recover(&both,end,std::slice::from_ref(&stored),&stop,&mut history).await.unwrap();
            assert_eq!(engine.detectors[0].states[&201].pending, [(end - 900, end - 60)]);
            assert_eq!(engine.detectors[0].states[&201].committed_open,end);
            assert_eq!(sqlx::query_scalar::<_,Value>("select details from live_setups").fetch_all(pool).await.unwrap(),vec![json!(expected[0])]);
            assert_eq!(engine.detectors[0].states[&202].pending.len(),39);
            drop(engine);
            for event in figure_window::<true>(end, 12, window.len() as i64 + 4).iter().take(3) {
                insert_event(pool, event).await;
            }
            let settings = std::slice::from_ref(&stored);
            for pass in 0..2 {
                let params = super::super::triangle_frames::decode_params::<true>(&stored).unwrap().unwrap();
                let mut restarted = Engine::new(pool.clone(), pool.clone(), params, id, "2".into(), None, Value::Null);
                restarted.admit(&items, end);
                restarted.admit_durable(&items, end, settings, &stop).await.unwrap();
                restarted.lease = Some((Box::new(|| Some(Box::new(()))), 1));
                assert_eq!(restarted.detectors[0].states[&201].committed_open, end);
                if pass == 0 {
                    assert_eq!(restarted.detectors[0].states[&201].pending, [(end - 900, end - 60)]);
                    let mut cursor = (0, 0);
                    for at in [end - 900, end - 600, end - 300] {
                        restarted.recover(&items, end, settings, &stop, &mut cursor).await.unwrap();
                        assert_eq!(cursor, (at, 201));
                    }
                }
                assert!(restarted.detectors[0].states[&201].pending.is_empty());
            }
            assert_eq!(sqlx::query_scalar::<_, Value>("select details from live_setups").fetch_all(pool).await.unwrap(), vec![json!(expected[0])]);
            db.close().await;
            return;
        }
        for _ in 0..2 {
            engine.recover(&items, end, std::slice::from_ref(&stored), &stop, &mut after).await.unwrap();
        }
        let resume = engine.recovery_resume.unwrap();
        assert_eq!(engine.detectors[0].states[&201].pending, [(end, end)]);
        insert_event(pool, &last).await;
        engine.recover(&items, end, std::slice::from_ref(&stored), &stop, &mut after).await.unwrap();
        assert!(resume > Instant::now());
        assert_eq!(engine.recovery_resume, Some(resume));
        assert!(engine.detectors[0].states[&201].pending.is_empty());
        assert_eq!(sqlx::query_scalar::<_, Value>("select details from live_setups").fetch_all(pool).await.unwrap(), vec![json!(expected[0])]);
        db.close().await;
        return;
    }
    sqlx::raw_sql("create table aggregation_targets(instrument_id bigint,timeframe text,enabled boolean,revision bigint);
        create table instrument_watermarks(instrument_id bigint,latest_open_time timestamptz);
        create table aggregation_jobs(idempotency_key text,status text,kind text,instrument_id bigint,
            timeframes text[],from_unix bigint,to_unix bigint,checkpoint jsonb);
        insert into aggregation_targets values(201,'5m',true,7)").execute(pool).await.unwrap();
    sqlx::query("insert into instrument_watermarks values(201,to_timestamp($1))").bind((end-60) as f64).execute(pool).await.unwrap();
    sqlx::query("insert into aggregation_jobs(status,kind,instrument_id,checkpoint) values('running','live',201,$1)")
        .bind(json!({"live":{"floors":{"5m":end}}})).execute(pool).await.unwrap();
    let queue = pool.clone();
    let app = Router::new().route("/v1/instruments", get(move || {
        let body = json!({"instruments":[item]});
        async move { Json(body) }
    })).route("/v1/aggregates/jobs", axum::routing::post(move |Json(body): Json<Value>| {
        let queue = queue.clone();
        async move {
            sqlx::query("insert into aggregation_jobs values($1,'queued','history',$2,$3,$4,$5,null)")
                .bind(body["idempotencyKey"].as_str().unwrap()).bind(body["instrumentId"].as_i64().unwrap())
                .bind(serde_json::from_value::<Vec<String>>(body["timeframes"].clone()).unwrap())
                .bind(body["fromUnix"].as_i64().unwrap()).bind(body["toUnix"].as_i64().unwrap())
                .execute(&queue).await.unwrap();
            axum::http::StatusCode::ACCEPTED
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = Arc::new(MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture"));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let notify = Arc::new(Notify::new());
    let reserve: crate::live::FixedReserve = Arc::new(|_| Some(Box::new(|| Some(Box::new(())))));
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let start = Instant::now();
    engine.timed_scan = Some((end, start, tx));
    let run = engine.run(market, stop.clone(), notify.clone(), &reserve);
    let observe = async {
        let mut times = Vec::new();
        tokio::time::sleep(READINESS_MAX).await;
        let keys = sqlx::query_scalar::<_, String>("select idempotency_key from aggregation_jobs where kind='history'")
            .fetch_all(pool).await.unwrap();
        assert_eq!(keys, [format!("live-warmup:window:201:5m:{}:{end}:7", end-300)]);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), 0);
        insert_event(pool, &last).await;
        loop {
            let (elapsed, recovery, status) = rx.recv().await.unwrap();
            assert_eq!(status["errors"], 0, "{status}");
            assert_eq!(status["targetUnix"], end);
            if let Some(at) = recovery {
                assert_eq!(at, end);
                assert_eq!(status["lateSetups"], 1);
                assert_eq!(status["sqlRequests"], 1);
                assert_eq!(status["ready"], 1, "{status}");
                assert_eq!(status["readyFrames"]["5m"], 1);
                assert_eq!(status["pendingFrameCloses"], 0);
                assert_eq!(status["pendingInstruments"], 0);
                eprintln!("live polls={} last={:?} recovery={elapsed:?}", times.len(), times.last());
                break;
            }
            assert_eq!(status["pendingFrameCloses"], 1);
            assert_eq!(status["sqlRequests"], 1);
            times.push(elapsed);
        }
        assert!(times.len() >= 20);
        assert!(times.windows(2).all(|p| (READINESS_POLL..Duration::from_secs(3)).contains(&(p[1]-p[0]))));
        tokio::time::sleep(STATUS_POLL + Duration::from_millis(500)).await;
        stop.store(true, Ordering::SeqCst);
        notify.notify_one();
        Instant::now()
    };
    let (result, stopping) = tokio::time::timeout(Duration::from_secs(50), async { tokio::join!(run, observe) }).await.unwrap();
    assert!(!result.unwrap());
    assert!(stopping.elapsed() < STATUS_POLL);
    server.abort();
    let rows = sqlx::query_as::<_, (i64, Value)>("select extract(epoch from close_time)::bigint,details from live_setups").fetch_all(pool).await.unwrap();
    assert_eq!(rows, vec![(end, json!(expected[0]))]);
    assert_eq!(engine.states[&201].windows[0].back().unwrap().bar, last.bar);
    assert!(engine.states[&201].versions[&0].contains_key(&end));
    assert_eq!(engine.detectors[0].states[&201].committed_open, end);
    assert!(engine.detectors[0].states[&201].pending.is_empty());
    db.close().await;
}

async fn delayed_closes<const B: bool>(mut engine: Engine<B>, stored: &Value, signal: &TriangleSetup) {
    let pool = engine.pool.clone();
    let end = signal.close_time_unix;
    let stop = AtomicBool::new(false);
    let frames = engine.frames(end).unwrap();
    let items = [5, 15, 30, 60].map(|delay| CatalogInstrument {
        id: 300 + delay, exchange: "fixture".into(), category: "linear".into(),
        symbol: format!("DELAY{delay}"), status: "active".into(),
    });
    engine.admit(&items, end - 180);
    engine.admit_durable(&items, end - 180, std::slice::from_ref(stored), &stop).await.unwrap();
    sqlx::query("insert into aggregated_candles select i,timeframe,open_time_unix,end_time_unix,
        open,high,low,close,volume,real_minutes,expected_minutes,provenance,revision
        from aggregated_candles cross join unnest(array[305,315,330,360]) i
        where instrument_id=201 and end_time_unix<$1").bind(end).execute(&pool).await.unwrap();
    let mut cursor = (0, 0);
    for elapsed in [0, 5, 15, 30, 31, 60, 65] {
        if let Some(item) = items.iter().find(|i| i.id == 300 + elapsed) {
            sqlx::query("insert into aggregated_candles select $1,timeframe,open_time_unix,end_time_unix,
                open,high,low,close,volume,real_minutes,expected_minutes,provenance,revision,to_timestamp($3)
                from aggregated_candles where instrument_id=201 and end_time_unix=$2")
                .bind(item.id as i32).bind(end).bind((end + elapsed) as f64).execute(&pool).await.unwrap();
        }
        let minute = (end + elapsed).div_euclid(60) * 60;
        if minute == end {
            engine.refresh(&items, &frames, end, &mut BTreeSet::new()).await.unwrap();
            for item in &items {
                let state = &engine.states[&item.id];
                let hits = evaluate_instrument(&engine.params, &state.windows, &HashSet::from([end]), engine.detectors[0].states[&item.id].emit_from).unwrap();
                if item.id > 300 + elapsed {
                    assert!(hits.is_empty());
                    continue;
                }
                assert_eq!(hits.as_slice(), std::slice::from_ref(signal));
                let mut batch = BatchOutcome::default();
                batch.setups.push((0, item.id, hits.into_iter().next().unwrap()));
                engine.persist(std::slice::from_ref(item), end, &mut batch, std::slice::from_ref(stored), &stop).await.unwrap();
            }
        } else {
            engine.recover(&items, minute, std::slice::from_ref(stored), &stop, &mut cursor).await.unwrap();
            if elapsed == 60 { assert_eq!(cursor, (end, 360)); }
        }
        let rows = sqlx::query_as::<_, (String, i64, Value)>("select symbol,extract(epoch from close_time)::bigint,details
            from live_setups where algorithm_id=$1 and symbol like 'DELAY%' order by symbol")
            .bind(engine.algorithm_id).fetch_all(&pool).await.unwrap();
        let mut expected: Vec<_> = items.iter().filter(|i| i.id <= 300 + elapsed)
            .map(|i| (i.symbol.clone(), end, json!(signal))).collect();
        expected.sort_by(|a,b| a.0.cmp(&b.0));
        assert_eq!(rows, expected, "{} +{elapsed}s", engine.algorithm_id);
    }
    sqlx::query("delete from aggregated_candles where instrument_id>300").execute(&pool).await.unwrap();
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16 load test"]
async fn repeated_incomplete_windows() {
    check_incomplete_windows(0).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16 load test"]
async fn dense_multiframe_tail() {
    check_incomplete_windows(1).await;
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16 load test"]
async fn late_group_during_active_history() {
    check_incomplete_windows(55).await;
}

async fn check_incomplete_windows(ready_tail: i64) {
    let with_tail = ready_tail > 0;
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    empty_aggregates(pool).await;
    let mut stored = figure_settings("1", "recognition");
    stored["params"]["timeframes"] = json!(["15m", "30m", "1h"]);
    stored["params"]["maxBars"] = json!(360);
    stored["params"]["maxPoleBars"] = json!(10);
    stored["params"]["atrPeriod"] = json!(14);
    if with_tail {
        stored["params"]["gapLeftMinutes"] = json!(60);
        stored["params"]["gapRightMinutes"] = json!(60);
    }
    let params = super::super::triangle_frames::decode_params::<true>(&stored).unwrap().unwrap();
    let id = params.identity().algorithm_id;
    setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
    setups_db::settings_set(pool, &format!("algorithm:{id}"), &stored).await.unwrap();
    let mut engine = Engine::new(pool.clone(), pool.clone(), params, id, "1".into(), None, Value::Null);
    let end = chrono::Utc::now().timestamp().div_euclid(3600) * 3600;
    let total = if ready_tail == 55 { 120 } else { 824 + ready_tail };
    let items: Vec<_> = (1..=total).map(|id| CatalogInstrument {
        id, exchange: "fixture".into(), category: "linear".into(), symbol: format!("GAP{id}"), status: "active".into(),
    }).collect();
    for frame in engine.frames(end).unwrap() {
        let step = timeframe_seconds(&frame.timeframe).unwrap();
        eprintln!("{} bars={}", frame.timeframe, frame.bars);
        sqlx::query("insert into aggregated_candles select i,$1,t,t+$2,70,72,68,70,1,
            ($2/60)::int-case when i<=$6 and t=$3-100*$2 then 1 else 0 end,($2/60)::int,
            jsonb_build_object('highTimeUnix',t,'lowTimeUnix',t),1,now()
            from generate_series(1,$5::bigint)i cross join generate_series($4::bigint,$3::bigint-$2::bigint,$2::bigint)t")
            .bind(&frame.timeframe).bind(step).bind(end).bind(frame.start_unix).bind(total).bind(total-ready_tail).execute(pool).await.unwrap();
    }
    sqlx::raw_sql("create index on aggregated_candles(instrument_id,timeframe,open_time_unix); analyze aggregated_candles").execute(pool).await.unwrap();
    if with_tail {
        for event in figure_window::<true>(end, 12, 12) {
            let bar = event.bar.unwrap();
            let updated = sqlx::query("update aggregated_candles set open=$1::text::numeric,close=$1::text::numeric,high=$2::text::numeric,low=$3::text::numeric where instrument_id=$5::bigint and timeframe='15m' and open_time_unix=$4")
                .bind(bar.close.to_string()).bind(bar.high.to_string()).bind(bar.low.to_string())
                .bind(end + 3 * (event.open_at - end)).bind(total).execute(pool).await.unwrap();
            assert_eq!(updated.rows_affected(), 1);
        }
    }
    let stop = AtomicBool::new(false);
    let settings = std::slice::from_ref(&stored);
    engine.lease = Some((Box::new(|| Some(Box::new(()))), 4));
    if ready_tail == 55 {
        // Model the post-poll state: older gaps plus late cursors without pending.
        for (group, from) in [(&items[..65], end - 2700), (&items[..], end - 900)] {
            engine.admit(group, from);
            engine.admit_durable(group, from, settings, &stop).await.unwrap();
        }
        let mut history = (0, 0);
        let started = Instant::now();
        engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
        assert_eq!(history, (end - 1800, 65));
        let first = started.elapsed();
        engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
        assert_eq!(history, (end - 1800, 65));
        for id in 66..=120 {
            let state = &engine.detectors[0].states[&id];
            assert_eq!(state.committed_open, end);
            assert!(state.pending.is_empty());
        }
        let rows = sqlx::query_scalar::<_, String>("select symbol from live_setups").fetch_all(pool).await.unwrap();
        assert_eq!(rows, ["GAP120"]);
        eprintln!("history={first:?} group SQL visible={:?}", started.elapsed());
        engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
        assert_eq!(history, (end - 900, 65));
        db.close().await;
        return;
    }
    engine.admit(&items, end - 60);
    engine.admit_durable(&items, end - 60, settings, &stop).await.unwrap();
    engine.recovery_resume = Some(Instant::now() + Duration::from_secs(300));
    let mut history = (0, 0);
    let start = Instant::now();
    let sql = engine.scan.sql;
    for last in [200, 400, 600, 800, total, 0] {
        engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
        assert_eq!(engine.fresh_cursor.1, last);
        if with_tail && last == total {
            let rows = sqlx::query_scalar::<_, String>("select symbol from live_setups").fetch_all(pool).await.unwrap();
            eprintln!("multiframe SQL visible {:?} reads={}", start.elapsed(), engine.scan.sql - sql);
            assert_eq!(rows, ["GAP825"]);
            assert_eq!(engine.detectors[0].states.values().filter(|s| !s.pending.is_empty()).count(), 824);
            db.close().await;
            return;
        }
    }
    eprintln!("elapsed={:?} reads={}", start.elapsed(), engine.scan.sql - sql);
    assert!(items.iter().all(|i| engine.detectors[0].states[&i.id].pending == [(end, end)]));
    let reads = engine.scan.sql;
    engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
    assert_eq!(engine.scan.sql, reads);
    let resume = engine.recovery_resume.take();
    let started = Instant::now();
    assert!(started < engine.fresh_retry.unwrap().1);
    engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
    assert_eq!(history, (0, 0));
    assert_eq!(engine.scan.sql, reads);
    let older = engine.detectors[0].states.get_mut(&824).unwrap();
    older.emit_from = end - 1800;
    older.pending.insert(0, (end - 900, end - 900));
    assert!(Instant::now() < engine.fresh_retry.unwrap().1);
    engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
    assert_eq!(history, (end - 900, 824));
    let reads = engine.scan.sql;
    assert!(Instant::now() < engine.fresh_retry.unwrap().1);
    engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
    assert_eq!(history, (end - 900, 824));
    assert_eq!(engine.scan.sql, reads);
    engine.recovery_resume = resume;
    sqlx::query("update aggregated_candles set real_minutes=expected_minutes where instrument_id=1")
        .execute(pool).await.unwrap();
    tokio::time::sleep(STATUS_POLL * 2).await;
    engine.recover(&items, end + 60, settings, &stop, &mut history).await.unwrap();
    assert!(engine.detectors[0].states[&1].pending.is_empty());
    assert_eq!(engine.detectors[0].states[&2].pending, [(end, end)]);
    engine.fresh_retry = Some((end, Instant::now() + STATUS_POLL * 2));
    engine.recover(&items, end + 900, settings, &stop, &mut history).await.unwrap();
    assert_eq!(engine.fresh_cursor, (end + 900, 200));
    db.close().await;
}

async fn empty_aggregates(pool: &PgPool) {
    sqlx::raw_sql("create table if not exists aggregated_candles(instrument_id int,timeframe text,open_time_unix bigint,end_time_unix bigint,open numeric,high numeric,low numeric,close numeric,volume numeric,real_minutes int,expected_minutes int,provenance jsonb,revision bigint default 1);create table if not exists aggregation_heads(like aggregated_candles);truncate aggregated_candles,aggregation_heads").execute(pool).await.unwrap();
    sqlx::raw_sql("alter table aggregated_candles add column if not exists computed_at timestamptz; alter table aggregation_heads add column if not exists computed_at timestamptz").execute(pool).await.unwrap();
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn partial_boundary_retries_each_frame() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    sqlx::raw_sql("create table aggregated_candles(instrument_id int,timeframe text,open_time_unix bigint,end_time_unix bigint,open numeric,high numeric,low numeric,close numeric,volume numeric,real_minutes int,expected_minutes int,provenance jsonb,revision bigint default 1);
        create table aggregation_heads(like aggregated_candles including defaults);
        insert into aggregated_candles select i,'5m',1799999700,1800000000,1,2,1,2,1,5,5,'{}' from generate_series(1,8) i;
        insert into aggregation_heads select i,'15m',1799999100,1800000000,1,2,1,2,1,15,15,'{}' from generate_series(1,9) i").execute(pool).await.unwrap();
    let params = VersionedTrianglesParams::<true>::V1(
        serde_json::from_value(json!({"timeframes":["5m","15m"]})).unwrap(),
    );
    let mut engine = Engine::new(
        pool.clone(),
        pool.clone(),
        params,
        "triangles_bullish",
        "1".into(),
        None,
        serde_json::Value::Null,
    );
    let items: Vec<_> = (1..=10)
        .map(|id| CatalogInstrument {
            id,
            exchange: "fixture".into(),
            category: "linear".into(),
            symbol: format!("T{id}"),
            status: "active".into(),
        })
        .collect();
    sqlx::raw_sql("alter table aggregated_candles add column computed_at timestamptz; update aggregated_candles set computed_at=to_timestamp(end_time_unix)+interval '1250 milliseconds'").execute(pool).await.unwrap();
    let end = 1_800_000_000;
    let frames = engine.frames(end).unwrap();
    engine.admit(&items, end - 60);
    engine.load_states(&items, &frames).await.unwrap();
    for (count, remaining) in [(17, 3), (1, 2), (2, 0), (0, 0)] {
        let mut repaired = BTreeSet::new();
        engine.scan = Scan::default();
        let (requests, fetched) = tokio::time::timeout(
            Duration::from_secs(2),
            engine.refresh(&items, &frames, end, &mut repaired),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(fetched, count);
        let expected = match count { 2 => 4, 1 => 3, _ => 2 };
        assert_eq!(requests, expected);
        let status = engine.status(0, end, Instant::now(), None);
        assert_eq!(status["requests"], expected);
        assert_eq!(status["archiveLagMs"], 1250);
        engine.scan.evaluation_started_ms = Some(end * 1000 + 1575);
        assert_eq!(engine.status(0, end, Instant::now(), None)["archiveToEvaluationMs"], 325);
        engine.scan.evaluation_started_ms = Some(end * 1000 + 1249);
        assert!(engine.status(0, end, Instant::now(), None)["archiveToEvaluationMs"].is_null());
        engine.scan.evaluation_started_ms = None;
        assert_eq!(status["pendingFrameCloses"], remaining);
        assert_eq!(status["waitingFrames"]["5m"], 10);
        assert_eq!(status["waitingFrames"], status["waitingByTimeframe"]);
        assert_ne!(status["state"], "ready");
        let missing = engine.pending_frames(&items, end);
        assert_eq!(missing.len(), remaining);
        if remaining == 3 {
            assert_eq!(
                missing,
                BTreeSet::from([(9, 0, end), (10, 0, end), (10, 1, end)])
            );
            let stored = json!({"enabled":true,"algorithmVersion":"1","params":engine.params});
            setups_db::settings_set(pool, "live", &json!({"enabled":true}))
                .await
                .unwrap();
            setups_db::settings_set(pool, "algorithm:triangles_bullish", &stored)
                .await
                .unwrap();
            let one = &items[8..9];
            let stop = AtomicBool::new(false);
            engine
                .persist(one, end, &mut BatchOutcome::default(), std::slice::from_ref(&stored), &stop)
                .await
                .unwrap();
            let mut other = Engine::new(
                pool.clone(),
                pool.clone(),
                engine.params.clone(),
                engine.algorithm_id,
                "1".into(),
                None,
                serde_json::Value::Null,
            );
            other.admit(one, end + 600);
            other
                .admit_durable(one, end + 600, std::slice::from_ref(&stored), &stop)
                .await
                .unwrap();
            assert_eq!(other.detectors[0].states[&9].pending, [(end, end)]);
            other
                .warmup(one, &other.frames(end + 600).unwrap(), end + 600)
                .await
                .unwrap();
            other
                .persist(one, end + 600, &mut BatchOutcome::default(), std::slice::from_ref(&stored), &stop)
                .await
                .unwrap();
            assert_eq!(other.detectors[0].states[&9].committed_open, end + 600);
            assert!(
                other.detectors[0].states[&9]
                    .pending
                    .iter()
                    .any(|&(a, b)| a <= end + 300 && b >= end + 300)
            );
            sqlx::query("insert into aggregation_heads values(9,'5m',1799999700,1800000000,1,2,1,2,1,5,5,'{}')").execute(pool).await.unwrap();
            let mut after = (0, 0);
            let slots = Arc::new(tokio::sync::Semaphore::new(0));
            let cpu = slots.clone();
            other.lease = Some((Box::new(move || Some(Box::new(cpu.clone().try_acquire_owned().ok()?))), 1));
            let before = other.detectors[0].states[&9].clone();
            other.recover(one, end + 600, std::slice::from_ref(&stored), &stop, &mut after).await.unwrap();
            assert_eq!(after, (0, 0));
            assert_eq!(other.detectors[0].states[&9].pending, before.pending);
            assert_eq!(other.detectors[0].states[&9].generation, before.generation);
            let status = other.status(0, end + 600, Instant::now(), None);
            assert_eq!(status["waitingReason"], "cpu");
            assert_eq!(status["state"], "lagging");
            assert_eq!(status["targetUnix"], end);
            assert!(status["sqlRequests"].as_u64().unwrap() >= 4);
            assert_eq!(other.detectors[0].states[&9].committed_open, before.committed_open);
            slots.add_permits(1);
            sqlx::query("alter table triangle_fixed_checkpoints add constraint reject_retry check(false) not valid").execute(pool).await.unwrap();
            let err = other
                .recover(one, end + 600, std::slice::from_ref(&stored), &stop, &mut after)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("reject_retry"), "{err}");
            assert_eq!(after, (0, 0));
            sqlx::query("alter table triangle_fixed_checkpoints drop constraint reject_retry")
                .execute(pool)
                .await
                .unwrap();
            other.states.clear();
            other.detectors[0].states.clear();
            other
                .admit_durable(one, end + 600, std::slice::from_ref(&stored), &stop)
                .await
                .unwrap();
            assert_eq!(other.detectors[0].states[&9].pending[0].0, end);
            other
                .recover(one, end + 600, std::slice::from_ref(&stored), &stop, &mut after)
                .await
                .unwrap();
            assert_eq!(after, (end, 9));
            assert_eq!(slots.available_permits(), 1);
            assert_eq!(other.detectors[0].states[&9].committed_open, end + 600);
            assert_eq!(other.detectors[0].states[&9].pending[0].0, end + 300);
        } else if remaining == 2 {
            assert_eq!(missing, BTreeSet::from([(10, 0, end), (10, 1, end)]));
            sqlx::query("insert into aggregated_candles select 10,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume,real_minutes,expected_minutes,provenance from aggregation_heads where instrument_id=9").execute(pool).await.unwrap();
        }
    }
    engine.scan = Scan::default();
    sqlx::query("update aggregated_candles set computed_at=to_timestamp(end_time_unix)").execute(pool).await.unwrap();
    engine.refresh(&items, &frames, end, &mut BTreeSet::new()).await.unwrap();
    assert_eq!(engine.status(0, end, Instant::now(), None)["archiveLagMs"], 0);
    engine.scan = Scan::default();
    let market = MarketDataClient::new("http://127.0.0.1:0", "fixture");
    assert!(engine.catalog(&market).await.is_err());
    let failure = engine.status(0, end, Instant::now(), Some("catalog"));
    assert_eq!(failure["httpRequests"], 1);
    assert_eq!(failure["lastError"], "catalog");
    engine.catalog = Some((Instant::now(), items.clone()));
    engine.catalog(&market).await.unwrap();
    assert_eq!(engine.scan.http, 1);
    engine.scan = Scan::default();
    sqlx::query("alter table aggregated_candles rename to unavailable").execute(pool).await.unwrap();
    engine.refresh(&items, &frames, end, &mut BTreeSet::new()).await.unwrap_err();
    engine.report(end, Instant::now(), Some("market_data_read")).await;
    let status = setups_db::settings_get(pool, "live-directional-status:triangles_bullish").await.unwrap().unwrap();
    assert_eq!(status["state"], "error");
    assert_eq!(status["requests"], 1);
    assert_eq!(status["ready"], 0);
    assert!(status["archiveLagMs"].is_null());
    assert_eq!(engine.scan.sql, 0);
    engine.scan.recovery = Some(end - 300);
    engine.scan.archive_lag = Some(1250);
    engine.states.remove(&1);
    engine.states.remove(&2);
    engine.scan.missing_floor = 2;
    let status = engine.status(0, end, Instant::now(), None);
    assert_eq!(status["errors"], 2);
    assert_eq!(status["missingEmissionFloor"], 2);
    assert_eq!(status["state"], "lagging");
    assert!(status["archiveLagMs"].is_null());
    assert_eq!(status["recoveryArchiveLagMs"], 1250);
    assert!(status["archiveToEvaluationMs"].is_null());
    engine.scan = Scan::default();
    engine.scan.blocked = Some("memory");
    let status = engine.status(0, end, Instant::now(), None);
    assert_eq!(status["errors"], 0);
    assert_eq!(status["waitingReason"], "memory");
    db.close().await;
}

fn profile_spec(profile_id: i64, version: &str, params: Value, analytics: Value) -> ProfileSpec<true> {
    let stored = json!({"enabled": true, "algorithmVersion": version, "params": params});
    ProfileSpec {
        epoch: 0,
        profile_id: Some(profile_id),
        params: super::super::triangle_frames::decode_params::<true>(&stored)
            .unwrap()
            .unwrap(),
        version: version.into(),
        fixed_analytics: analytics,
    }
}

#[test]
fn frame_groups_merge_detector_only_differences_and_split_geometry() {
    let mut base = figure_settings("1", "recognition")["params"].clone();
    base["minTouches"] = json!(9);
    let mut wider = base.clone();
    wider["timeframes"] = json!(["5m", "15m"]);
    let mut deeper = base.clone();
    deeper["maxBars"] = json!(90);
    let mut shifted = base.clone();
    shifted["gapLeftMinutes"] = json!(0);
    let geometry = figure_settings("2", "recognition")["params"].clone();
    let groups = group_by_frame(vec![
        profile_spec(1, "1", base.clone(), serde_json::Value::Null),
        profile_spec(2, "1", wider, serde_json::Value::Null),
        profile_spec(3, "1", base.clone(), json!({"tpPct": 4})),
        profile_spec(4, "1", deeper, serde_json::Value::Null),
        profile_spec(5, "1", shifted, serde_json::Value::Null),
        profile_spec(6, "2", geometry, serde_json::Value::Null),
    ]);
    let ids: Vec<Vec<_>> = groups
        .iter()
        .map(|group| group.iter().map(|profile| profile.profile_id).collect())
        .collect();
    // Detector-only differences (touches, analytics) share frames; every
    // geometry or version difference gets its own frame layer.
    assert_eq!(
        ids,
        vec![
            vec![Some(1), Some(3)],
            vec![Some(2)],
            vec![Some(4)],
            vec![Some(5)],
            vec![Some(6)]
        ]
    );
    assert_eq!(
        engine_window_bytes(&profile_spec(1, "1", base.clone(), serde_json::Value::Null).params, 1_800_000_000, 848, 1).unwrap(),
        window_bytes(&profile_spec(1, "1", base, serde_json::Value::Null).params, 1_800_000_000, 848).unwrap()
    );
    let one = profile_spec(1, "1", figure_settings("1", "recognition")["params"].clone(), serde_json::Value::Null).params;
    let frames_only = engine_window_bytes(&one, 1_800_000_000, 848, 1).unwrap();
    let four = engine_window_bytes(&one, 1_800_000_000, 848, 4).unwrap();
    // Each extra detector adds only its own bookkeeping; the frame set is paid
    // once, so four detectors cost less than four separate engines.
    assert!(four > frames_only);
    assert!(four < 4 * frames_only);
}

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn two_profiles_share_one_frame_read_and_publish_under_their_own_identity() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    setups_db::settings_set(pool, "live", &json!({"enabled": true}))
        .await
        .unwrap();
    sqlx::raw_sql("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1;
        update telegram_registry set channels='[{\"id\":\"fixture\",\"name\":\"Fixture\"}]' where owner_id='admin';
        insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) values('admin','triangles_bullish',array['fixture'],'immediate')")
        .execute(pool).await.unwrap();
    empty_aggregates(pool).await;
    // The single legacy engine reads the settings row that predates profiles.
    let legacy_stored = figure_settings("1", "recognition");
    setups_db::settings_set(pool, "algorithm:triangles_bullish", &legacy_stored)
        .await
        .unwrap();
    let params = figure_settings("1", "recognition")["params"].clone();
    let insert = "insert into fixed_live_profiles(owner_id,algorithm_id,label,algorithm_version,params,fixed_analytics,enabled)
        values('admin','triangles_bullish',$1,'1',$2,$3,true) returning id";
    let first: i64 = sqlx::query_scalar(insert)
        .bind("Первый")
        .bind(&params)
        .bind(json!({"direction":"long","tpPct":4.0,"slPct":2.0,"timeShiftMinutes":0,"priceChangePct":null}))
        .fetch_one(pool)
        .await
        .unwrap();
    let second: i64 = sqlx::query_scalar(insert)
        .bind("Второй")
        .bind(&params)
        .bind(json!({"direction":"long","tpPct":6.0,"slPct":3.0,"timeShiftMinutes":0,"priceChangePct":null}))
        .fetch_one(pool)
        .await
        .unwrap();
    let stored = json!({"enabled": true, "algorithmVersion": "1", "params": params});
    let decode = || {
        super::super::triangle_frames::decode_params::<true>(&stored)
            .unwrap()
            .unwrap()
    };
    let specs = vec![
        ProfileSpec { profile_id: Some(first), epoch: 0, params: decode(), version: "1".into(),
            fixed_analytics: json!({"direction":"long","tpPct":4.0,"slPct":2.0,"timeShiftMinutes":0,"priceChangePct":null}) },
        ProfileSpec { profile_id: Some(second), epoch: 0, params: decode(), version: "1".into(),
            fixed_analytics: json!({"direction":"long","tpPct":6.0,"slPct":3.0,"timeShiftMinutes":0,"priceChangePct":null}) },
    ];
    let mut shared = Engine::with_detectors(pool.clone(), pool.clone(), "triangles_bullish", specs);
    let mut single = Engine::new(pool.clone(), pool.clone(), decode(), "triangles_bullish", "1".into(), None, serde_json::Value::Null);
    let end = 1_800_000_000;
    let selected: Vec<_> = [301, 302, 303]
        .map(|id| CatalogInstrument { id, exchange: "fixture".into(), category: "linear".into(), symbol: format!("S{id}"), status: "active".into() })
        .to_vec();
    let frames = shared.frames(end).unwrap();
    // Seed the same figure history for every instrument.
    let window = figure_window::<true>(end, 12, frames[0].bars.into());
    for item in &selected {
        for event in &window {
            let b = event.bar.clone().unwrap();
            sqlx::query("insert into aggregated_candles values($1,'5m',$2,$3,$4::text::numeric,$5::text::numeric,$6::text::numeric,$7::text::numeric,1,5,5,jsonb_build_object('highTimeUnix',$2::bigint,'lowTimeUnix',$2::bigint),1)")
                .bind(item.id).bind(event.open_at).bind(event.close_at)
                .bind(b.open.to_string()).bind(b.high.to_string()).bind(b.low.to_string()).bind(b.close.to_string())
                .execute(pool).await.unwrap();
        }
    }
    let stop = AtomicBool::new(false);
    for engine in [&mut shared, &mut single] {
        engine.admit(&selected, end - 600);
    }
    let current = shared.current_stored_all().await.unwrap().unwrap();
    assert_eq!(current.len(), 2);
    shared.admit_durable(&selected, end - 600, &current, &stop).await.unwrap();
    single.admit_durable(&selected, end - 600, std::slice::from_ref(&stored), &stop).await.unwrap();
    assert_eq!(shared.detectors[0].states[&301].generation, 1);
    assert_eq!(shared.detectors[1].states[&301].generation, 1);
    let checkpoints: Vec<i64> = sqlx::query_scalar(
        "select profile_id from triangle_fixed_profile_checkpoints where instrument='linear:S301' order by profile_id",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(checkpoints, [first, second]);
    // Cold and warm passes read the same HTF rows once, however many detectors evaluate them.
    let mut repaired = BTreeSet::new();
    shared.refresh(&selected, &frames, end, &mut repaired).await.unwrap();
    let cold_shared = (shared.scan.sql, shared.scan.http);
    single.refresh(&selected, &frames, end, &mut repaired).await.unwrap();
    assert_eq!((single.scan.sql, single.scan.http), cold_shared);
    shared.scan = Scan::default();
    single.scan = Scan::default();
    shared.refresh(&selected, &frames, end, &mut repaired).await.unwrap();
    let warm_shared = (shared.scan.sql, shared.scan.http);
    single.refresh(&selected, &frames, end, &mut repaired).await.unwrap();
    assert_eq!((single.scan.sql, single.scan.http), warm_shared);
    assert!(warm_shared.0 > 0);
    // One window set in memory serves both detectors.
    assert_eq!(shared.states.len(), 3);
    let targets = HashSet::from([end]);
    let mut batch = BatchOutcome::default();
    for item in &selected {
        let windows = &shared.states[&item.id].windows;
        for (index, detector) in shared.detectors.iter().enumerate() {
            let setups = evaluate_instrument(&detector.params, windows, &targets, detector.states[&item.id].emit_from).unwrap();
            assert_eq!(setups.len(), 1, "the figure is recognised by every profile");
            for setup in setups {
                batch.recent.insert((index, item.id), Vec::new());
                batch.setups.push((index, item.id, setup));
            }
        }
    }
    shared.persist(&selected, end, &mut batch, &current, &stop).await.unwrap();
    let published = sqlx::query_as::<_, (i64, i64, Value)>("select fixed_profile_id,count(*),(array_agg(fixed_recommendation))[1] from live_setups where algorithm_id='triangles_bullish' group by fixed_profile_id order by fixed_profile_id")
        .fetch_all(pool).await.unwrap();
    assert_eq!(published.iter().map(|(id, count, _)| (*id, *count)).collect::<Vec<_>>(), [(first, 3), (second, 3)]);
    assert_eq!(published[0].2["tpPct"], 4.0);
    assert_eq!(published[1].2["tpPct"], 6.0);
    let cursors: Vec<(i64, i64, i64)> = sqlx::query_as("select profile_id,generation,next_open from triangle_fixed_profile_checkpoints order by profile_id,instrument")
        .fetch_all(pool).await.unwrap();
    assert_eq!(cursors, vec![(first, 2, end), (first, 2, end), (first, 2, end), (second, 2, end), (second, 2, end), (second, 2, end)]);
    assert_eq!(shared.detectors[0].states[&302].committed_open, end);
    assert_eq!(shared.detectors[1].states[&302].committed_open, end);
    // A profile edited underneath the engine fences the whole shared batch.
    sqlx::query("update fixed_live_profiles set params=jsonb_set(params,'{minTouches}','7') where id=$1").bind(second).execute(pool).await.unwrap();
    let mut stale = BatchOutcome::default();
    stale.recent.insert((0, 301), Vec::new());
    let err = shared.persist(&selected[..1], end, &mut stale, &current, &stop).await.unwrap_err();
    assert!(err.to_string().contains("params changed"), "{err}");
    sqlx::query("update fixed_live_profiles set params=$2 where id=$1")
        .bind(second).bind(&params).execute(pool).await.unwrap();
    let analytics = &current[0]["fixedAnalytics"];
    for (epoch, version, enabled) in [(1, "2", true), (2, "1", true), (3, "2", false), (4, "1", false)] {
        use setups_db::fixed_profiles::{self, FixedProfileOutcome};
        fixed_profiles::set_enabled(pool, "admin", first, enabled).await.unwrap();
        let next = figure_settings(version, "recognition")["params"].clone();
        let result = fixed_profiles::update(pool, "admin", first, "triangles_bullish", None, version, &next, Some(analytics)).await.unwrap();
        assert!(matches!(result, FixedProfileOutcome::Applied(_)));
        assert_eq!(sqlx::query_as::<_, (bool,i64)>("select enabled,triangle_epoch from fixed_live_profiles where id=$1")
            .bind(first).fetch_one(pool).await.unwrap(), (enabled, epoch));
        let remaining: Vec<(i64,i64,i64)> = sqlx::query_as("select profile_id,generation,next_open from triangle_fixed_profile_checkpoints")
            .fetch_all(pool).await.unwrap();
        assert_eq!(remaining, vec![(second,2,end); 3]);
        if !enabled {
            fixed_profiles::set_enabled(pool, "admin", first, true).await.unwrap();
        }
        // Even after returning to identical V1 settings the old worker cannot write.
        assert!(shared.current_stored_all().await.unwrap().is_none());
        assert!(shared.persist(&selected, end, &mut BatchOutcome::default(), &current, &stop).await.is_err());
        let mut spec = profile_spec(first, version, next, analytics.clone());
        spec.epoch = epoch;
        // Reuse the same market boundary so an old V1 plan cannot rely on time changing.
        let floor = end - 300;
        for restart in [false, true] {
            let mut engine = Engine::with_detectors(pool.clone(), pool.clone(), "triangles_bullish", vec![spec.clone()]);
            let stored = engine.current_stored_all().await.unwrap().unwrap();
            let now = if restart { floor + 300 } else { floor };
            engine.admit(&selected, now);
            engine.admit_durable(&selected, now, &stored, &stop).await.unwrap();
            assert_eq!(engine.detectors[0].states[&301].emit_from, floor);
            if restart {
                let frames = engine.frames(now).unwrap();
                engine.refresh(&selected, &frames, now, &mut BTreeSet::new()).await.unwrap();
                let mut pass = BatchOutcome::default();
                for item in &selected { pass.recent.insert((0, item.id), Vec::new()); }
                engine.persist(&selected, now, &mut pass, &stored, &stop).await.unwrap();
                assert_eq!(engine.detectors[0].states[&301].committed_open, now);
            }
        }
    }
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where fixed_profile_id=$1 and algorithm_version='1'")
        .bind(first).fetch_one(pool).await.unwrap(), 3);
    db.close().await;
}
