use super::*;
use futures::FutureExt;
use setups_mdclient::TailReadGuardStatus;
use sqlx::{
    Connection,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::sync::Mutex;

// Test-owned bounded saved feed and overlap journal, not a network notifier.
struct Feed {
    origin: i64,
    bars: Vec<OhlcBarDto>,
    page_bars: usize,
    revision: i64,
    changes: Vec<(i64, i64, i64)>,
    reads: Vec<OhlcSourceQuery>,
    guards: usize,
    unknown: bool,
}
struct Source(Mutex<Feed>);
fn bar(origin: i64, minute: i64) -> OhlcBarDto {
    serde_json::from_value(
        json!({"openTimeUnix":origin+minute*60,"closeTimeUnix":origin+(minute+1)*60,
        "high":if minute==1 {"200"}else{"100"},"low":"100","close":"100"}),
    )
    .unwrap()
}
impl Source {
    fn new(origin: i64) -> Self {
        Self(Mutex::new(Feed {
            origin,
            bars: (0..60).map(|minute| bar(origin, minute)).collect(),
            page_bars: 3,
            revision: 0,
            changes: Vec::new(),
            reads: Vec::new(),
            guards: 0,
            unknown: false,
        }))
    }
}
impl OhlcSource for Source {
    async fn read(&self, q: &OhlcSourceQuery) -> Result<OhlcPage, String> {
        let mut feed = self.0.lock().unwrap();
        assert!(q.limit.is_some_and(|limit| limit <= 1000));
        assert!(q.to_unix - q.from_unix <= 1000 * 60);
        assert!(feed.reads.len() < 64);
        feed.reads.push(*q);
        let limit = feed.page_bars.min(q.limit.unwrap() as usize);
        let mut bars: Vec<_> = feed
            .bars
            .iter()
            .filter(|bar| bar.open_time_unix >= q.from_unix && bar.open_time_unix < q.to_unix)
            .take(limit + 1)
            .cloned()
            .collect();
        let more = bars.len() > limit;
        bars.truncate(limit);
        Ok(OhlcPage {
            next_cursor_unix: more.then(|| bars.last().unwrap().open_time_unix),
            bars,
        })
    }
}
impl VerifiedSource for Source {
    async fn observe(&self, q: &TailReadGuardQuery, _cutoff: i64) -> Result<Observation, Error> {
        let mut feed = self.0.lock().unwrap();
        feed.guards += 1;
        assert!(feed.guards < 256);
        let status = if feed.unknown {
            TailReadGuardStatus::Unknown
        } else if let Some(previous) = &q.previous {
            if previous.epoch != "adapter-fixture"
                || feed.changes.iter().any(|(revision, from, to)| {
                    *revision > previous.revision.parse::<i64>().unwrap()
                        && *from < q.to_unix
                        && *to > q.from_unix
                })
            {
                TailReadGuardStatus::Invalid
            } else {
                TailReadGuardStatus::Valid
            }
        } else {
            TailReadGuardStatus::Unknown
        };
        Ok(Observation {
            instrument_id: q.instrument_id,
            earliest_open: Some(feed.origin),
            guard: TailReadGuard {
                status,
                token: Some(TailReadToken {
                    epoch: "adapter-fixture".into(),
                    revision: feed.revision.to_string(),
                }),
            },
        })
    }
}
fn instrument() -> carrier::Instrument {
    carrier::Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "TEST".into(),
    }
}
fn admission(snapshot: &fixed::Snapshot, floor: i64) -> Admission {
    Admission::from_snapshot(snapshot.clone(), 1, instrument(), floor).unwrap()
}

#[tokio::test]
#[ignore = "requires saved real BTC fixture via RESISTANCE_REAL_BARS"]
async fn fixed_restore_accepts_large_compact_without_v1_reencode_and_rejects_bad_metadata() {
    let input=std::fs::read(std::env::var("RESISTANCE_REAL_BARS").expect("saved fixture required")).unwrap();
    assert_eq!(digest(&input),"64b5ebf8b341007eac0b60a51c3b31371a983ca50871e80dab789e1291aa6761");
    let rows:Vec<(i64,String,String,String,String)>=serde_json::from_slice(&input).unwrap();
    let params:ResistanceShortParams=serde_json::from_value(json!({"pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},"minScore":3,"imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},"divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1},"cooldownMinutes":60,"requireDivergence":true,"approachDistancePct":5,"divergenceTimeframes":["15m","1h"]})).unwrap();
    let identity:ResistanceDetectorIdentity=serde_json::from_value(json!({"consumer":"fixture","source":{"venue":"bybit","instrument":"TEST","source":"canonical-1m","snapshot":"adapter-fixture/0","timeframe":{"kind":"fixed","seconds":60,"alignment_offset_seconds":0},"canonical_start":rows[0].0}})).unwrap();
    let source=fixed::Source::from_detector(&identity).unwrap();
    let fence=fixed::Fence {version:1,algorithm_version:RESISTANCE_SHORT_ALGORITHM_VERSION.into(),generation:1,instrument_key:"bybit/linear/TEST".into(),source:fixed::SourceHead{generation:1,hash:source.hash().into()}};
    let snapshot=fixed::Snapshot{control:fixed::Control{generation:1,enabled:true,params,list_configured:true},source,fence};
    let floor=rows[20000].0+60;
    let admitted=admission(&snapshot,floor);
    let mut detector=ResistanceShortDetector::new(admitted.identity.clone(),admitted.params.clone(),admitted.bootstrap,Default::default()).unwrap();
    for row in &rows[..20000] {
        let hlc=serde_json::from_value(json!({"high":row.1,"low":row.2,"close":row.3})).unwrap();
        detector.push(row.0,Some(hlc),row.0+60).unwrap();
    }
    assert!(matches!(detector.encode_checkpoint(),Err(setups_detector::ResistanceDetectorError::CheckpointTooLarge)));
    let prepared=state::PreparedState::capture_compact("admin".into(),"bybit/linear/TEST".into(),state::Scope::Fixed{generation:1},&detector).unwrap();
    let head=state::Head{id:1,identity_hash:"fixture-loaded-head".into(),sequence:20,next_open_unix:detector.next_open_at(),checksum:digest(prepared.bytes())};
    let progress=Progress{version:1,fence:snapshot.fence.clone(),bootstrap:detector.bootstrap(),head:head.clone(),read_token:TailReadToken{epoch:"adapter-fixture".into(),revision:"0".into()}};
    let saved=||state::StoredState{identity:prepared.identity().clone(),head:head.clone(),payload:prepared.bytes().to_vec()};
    let tick=std::time::Instant::now();
    let run=Run::restore(admission(&snapshot,floor),saved(),progress.clone()).unwrap();
    eprintln!("FIXED_RESTORE_V2_REAL bars=20000 bytes={} restore_us={} cursor={} legacy_encode=CheckpointTooLarge",prepared.bytes().len(),tick.elapsed().as_micros(),run.cursor());
    assert_eq!(run.cursor(),detector.next_open_at());
    assert!(matches!(run.checkpoint, RunCheckpoint::Restored(_)));
    let mut bad=saved();bad.identity.algorithm_version="wrong".into();
    assert!(matches!(Run::restore(admission(&snapshot,floor),bad,progress.clone()),Err(Error::Invalid("restore_cursor_or_codec"))));
    let mut bad=saved();bad.identity.codec_limits["max_retained_bytes"]=json!(1);
    assert!(matches!(Run::restore(admission(&snapshot,floor),bad,progress.clone()),Err(Error::Invalid("restore_cursor_or_codec"))));
    let mut bad=saved();bad.identity.owner_id="other".into();
    assert!(Run::restore(admission(&snapshot,floor),bad,progress.clone()).is_err());
    let mut bad=saved();bad.identity.detector.source.snapshot="other/0".into();
    assert!(Run::restore(admission(&snapshot,floor),bad,progress.clone()).is_err());
    let mut bad=saved();bad.head.next_open_unix+=60;let mut wrong_progress=progress.clone();wrong_progress.head=bad.head.clone();
    assert!(matches!(Run::restore(admission(&snapshot,floor),bad,wrong_progress),Err(Error::Invalid("restore_cursor_or_codec"))));
    let mut wrong_progress=progress.clone();wrong_progress.fence.generation+=1;
    assert!(Run::restore(admission(&snapshot,floor),saved(),wrong_progress).is_err());
    let mut wrong_progress=progress.clone();wrong_progress.read_token.epoch="other".into();
    assert!(matches!(Run::restore(admission(&snapshot,floor),saved(),wrong_progress),Err(Error::SourceChanged)));
    let mut bad=saved();bad.payload[30]^=1;
    assert!(Run::restore(admission(&snapshot,floor),bad,progress.clone()).is_err());

    // Benchmark preparation after restore. The encoded branch recreates the
    // former behavior by discarding the validated detector before replay.
    let feed = Source::new(rows[0].0);
    feed.0.lock().unwrap().bars = rows[20000..20010].iter().map(|row| {
        serde_json::from_value(json!({"openTimeUnix":row.0,"closeTimeUnix":row.0+60,
            "high":row.1,"low":row.2,"close":row.3})).unwrap()
    }).collect();
    let mut previous = saved();
    let mut progress = progress;
    for (n, row) in rows[20000..20010].iter().enumerate() {
        let cutoff = row.0 + 60;
        let expected = detector.push(row.0, Some(serde_json::from_value(json!({
            "high":row.1,"low":row.2,"close":row.3
        })).unwrap()), cutoff).unwrap();
        let restore = || Run::restore(admission(&snapshot, floor), state::StoredState {
            identity: previous.identity.clone(), head: previous.head.clone(), payload: previous.payload.clone(),
        }, progress.clone()).unwrap();
        let feed = &feed;
        let prepare = |run: Run| async move {
            let tick = std::time::Instant::now();
            let Preparation::Page(page) = run.prepare_compact(feed, cutoff, "Decode fixture", None).await.unwrap() else {
                panic!("expected a page")
            };
            (page, tick.elapsed().as_micros())
        };
        let mut repeated = restore();
        repeated.checkpoint = RunCheckpoint::Encoded(previous.payload.clone());
        let owned = restore();
        let ((page, repeat_us), (fast, owned_us)) = if n % 2 == 0 {
            (prepare(repeated).await, prepare(owned).await)
        } else {
            let fast = prepare(owned).await;
            (prepare(repeated).await, fast)
        };
        assert_eq!(page.range(), fast.range());
        assert_eq!(page.setups(), fast.setups());
        assert_eq!(page.setups(), expected.setup.as_slice());
        assert_eq!(page.readiness, fast.readiness);
        assert_eq!(page.stop, fast.stop);
        assert_eq!(page.read_token, fast.read_token);
        assert_eq!(page.state.bytes(), fast.state.bytes());
        assert_eq!(page.state.bytes(), detector.encode_compact_checkpoint().unwrap());
        eprintln!("FIXED_DECODE sample={n} repeat_us={repeat_us} owned_us={owned_us}");
        advance_decode_fixture(&page, &mut previous, &mut progress);
    }
}

fn advance_decode_fixture(page: &Prepared, previous: &mut state::StoredState, progress: &mut Progress) {
    previous.payload = page.state.bytes().to_vec();
    previous.head.sequence += 1;
    previous.head.next_open_unix = page.to;
    previous.head.checksum = digest(&previous.payload);
    progress.head = previous.head.clone();
    progress.read_token = page.read_token.clone();
}
async fn counts(pool: &PgPool) -> (i64, i64, i64, i64) {
    sqlx::query_as("select (select count(*) from resistance_live_states),(select count(*) from live_setups where algorithm_id='resistance_short'),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
        .fetch_one(pool).await.unwrap()
}

async fn compact_next_pages(pool: &PgPool) {
    if std::env::var_os("FIXED_COLD_EXPERIMENT").is_some() {
        compact_cold_pages(pool, std::env::var_os("FIXED_COLD_V3").is_some()).await;
        return;
    }
    let workers = match std::env::var("FIXED_TIMING_WORKERS").as_deref() {
        Ok("1") => Some(1),
        Ok("2") => Some(2),
        Err(std::env::VarError::NotPresent) => None,
        _ => panic!("FIXED_TIMING_WORKERS must be 1 or 2"),
    };
    let Some(workers) = workers else {
        compact_lane(pool, 1, None).await;
        return;
    };
    let ready = std::sync::Arc::new(tokio::sync::Barrier::new(workers + 1));
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(workers + 1));
    let mut tasks = tokio::task::JoinSet::new();
    for lane in 1..=workers {
        let (pool, ready, start) = (pool.clone(), ready.clone(), start.clone());
        tasks.spawn(async move { compact_lane(&pool, lane as i64, Some((&ready, &start))).await });
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        ready.wait().await;
        if std::env::var_os("FIXED_TIMING_LZ4").is_some() {
            sqlx::query("alter table resistance_live_states alter column payload set compression lz4")
                .execute(pool).await.unwrap();
        }
        let lsn: String = sqlx::query_scalar("select pg_current_wal_insert_lsn()::text")
            .fetch_one(pool).await.unwrap();
        let tick = std::time::Instant::now();
        start.wait().await;
        while let Some(result) = tasks.join_next().await { result.unwrap(); }
        let wall_us = tick.elapsed().as_micros();
        let wal: i64 = sqlx::query_scalar("select pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::text::pg_lsn)::bigint")
            .bind(lsn).fetch_one(pool).await.unwrap();
        let compression = if std::env::var_os("FIXED_TIMING_LZ4").is_some() { "lz4" } else { "pglz" };
        let stored: Vec<(Option<String>, i32)> = sqlx::query_as("select pg_column_compression(payload), pg_column_size(payload) from resistance_live_states")
            .fetch_all(pool).await.unwrap();
        assert_eq!(stored.len(), workers);
        if std::env::var_os("FIXED_WARM_ZSTD").is_some() {
            assert!(stored.iter().all(|(method, _)| method.is_none()), "already compressed checkpoint: {stored:?}");
        } else {
            assert!(stored.iter().all(|(method, _)| method.as_deref() == Some(compression)));
        }
        let stored_bytes: i64 = stored.iter().map(|(_, size)| i64::from(*size)).sum();
        eprintln!("TIMING_BATCH workers={workers} pages={} wall_us={wall_us} wal_bytes={wal} compression={compression} final_stored_bytes={stored_bytes} actual_toast={:?}", workers * 10, stored);
    }).await.expect("fixed timing fixture deadline");
}

async fn compact_cold_pages(pool: &PgPool, v3: bool) {
    use setups_db::resistance_live::fixed::controller as store;

    let input = std::fs::read(std::env::var("RESISTANCE_REAL_BARS").expect("saved fixture required")).unwrap();
    assert_eq!(digest(&input), "64b5ebf8b341007eac0b60a51c3b31371a983ca50871e80dab789e1291aa6761");
    let rows: Vec<(i64, String, String, String, String)> = serde_json::from_slice(&input).unwrap();
    let params: ResistanceShortParams = serde_json::from_value(json!({"pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},"minScore":3,"imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},"divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1},"cooldownMinutes":60,"requireDivergence":true,"approachDistancePct":5,"divergenceTimeframes":["15m","1h"]})).unwrap();
    setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
    setups_db::settings_set(pool, "algorithm:resistance_short", &json!({"enabled":true,"params":params})).await.unwrap();
    let origin = rows[0].0;
    let floor = rows[20_000].0;
    let key = "bybit/linear/TEST";
    let source = Source::new(origin);
    {
        let mut feed = source.0.lock().unwrap();
        feed.page_bars = 1000;
        feed.bars = rows[..20_001].iter().map(|r| serde_json::from_value(json!({"openTimeUnix":r.0,"closeTimeUnix":r.0+60,"high":r.1,"low":r.2,"close":r.3})).unwrap()).collect();
    }
    let captured = capture_source(&source, 1, &instrument(), floor, None).await.unwrap();
    let control = fixed::read_control(pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let fence = fixed::bind_source_in(&mut tx, &control, key, None, &captured).await.unwrap().unwrap();
    let snapshot = fixed::Snapshot { control, source: captured, fence };
    let admitted = admission(&snapshot, floor);
    let stored_admission = store::Admission { version: 1, fence: snapshot.fence.clone(), bootstrap: admitted.bootstrap, reconstruction_cutoff: floor };
    assert!(store::admit_in(&mut tx, &snapshot, 1, None, &stored_admission).await.unwrap());
    tx.commit().await.unwrap();
    let mut reference = ResistanceShortDetector::new(admitted.identity.clone(), admitted.params.clone(), admitted.bootstrap, Default::default()).unwrap();
    let mut record = store::load(pool, key).await.unwrap().unwrap();
    assert!(record.progress.is_none());
    let mut run = Run::new(admitted).unwrap();
    assert_eq!(run.cursor(), origin);
    let mut peak = 0;
    let started = std::time::Instant::now();
    for n in 0..=20 {
        let start = n * 1000;
        let end = (start + 1000).min(20_001);
        let cutoff = if n < 20 { floor } else { floor + 60 };
        let mut expected = Vec::new();
        for r in &rows[start..end] {
            let input = serde_json::from_value(json!({"high":r.1,"low":r.2,"close":r.3})).unwrap();
            if let Some(setup) = reference.push(r.0, Some(input), cutoff).unwrap().setup {
                expected.push(setup);
            }
        }
        let tick = std::time::Instant::now();
        // Start with a committed v2 head, then transition to v3 without re-admission.
        let use_v3 = v3 && n > 0;
        let prepared = if use_v3 {
            run.prepare_compact_v3(&source, cutoff, "Compact cold fixture", None).await
        } else {
            run.prepare_compact(&source, cutoff, "Compact cold fixture", None).await
        }.unwrap();
        let Preparation::Page(page) = prepared else { panic!("cold page required") };
        assert_eq!(page.range(), (origin + start as i64 * 60, origin + end as i64 * 60));
        assert_eq!(page.setups(), expected);
        assert!(expected.is_empty());
        let bytes = if use_v3 { reference.encode_compact_checkpoint_v3() } else { reference.encode_compact_checkpoint() }.unwrap();
        assert_eq!(page.state.bytes(), bytes);
        assert!(bytes.len() <= state::MAX_CHECKPOINT_BYTES);
        peak = peak.max(bytes.len());
        let proof = page.revalidate(&source, None).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let progress = page.persist_in(&mut tx, &proof, Default::default(), None).await.unwrap().unwrap();
        assert!(store::save_in(&mut tx, key, &record.stamp, &record.admission, page.identity(), &json!(progress)).await.unwrap());
        tx.commit().await.unwrap();
        assert_eq!(progress.head.sequence, n as i64 + 1);
        assert_eq!(progress.head.checksum, digest(&bytes));
        assert_eq!(progress.head.next_open_unix, reference.next_open_at());
        if v3 && n == 1 {
            let mut stale = pool.begin().await.unwrap();
            assert!(page.persist_in(&mut stale, &proof, Default::default(), None).await.unwrap().is_none());
            stale.rollback().await.unwrap();
        }
        let previous = record.stamp;
        record = store::load(pool, key).await.unwrap().unwrap();
        assert_eq!(record.stamp.revision, previous.revision + 1);
        assert_eq!(record.stamp.head.as_ref(), Some(&progress.head));
        assert_eq!(record.admission, stored_admission);
        let saved = store::load_state(pool, &record).await.unwrap().unwrap();
        assert_eq!(saved.payload, bytes);
        if let Some(head) = previous.head {
            assert_eq!(saved.head.id, head.id);
            assert_eq!(saved.head.identity_hash, head.identity_hash);
        }
        run = Run::restore(admission(&snapshot, floor), saved, serde_json::from_value(record.progress.clone().unwrap()).unwrap()).unwrap();
        assert_eq!(run.cursor(), reference.next_open_at());
        eprintln!("FIXED_COLD_PAGE version={} sequence={} processed={} bytes={} wall_us={}", if use_v3 {3} else {2}, n+1, end, bytes.len(), tick.elapsed().as_micros());
    }
    assert_eq!(counts(pool).await, (1, 0, 0, 0));
    assert_eq!(source.0.lock().unwrap().reads.len(), 21);
    assert!(matches!(reference.encode_checkpoint(), Err(setups_detector::ResistanceDetectorError::CheckpointTooLarge)));
    eprintln!("FIXED_COLD_DONE v3={v3} pages=21 bars=20001 peak_bytes={peak} wall_us={} persisted_and_restored=true", started.elapsed().as_micros());
}

async fn compact_lane(
    pool: &PgPool,
    lane: i64,
    timing: Option<(&tokio::sync::Barrier, &tokio::sync::Barrier)>,
) {
    use setups_db::resistance_live::fixed::controller as store;
    const RESIDENT_BYTES_PER_LANE: usize = 8 * 1024 * 1024;
    let resident_mode=std::env::var_os("FIXED_RESIDENT_EXPERIMENT").is_some();
    let v3 = std::env::var_os("FIXED_WARM_V3").is_some();
    let compressed = std::env::var_os("FIXED_WARM_ZSTD").is_some();
    assert!(!(v3 || compressed) || !resident_mode, "compare durable codecs without resident experiment");
    assert!(!(v3 && compressed), "choose one opt-in codec");
    let capture = if compressed { state::PreparedState::capture_compressed } else if v3 { state::PreparedState::capture_compact_v3 } else { state::PreparedState::capture_compact };
    let encode = if compressed { ResistanceShortDetector::encode_compressed_checkpoint } else if v3 { ResistanceShortDetector::encode_compact_checkpoint_v3 } else { ResistanceShortDetector::encode_compact_checkpoint };
    let load_tick=std::time::Instant::now();
    let input=std::fs::read(std::env::var("RESISTANCE_REAL_BARS").expect("saved fixture required")).unwrap();
    assert_eq!(digest(&input),"64b5ebf8b341007eac0b60a51c3b31371a983ca50871e80dab789e1291aa6761");
    let rows:Vec<(i64,String,String,String,String)>=serde_json::from_slice(&input).unwrap();
    eprintln!("TIMING_LOAD rows={} us={}",rows.len(),load_tick.elapsed().as_micros());
    let params:ResistanceShortParams=serde_json::from_value(json!({"pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},"minScore":3,"imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},"divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1},"cooldownMinutes":60,"requireDivergence":true,"approachDistancePct":5,"divergenceTimeframes":["15m","1h"]})).unwrap();
    setups_db::settings_set(pool,"live",&json!({"enabled":true})).await.unwrap();
    setups_db::settings_set(pool,"algorithm:resistance_short",&json!({"enabled":true,"params":params})).await.unwrap();
    let origin=rows[0].0;let floor=rows[20000].0;
    let instrument = if lane == 1 { instrument() } else { carrier::Instrument {symbol:"TEST2".into(), ..instrument()} };
    let key = format!("bybit/linear/{}", instrument.symbol);
    let source=Source::new(origin);
    { let mut feed=source.0.lock().unwrap();feed.bars=rows[..20010].iter().map(|r|serde_json::from_value(json!({"openTimeUnix":r.0,"closeTimeUnix":r.0+60,"high":r.1,"low":r.2,"close":r.3})).unwrap()).collect(); }
    let captured=capture_source(&source,lane,&instrument,floor,None).await.unwrap();
    let control=fixed::read_control(pool).await.unwrap();let mut tx=pool.begin().await.unwrap();
    let fence=fixed::bind_source_in(&mut tx,&control,&key,None,&captured).await.unwrap().unwrap();
    let snapshot=fixed::Snapshot{control,source:captured,fence};tx.commit().await.unwrap();
    let admission=||Admission::from_snapshot(snapshot.clone(),lane,instrument.clone(),floor).unwrap();
    let admitted=admission();
    let mut reference=ResistanceShortDetector::new(admitted.identity.clone(),admitted.params.clone(),admitted.bootstrap,Default::default()).unwrap();
    let hlc=|r:&(i64,String,String,String,String)|serde_json::from_value(json!({"high":r.1,"low":r.2,"close":r.3})).unwrap();
    let inputs:Vec<_>=rows[..20010].iter().map(hlc).collect();
    let spike_bars:Vec<_>=rows[..20010].iter().map(|r|setups_domain::DetectorBar{open_time_unix:r.0,close:r.3.clone(),quote_turnover:r.4.clone()}).collect();
    let mut spike=setups_detector::PriceVolumeSpikeDetector::new(setups_domain::SpikeParams{price_growth_pct:"12".into(),window_minutes:5,baseline_long_days:1,baseline_short_days:1,volume_multiplier:"3".into(),cooldown_minutes:5,max_gap_percent:"1".into(),max_consecutive_gap_minutes:5,required_recent_minutes:10},None).unwrap();
    let tick=std::time::Instant::now();
    for (r,hlc) in rows[..20000].iter().zip(&inputs) {reference.push(r.0,Some(*hlc),r.0+60).unwrap();}
    eprintln!("TIMING_PREFIX detector=resistance rows=20000 us={}",tick.elapsed().as_micros());
    let tick=std::time::Instant::now();for bar in &spike_bars[..20000] {std::hint::black_box(spike.push(bar).unwrap());}
    eprintln!("TIMING_PREFIX detector=spike rows=20000 us={}",tick.elapsed().as_micros());
    assert!(matches!(reference.encode_checkpoint(),Err(setups_detector::ResistanceDetectorError::CheckpointTooLarge)));
    let initial=capture("admin".into(),key.clone(),state::Scope::Fixed{generation:snapshot.fence.generation},&reference).unwrap();
    let stored_admission=store::Admission{version:1,fence:snapshot.fence.clone(),bootstrap:reference.bootstrap(),reconstruction_cutoff:floor};
    let mut tx=pool.begin().await.unwrap();assert!(store::admit_in(&mut tx,&snapshot,lane,None,&stored_admission).await.unwrap());tx.commit().await.unwrap();
    let mut record=store::load(pool,&key).await.unwrap().unwrap();
    let mut tx=pool.begin().await.unwrap();
    let head=state::compare_and_swap_in(&mut tx,&initial,None,Default::default()).await.unwrap().unwrap();
    let progress=Progress{version:1,fence:snapshot.fence.clone(),bootstrap:reference.bootstrap(),head:head.clone(),read_token:TailReadToken{epoch:"adapter-fixture".into(),revision:"0".into()}};
    assert!(store::save_in(&mut tx,&key,&record.stamp,&record.admission,initial.identity(),&json!(progress)).await.unwrap());tx.commit().await.unwrap();
    record=store::load(pool,&key).await.unwrap().unwrap();
    let mut run=Run::restore(admission(),store::load_state(pool,&record).await.unwrap().unwrap(),serde_json::from_value(record.progress.clone().unwrap()).unwrap()).unwrap();
    let mut resident=resident_mode.then(||ResistanceShortDetector::from_checkpoint(initial.bytes(),&run.admission.identity,run.admission.params.clone(),run.admission.bootstrap,Default::default()).unwrap());
    drop(initial);
    let mut peak_bytes=resident.as_ref().map_or(0,ResistanceShortDetector::retained_capacity_bytes);
    assert!(peak_bytes<=RESIDENT_BYTES_PER_LANE);
    let mut total_setups=0;
    if let Some((ready, start)) = timing {
        ready.wait().await;
        start.wait().await;
    }
    for (n,row) in rows[20000..20010].iter().enumerate() {
        let tick=std::time::Instant::now();
        let expected=reference.push(row.0,Some(inputs[20000+n]),row.0+60).unwrap();
        let resistance_ns=tick.elapsed().as_nanos();
        let tick=std::time::Instant::now();std::hint::black_box(spike.push(&spike_bars[20000+n]).unwrap());let spike_ns=tick.elapsed().as_nanos();
        let tick=std::time::Instant::now();
        // A tentative detector is local to this page until the durable successor is verified.
        let (prepared,advanced,capture_us)=if let Some(detector)=resident.take() {
            let (prepared,next,capture)=resident_fixture_prepare(run,detector,&source,row.0+60).await;
            peak_bytes=peak_bytes.max(next.retained_capacity_bytes());
            assert!(peak_bytes<=RESIDENT_BYTES_PER_LANE);
            (prepared,Some(next),capture)
        } else {
            let page = if compressed { run.prepare_compressed(&source,row.0+60,"Compact fixed fixture",None).await } else if v3 { run.prepare_compact_v3(&source,row.0+60,"Compact fixed fixture",None).await } else { run.prepare_compact(&source,row.0+60,"Compact fixed fixture",None).await };
            let Preparation::Page(prepared)=page.unwrap() else {panic!("next page required")};(prepared,None,0)
        };
        let prepare_us=tick.elapsed().as_micros();
        assert_eq!(prepared.range(),(row.0,row.0+60));
        assert_eq!(prepared.setups(),expected.setup.as_slice());
        total_setups+=prepared.setups().len();
        let expected_checkpoint=encode(&reference).unwrap();
        if compressed { assert!(expected_checkpoint.starts_with(b"RSDETZ03")); }
        assert_eq!(prepared.state.bytes(),expected_checkpoint);
        let tick=std::time::Instant::now();let proof=prepared.revalidate(&source,None).await.unwrap();let revalidate_us=tick.elapsed().as_micros();
        let tick=std::time::Instant::now();
        let mut tx=pool.begin().await.unwrap();
        let begin_us=tick.elapsed().as_micros();
        let phase=std::time::Instant::now();
        let progress=prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
        let state_us=phase.elapsed().as_micros();
        let phase=std::time::Instant::now();
        assert!(store::save_in(&mut tx,&key,&record.stamp,&record.admission,prepared.identity(),&json!(progress)).await.unwrap());
        let progress_us=phase.elapsed().as_micros();
        let phase=std::time::Instant::now();
        tx.commit().await.unwrap();
        let commit_us=phase.elapsed().as_micros();
        let persist_us=tick.elapsed().as_micros();
        // Only a known matching committed successor permits retaining RAM.
        assert_eq!(progress.head.checksum,digest(prepared.state.bytes()));
        assert_eq!(progress.head.next_open_unix,reference.next_open_at());
        assert_eq!(progress.head.id,head.id);assert_eq!(progress.head.sequence,n as i64+2);
        if timing.is_none() {
            let mut stale=pool.begin().await.unwrap();assert!(prepared.persist_in(&mut stale,&proof,Default::default(),None).await.unwrap().is_none());stale.rollback().await.unwrap();
        }
        let tick=std::time::Instant::now();
        let revision=record.stamp.revision;
        record=store::load(pool,&key).await.unwrap().unwrap();
        let loaded_progress:Progress=serde_json::from_value(record.progress.clone().unwrap()).unwrap();
        let saved=store::load_state(pool,&record).await.unwrap().unwrap();let load_us=tick.elapsed().as_micros();
        assert_eq!(record.stamp.revision,revision+1);
        assert_eq!(record.stamp.head.as_ref(),Some(&progress.head));
        assert_eq!(record.admission,stored_admission);
        assert_eq!(&saved.identity,prepared.identity());
        assert_eq!(saved.head,progress.head);
        assert_eq!(record.progress.as_ref(),Some(&json!(progress)));
        assert_eq!(saved.payload,expected_checkpoint);
        let tick=std::time::Instant::now();
        run=if let Some(detector)=advanced {
            let accepted=prepared.into_run(loaded_progress).unwrap();
            assert_eq!(detector.next_open_at(),accepted.cursor());
            resident=Some(detector);
            accepted
        } else {Run::restore(admission(),saved,loaded_progress).unwrap()};
        let restore_us=tick.elapsed().as_micros();
        assert_eq!(run.cursor(),reference.next_open_at());
        eprintln!("TIMING_PAGE resident={} sample={} resistance_ns={} spike_ns={} prepare_us={} revalidate_us={} persist_commit_us={} db_load_us={} restore_or_accept_us={} bytes={} setups={} version={}",resident_mode,n+1,resistance_ns,spike_ns,prepare_us,revalidate_us,persist_us,load_us,restore_us,expected_checkpoint.len(),expected.setup.as_slice().len(),if compressed {4} else if v3 {3} else {2});
        if timing.is_some() {
            eprintln!("TIMING_WRITE lane={lane} sample={} capture_us={capture_us} begin_us={begin_us} state_us={state_us} progress_us={progress_us} commit_us={commit_us}",n+1);
        }
        if resident_mode && timing.is_none() && matches!(n,2|6) {
            // Eviction, tentative advance and rollback must discard advanced RAM.
            drop(resident.take());
            let committed=store::load_state(pool,&record).await.unwrap().unwrap();
            let tentative=ResistanceShortDetector::from_checkpoint(&committed.payload,&committed.identity.detector,committed.identity.params.clone(),committed.identity.bootstrap,Default::default()).unwrap();
            let (candidate,tentative,_)=resident_fixture_prepare(run,tentative,&source,rows[20001+n].0+60).await;
            peak_bytes=peak_bytes.max(tentative.retained_capacity_bytes());
            assert!(peak_bytes<=RESIDENT_BYTES_PER_LANE);
            let proof=candidate.revalidate(&source,None).await.unwrap();let before=counts(pool).await;
            let mut tx=pool.begin().await.unwrap();let rolled=candidate.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();assert!(store::save_in(&mut tx,&key,&record.stamp,&record.admission,candidate.identity(),&json!(rolled)).await.unwrap());tx.rollback().await.unwrap();
            drop(candidate);drop(tentative);
            assert_eq!(counts(pool).await,before);
            let reloaded=store::load(pool,&key).await.unwrap().unwrap();assert_eq!(reloaded.stamp,record.stamp);assert_eq!(reloaded.progress,record.progress);
            let saved=store::load_state(pool,&reloaded).await.unwrap().unwrap();assert_eq!(saved.head,committed.head);assert_eq!(saved.payload,committed.payload);
            resident=Some(ResistanceShortDetector::from_checkpoint(&saved.payload,&saved.identity.detector,saved.identity.params.clone(),saved.identity.bootstrap,Default::default()).unwrap());
            peak_bytes=peak_bytes.max(resident.as_ref().unwrap().retained_capacity_bytes());
            assert!(peak_bytes<=RESIDENT_BYTES_PER_LANE);
            run=Run::restore(admission(),saved,serde_json::from_value(reloaded.progress.unwrap()).unwrap()).unwrap();
            assert_eq!(resident.as_ref().unwrap().next_open_at(),run.cursor());
            eprintln!("RESIDENT_RECOVERY eviction=true rollback=true advanced_ram_discarded=true durable_head_unchanged=true");
        }
    }
    let (_,setups,_,_)=counts(pool).await;assert_eq!(setups,total_setups as i64);
    assert_eq!(source.0.lock().unwrap().reads.len(),if resident_mode && timing.is_none() {12} else {10});
    if resident_mode {
        assert!(resident.take().is_some());
        eprintln!("FIXED_RESIDENT_BUDGET lane={lane} peak_bytes={peak_bytes} limit_bytes={RESIDENT_BYTES_PER_LANE} released=true");
    }
    if std::env::var_os("FIXED_TOAST_PROBE").is_some() {
        assert!(timing.is_none());
        let saved=store::load_state(pool,&record).await.unwrap().unwrap();
        probe_toast(pool, &saved.head, &saved.payload).await;
    }
}

async fn probe_toast(pool: &PgPool, head: &state::Head, payload: &[u8]) {
    let default: String = sqlx::query_scalar("show default_toast_compression").fetch_one(pool).await.unwrap();
    assert_eq!(default, "pglz");
    assert_eq!(digest(payload), head.checksum);
    let mut conn = pool.acquire().await.unwrap();
    for (mode, ddl) in [
        ("pglz", None),
        ("lz4", Some("alter table resistance_live_states alter column payload set compression lz4")),
        ("external", Some("alter table resistance_live_states alter column payload set storage external")),
    ] {
        if let Some(ddl) = ddl { sqlx::query(ddl).execute(&mut *conn).await.unwrap(); }
        for sample in 0..6 {
            let mut tx = conn.begin().await.unwrap();
            let started = std::time::Instant::now();
            let size: i32 = sqlx::query_scalar("select octet_length($1::bytea)")
                .bind(payload).fetch_one(&mut *tx).await.unwrap();
            let transfer_us = started.elapsed().as_micros();
            assert_eq!(size as usize, payload.len());
            let started = std::time::Instant::now();
            let plan: serde_json::Value = sqlx::query_scalar("explain (analyze, buffers, wal, format json) update resistance_live_states set sequence=$2,next_open_unix=$3,checksum=$4,payload=$5,updated_at=clock_timestamp() where id=$1 returning id,identity_hash,sequence,next_open_unix,checksum")
                .bind(head.id).bind(head.sequence + 1).bind(head.next_open_unix).bind(&head.checksum)
                .bind(payload).fetch_one(&mut *tx).await.unwrap();
            let client_us = started.elapsed().as_micros();
            let profile = &plan[0];
            let server_ms = profile["Execution Time"].as_f64().unwrap();
            let wal_bytes = profile["Plan"]["WAL Bytes"].as_u64().unwrap();
            let (stored_bytes, compression, checksum): (i32, Option<String>, String) = sqlx::query_as("select pg_column_size(payload), pg_column_compression(payload), encode(sha256(payload),'hex') from resistance_live_states where id=$1")
                .bind(head.id).fetch_one(&mut *tx).await.unwrap();
            assert_eq!(compression.as_deref(), (mode != "external").then_some(mode));
            assert_eq!(checksum, head.checksum);
            tx.rollback().await.unwrap();
            eprintln!("TOAST_PROBE mode={mode} sample={sample} transfer_us={transfer_us} client_us={client_us} server_ms={server_ms} wal_bytes={wal_bytes} stored_bytes={stored_bytes}");
        }
    }
}

// Test-only hot-page adapter, using the same checked replay and source proofs.
async fn resident_fixture_prepare(run: Run, detector: ResistanceShortDetector, source: &Source, cutoff: i64) -> (Prepared,ResistanceShortDetector,u128) {
    assert_eq!(run.cursor(),detector.next_open_at());
    assert!(run.head.is_some());
    let before=run.admission.verify(source,run.cursor,&run.read_token,cutoff,None).await.unwrap();
    let page=setups_replay::resistance_replay_page_owned(ResistanceReplayOptions{source,identity:&run.admission.identity,params:run.admission.params.clone(),bootstrap:run.admission.bootstrap,from_unix:run.admission.bootstrap.emission_floor().min(cutoff),to_unix:cutoff.checked_add(1).unwrap(),observation_cutoff:cutoff,detector_limits:Default::default(),checkpoint:None,cancel:None},ResistanceReplayLimits{max_minutes:1000,source_page_bars:1000,max_setups:32,max_output_bytes:128*1024,source_timeout:Duration::from_secs(2)},detector,ResistanceReplayCursor{next_open_unix:run.cursor}).await.unwrap();
    assert_ne!(page.stop,ResistanceReplayStop::Cancelled);
    let detector=page.checkpoint.into_detector();
    let after=run.admission.verify(source,detector.next_open_at(),&before,cutoff,None).await.unwrap();
    let phase=std::time::Instant::now();
    let state=state::PreparedState::capture_compact("admin".into(),run.admission.fence.instrument_key.clone(),state::Scope::Fixed{generation:run.admission.fence.generation},&detector).unwrap();
    let capture_us=phase.elapsed().as_micros();
    let setups=page.setups;
    assert!(setups.is_empty(),"this timing harness only covers the saved zero-event bars");
    (Prepared{admission:run.admission,state,previous:run.head,from:run.cursor,to:detector.next_open_at(),cutoff,read_token:after,events:Vec::new(),setups,readiness:page.readiness,stop:page.stop},detector,capture_us)
}
async fn save_progress(tx: &mut Transaction<'_, Postgres>, progress: &Progress) {
    // Fixture controller store only. Production metadata ownership remains an
    // explicit integration dependency, not a new hidden settings namespace.
    sqlx::query("insert into adapter_progress(id,value) values(1,$1) on conflict(id) do update set value=excluded.value")
        .bind(json!(progress)).execute(&mut **tx).await.unwrap();
}
async fn restart(pool: &PgPool, snapshot: &fixed::Snapshot, identity: &state::Identity) -> Run {
    let value: serde_json::Value =
        sqlx::query_scalar("select value from adapter_progress where id=1")
            .fetch_one(pool)
            .await
            .unwrap();
    let progress: Progress = serde_json::from_value(value).unwrap();
    let saved = state::load(pool, identity).await.unwrap().unwrap();
    Run::restore(
        admission(snapshot, progress.bootstrap.emission_floor()),
        saved,
        progress,
    )
    .unwrap()
}

#[tokio::test]
async fn inactive_native_fixed_adapter_canonical_atomic_restart_gap_and_fence() {
    fixed_sql_fixture(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated TEST_DATABASE_URL and saved RESISTANCE_REAL_BARS"]
async fn compact_fixed_prepare_large_next_pages_persist_reload_and_match() {
    fixed_sql_fixture(true).await;
}

async fn fixed_sql_fixture(compact: bool) {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("isolated TEST_DATABASE_URL required for this focused acceptance test");
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(matches!(
        options.get_host(),
        "127.0.0.1" | "localhost" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "fixed_resistance_adapter_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let test_pool = pool.clone();
    let result=std::panic::AssertUnwindSafe(async move {
        let pool=test_pool;
        let baseline=include_str!("../../../../../db/migrations/0010_baseline.sql").lines()
            .filter(|line|!line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        sqlx::query("create table adapter_progress(id integer primary key,value jsonb not null check(octet_length(value::text)<=4096))")
            .execute(&pool).await.unwrap();
        if compact { compact_next_pages(&pool).await; return; }
        let params:ResistanceShortParams=serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":5,
            "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
            "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap();
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        setups_db::settings_set(&pool,"algorithm:resistance_short",&json!({"enabled":true,"params":params})).await.unwrap();
        setups_db::settings_set(&pool,"notifications",&json!({"maxAgeSeconds":3600})).await.unwrap();
        let relay=setups_db::telegram::get_config(&pool).await.unwrap();
        setups_db::telegram::set_config(&pool,relay.revision,true,"https://relay.example").await.unwrap();
        crate::telegram::route_fixture(&pool, "resistance_short").await;

        let origin=chrono::Utc::now().timestamp().div_euclid(900)*900-75*60;
        let floor=origin+45*60;let cutoff=origin+60*60;let source=Source::new(origin);
        let captured=capture_source(&source,1,&instrument(),floor,None).await.unwrap();
        let control=fixed::read_control(&pool).await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        let fence=fixed::bind_source_in(&mut tx,&control,"bybit/linear/TEST",None,&captured).await.unwrap().unwrap();
        let snapshot=fixed::Snapshot {control,source:captured,fence};
        tx.commit().await.unwrap();
        let mut run=Run::new(admission(&snapshot,floor)).unwrap();
        assert_eq!(run.cursor(),origin,"cold starts at canonical origin, never a recent tail");
        let mut emitted=Vec::new();let mut saved_identity=None;
        while run.cursor()<cutoff {
            let Preparation::Page(prepared)=run.prepare(&source,cutoff,"Native fixed",None).await.unwrap() else {panic!("expected progress");};
            assert!(prepared.range().1-prepared.range().0<=3*60);
            assert!(prepared.state.bytes().len()<=state::MAX_CHECKPOINT_BYTES);
            assert_eq!(serde_json::from_slice::<serde_json::Value>(prepared.state.bytes()).unwrap()["format_version"],1);
            assert!(prepared.setups().len()<=32);
            assert!(prepared.setups().iter().all(|raw|raw.close_time_unix>=floor && raw.close_time_unix<=cutoff));
            emitted.extend_from_slice(prepared.setups());
            let proof=prepared.revalidate(&source,None).await.unwrap();
            let before=counts(&pool).await;
            let mut tx=pool.begin().await.unwrap();
            let tentative=prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
            save_progress(&mut tx,&tentative).await;
            tx.rollback().await.unwrap();
            assert_eq!(counts(&pool).await,before,"state and native setup/outboxes roll back together");
            let mut tx=pool.begin().await.unwrap();
            let progress=prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
            save_progress(&mut tx,&progress).await;tx.commit().await.unwrap();
            assert_eq!(prepared.reconcile(&pool).await.unwrap(),state::Reconciliation::Successor(progress.head.clone()));
            let mut stale=pool.begin().await.unwrap();
            assert!(prepared.persist_in(&mut stale,&proof,Default::default(),None).await.unwrap().is_none());
            stale.rollback().await.unwrap();
            let identity=prepared.identity().clone();saved_identity=Some(identity.clone());
            let next=prepared.into_run(progress).unwrap();
            run=restart(&pool,&snapshot,&identity).await;
            assert_eq!(run.cursor(),next.cursor(),"every page restores the exact head/cooldown");
        }
        assert!(!emitted.is_empty());
        let identity=saved_identity.unwrap();
        assert_eq!(source.0.lock().unwrap().reads[0].from_unix,origin);
        // Compare page/restart output against one native streaming detector,
        // without another source scan or an alternate scoring formula.
        let mut native=ResistanceShortDetector::new(identity.detector.clone(),identity.params.clone(),identity.bootstrap,Default::default()).unwrap();
        let mut direct=Vec::new();
        for row in &source.0.lock().unwrap().bars {
            let input=serde_json::from_value(json!({"high":row.high,"low":row.low,"close":row.close})).unwrap();
            if let Some(raw)=native.push(row.open_time_unix,Some(input),cutoff).unwrap().setup {direct.push(raw);}
        }
        assert_eq!(emitted,direct);
        let (_,setups,push,telegram)=counts(&pool).await;
        assert_eq!(setups,emitted.len() as i64);assert_eq!(push,setups);assert_eq!(telegram,setups);

        // Ordinary forward inserts are outside the consumed prefix. A newer
        // mutable guard token is persisted separately from the native identity.
        {let mut feed=source.0.lock().unwrap();feed.bars.extend((60..75).map(|minute|bar(origin,minute)));
            feed.revision=1;feed.changes.push((1,cutoff,origin+75*60));}
        let Preparation::Page(prepared)=run.prepare(&source,origin+63*60,"Native fixed",None).await.unwrap() else {panic!("tail page");};
        let proof=prepared.revalidate(&source,None).await.unwrap();let mut tx=pool.begin().await.unwrap();
        let progress=prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
        assert_eq!(progress.read_token.revision,"1");save_progress(&mut tx,&progress).await;tx.commit().await.unwrap();
        run=restart(&pool,&snapshot,&identity).await;
        assert_eq!(run.read_token.revision,"1");
        assert!(run.admission.identity.source.snapshot.ends_with("/0"));
        assert_eq!(run.cursor(),prepared.into_run(progress).unwrap().cursor());

        {let mut feed=source.0.lock().unwrap();feed.bars.retain(|row|row.open_time_unix!=origin+65*60);
            feed.revision=2;feed.changes.push((2,origin+65*60,origin+66*60));}
        while run.cursor()<origin+75*60 {
            let Preparation::Page(prepared)=run.prepare(&source,origin+75*60,"Native fixed",None).await.unwrap() else {panic!("gap page");};
            if prepared.range().0>=origin+66*60 {
                assert!(prepared.setups().is_empty());
                assert!(prepared.readiness.iter().all(|interval|serde_json::to_value(&interval.score).unwrap()["status"]=="historical_gap"));
            }
            let proof=prepared.revalidate(&source,None).await.unwrap();let mut tx=pool.begin().await.unwrap();
            let progress=prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
            save_progress(&mut tx,&progress).await;tx.commit().await.unwrap();
            run=restart(&pool,&snapshot,&identity).await;
        }
        let Preparation::Page(stale_candidate)=run.prepare(&source,origin+76*60,"Native fixed",None).await.unwrap() else {panic!("pending missing closed minute");};
        let stale_proof=stale_candidate.revalidate(&source,None).await.unwrap();
        let reads=source.0.lock().unwrap().reads.len();
        run=restart(&pool,&snapshot,&identity).await;
        source.0.lock().unwrap().unknown=true;
        assert!(matches!(run.prepare(&source,origin+75*60,"Native fixed",None).await,Err(Error::SourceUnknown)));
        assert_eq!(source.0.lock().unwrap().reads.len(),reads);
        source.0.lock().unwrap().unknown=false;
        run=restart(&pool,&snapshot,&identity).await;
        {let mut feed=source.0.lock().unwrap();feed.bars.push(bar(origin,65));feed.bars.sort_by_key(|row|row.open_time_unix);
            feed.revision=3;feed.changes.push((3,origin+65*60,origin+66*60));}
        assert!(matches!(run.prepare(&source,origin+75*60,"Native fixed",None).await,Err(Error::SourceChanged)),"repair cannot silently re-warm the same source generation");
        let cancelled=CancelToken::new();cancelled.cancel();
        run=restart(&pool,&snapshot,&identity).await;
        assert!(matches!(run.prepare(&source,origin+75*60,"Native fixed",Some(&cancelled)).await,Err(Error::Cancelled)));

        // A pre-admitted candidate must not reconstruct a current token after
        // Stop->Start, even when its bytes and source proof are retained.
        setups_db::settings_set(&pool,"live",&json!({"enabled":false})).await.unwrap();
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let before=counts(&pool).await;let mut tx=pool.begin().await.unwrap();
        assert!(stale_candidate.persist_in(&mut tx,&stale_proof,Default::default(),None).await.unwrap().is_none());
        tx.rollback().await.unwrap();assert_eq!(counts(&pool).await,before);
    }).catch_unwind().await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
