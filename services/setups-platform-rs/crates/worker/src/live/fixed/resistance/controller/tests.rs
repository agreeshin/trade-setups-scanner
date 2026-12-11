use super::*;
use setups_mdclient::TailReadGuardStatus;
use sqlx::{
    Connection,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::sync::Mutex;

struct Feed {
    origin: i64,
    end: i64,
    revision: i64,
    changes: Vec<(i64, i64, i64)>,
    missing: Option<i64>,
    unknown: bool,
    reads: Vec<(i64, i64)>,
}
struct Fixture(Mutex<Feed>);
impl Fixture {
    fn new(origin: i64) -> Self {
        Self(Mutex::new(Feed {
            origin,
            end: 45,
            revision: 0,
            changes: Vec::new(),
            missing: None,
            unknown: false,
            reads: Vec::new(),
        }))
    }
    fn append(&self, end: i64) {
        let mut feed = self.0.lock().unwrap();
        let old = feed.end;
        assert!(end > old && end <= 90);
        feed.end = end;
        feed.revision += 1;
        let change = (
            feed.revision,
            feed.origin + old * 60,
            feed.origin + end * 60,
        );
        assert!(feed.changes.len() < 10);
        feed.changes.push(change);
    }
    fn repair(&self, missing: Option<i64>) {
        let mut feed = self.0.lock().unwrap();
        feed.missing = missing;
        feed.revision += 1;
        let change = (feed.revision, feed.origin + 10 * 60, feed.origin + 11 * 60);
        assert!(feed.changes.len() < 8);
        feed.changes.push(change);
    }
}
impl OhlcSource for Fixture {
    async fn read(&self, q: &OhlcSourceQuery) -> Result<OhlcPage, String> {
        let mut feed = self.0.lock().unwrap();
        assert!(feed.reads.len() < 128);
        assert!(q.limit.is_some_and(|limit| limit <= 1000));
        assert!(q.to_unix - q.from_unix <= 1000 * 60);
        feed.reads.push((q.from_unix, q.to_unix));
        let mut bars:Vec<OhlcBarDto>=(0..feed.end).filter(|minute|Some(*minute)!=feed.missing)
            .filter(|minute|feed.origin+minute*60>=q.from_unix && feed.origin+minute*60<q.to_unix).take(6)
            .map(|minute|serde_json::from_value(json!({"openTimeUnix":feed.origin+minute*60,"closeTimeUnix":feed.origin+(minute+1)*60,
                "high":if minute==1 {"200"}else{"100"},"low":"100","close":"100"})).unwrap()).collect();
        let more = bars.len() > 5;
        bars.truncate(5);
        Ok(OhlcPage {
            next_cursor_unix: more.then(|| bars.last().unwrap().open_time_unix),
            bars,
        })
    }
}
impl VerifiedSource for Fixture {
    async fn observe(&self, q: &TailReadGuardQuery, _cutoff: i64) -> Result<Observation, Error> {
        let feed = self.0.lock().unwrap();
        let status = if feed.unknown {
            TailReadGuardStatus::Unknown
        } else if let Some(previous) = &q.previous {
            if previous.epoch != "controller-fixture"
                || feed.changes.iter().any(|(rev, from, to)| {
                    *rev > previous.revision.parse::<i64>().unwrap()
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
                    epoch: "controller-fixture".into(),
                    revision: feed.revision.to_string(),
                }),
            },
        })
    }
}
fn item(id: i64, symbol: &str) -> CatalogInstrument {
    CatalogInstrument {
        id,
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: symbol.into(),
        status: "active".into(),
    }
}
async fn record(pool: &PgPool) -> store::Record {
    store::load(pool, "bybit/linear/TEST")
        .await
        .unwrap()
        .unwrap()
}
async fn counts(pool: &PgPool) -> (i64, i64, i64, i64, i64) {
    sqlx::query_as("select (select count(*) from resistance_live_states),(select count(*) from resistance_live_references),(select count(*) from live_setups where algorithm_id='resistance_short' and adaptive_slot_id is null),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
        .fetch_one(pool).await.unwrap()
}
async fn caught_up(pool: &PgPool, source: &Fixture, item: &CatalogInstrument, cutoff: i64) {
    for _ in 0..32 {
        match step(pool, source, item, cutoff, None).await.unwrap() {
            Step::Advanced {
                caught_up: true, ..
            }
            | Step::Idle { .. } => return,
            Step::Advanced { .. } | Step::Admitted { .. } | Step::Stale => {}
            Step::Disabled => panic!("unexpected disabled controller"),
        }
    }
    panic!("bounded fixture did not progress");
}
async fn pending(
    pool: &PgPool,
    source: &Fixture,
    item: &CatalogInstrument,
    cutoff: i64,
) -> (store::Record, Prepared, SourceProof) {
    pending_with_codec(pool, source, item, cutoff, false).await
}
async fn pending_with_codec(
    pool: &PgPool,
    source: &Fixture,
    item: &CatalogInstrument,
    cutoff: i64,
    compact: bool,
) -> (store::Record, Prepared, SourceProof) {
    let record = record(pool).await;
    let mut tx = pool.begin().await.unwrap();
    let snapshot = fixed::read_fence_in(&mut tx, "bybit/linear/TEST")
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    let admission = super::super::Admission::from_snapshot_at(
        snapshot,
        item.id,
        instrument(item),
        record.admission.bootstrap.emission_floor(),
        record.admission.reconstruction_cutoff,
    )
    .unwrap();
    let saved = store::load_state(pool, &record).await.unwrap().unwrap();
    let run = Run::restore(
        admission,
        saved,
        serde_json::from_value(record.progress.clone().unwrap()).unwrap(),
    )
    .unwrap();
    let result = if compact {
        run.prepare_compact(source, cutoff, "Native controller", None).await
    } else {
        run.prepare(source, cutoff, "Native controller", None).await
    };
    let Preparation::Page(prepared) = result.unwrap()
    else {
        panic!("expected a page");
    };
    let proof = prepared.revalidate(source, None).await.unwrap();
    (record, prepared, proof)
}
fn lost_ack(result: Result<(), sqlx::Error>) -> Result<(), sqlx::Error> {
    result?;
    Err(sqlx::Error::Protocol("fixture_lost_commit_ack".into()))
}

async fn owned_page(run: Run, detector: ResistanceShortDetector, source: &Fixture, cutoff: i64) -> (Prepared,ResistanceShortDetector) {
    let before=run.admission.verify(source,run.cursor,&run.read_token,cutoff,None).await.unwrap();
    let page=setups_replay::resistance_replay_page_owned(ResistanceReplayOptions{source,identity:&run.admission.identity,params:run.admission.params.clone(),bootstrap:run.admission.bootstrap,from_unix:run.admission.bootstrap.emission_floor().min(cutoff),to_unix:cutoff+1,observation_cutoff:cutoff,detector_limits:Default::default(),checkpoint:None,cancel:None},ResistanceReplayLimits{max_minutes:1000,source_page_bars:1000,max_setups:32,max_output_bytes:128*1024,source_timeout:Duration::from_secs(2)},detector,ResistanceReplayCursor{next_open_unix:run.cursor}).await.unwrap();
    let detector=page.checkpoint.into_detector();let next=detector.next_open_at();
    let after=run.admission.verify(source,next,&before,cutoff,None).await.unwrap();
    let state=state::PreparedState::capture_compact("admin".into(),run.admission.fence.instrument_key.clone(),state::Scope::Fixed{generation:run.admission.fence.generation},&detector).unwrap();
    let events=page.setups.iter().map(|setup|carrier::PreparedEvent::new(&carrier::Transition{state:state.identity(),instrument:&run.admission.instrument,from_open_unix:run.cursor,next_open_unix:next,observation_cutoff:cutoff,config_revision:None,fixed_fence:Some(run.admission.fence.clone()),external_name:"Native controller",recommendation:None},setup).unwrap()).collect();
    (Prepared{admission:run.admission,state,previous:run.head,from:run.cursor,to:next,cutoff,read_token:after,events,setups:page.setups,readiness:page.readiness,stop:page.stop},detector)
}

async fn resident_lost_ack(pool: &PgPool, source: &Fixture, item: &CatalogInstrument, run: Run, predecessor: store::Record, mut reference: ResistanceShortDetector, origin: i64) {
    let reads=source.0.lock().unwrap().reads.len();
    let detector=ResistanceShortDetector::from_checkpoint(&run.checkpoint,&run.admission.identity,run.admission.params.clone(),run.admission.bootstrap,Default::default()).unwrap();
    source.append(85);
    let mut expected=Vec::new();
    for minute in 80..85 {let input=serde_json::from_value(json!({"high":"100","low":"100","close":"100"})).unwrap();if let Some(setup)=reference.push(origin+minute*60,Some(input),origin+85*60).unwrap().setup {expected.push(setup);}}
    let (prepared,advanced)=owned_page(run,detector,source,origin+85*60).await;
    assert_eq!(expected.len(),1);assert_eq!(prepared.setups(),expected);assert_eq!(prepared.state.bytes(),reference.encode_compact_checkpoint().unwrap());
    let proof=prepared.revalidate(source,None).await.unwrap();let before=counts(pool).await;
    let mut tx=pool.begin().await.unwrap();let progress=prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
    assert!(store::save_in(&mut tx,"bybit/linear/TEST",&predecessor.stamp,&predecessor.admission,prepared.identity(),&json!(progress)).await.unwrap());
    assert!(matches!(lost_ack(tx.commit().await),Err(sqlx::Error::Protocol(_))));
    // Unknown acknowledgement never grants ownership of advanced RAM.
    drop(advanced);
    assert_eq!(prepared.reconcile(pool).await.unwrap(),state::Reconciliation::Successor(progress.head.clone()));
    let loaded=store::load(pool,"bybit/linear/TEST").await.unwrap().unwrap();
    assert_eq!(loaded.stamp.revision,predecessor.stamp.revision+1);assert_eq!(loaded.stamp.head,Some(progress.head.clone()));
    assert_eq!(loaded.admission,predecessor.admission);assert_eq!(loaded.progress,Some(json!(progress)));
    let mut tx=pool.begin().await.unwrap();let snapshot=fixed::read_fence_in(&mut tx,"bybit/linear/TEST").await.unwrap().unwrap();tx.commit().await.unwrap();
    assert_eq!(snapshot.fence,loaded.admission.fence);
    let saved=store::load_state(pool,&loaded).await.unwrap().unwrap();assert_eq!(saved.head,progress.head);assert_eq!(saved.payload,reference.encode_compact_checkpoint().unwrap());
    assert_eq!(counts(pool).await,(before.0,before.1,before.2+1,before.3+1,before.4+1));
    let mut tx=pool.begin().await.unwrap();assert!(prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().is_none());
    assert!(!store::save_in(&mut tx,"bybit/linear/TEST",&predecessor.stamp,&predecessor.admission,prepared.identity(),&json!(progress)).await.unwrap());tx.rollback().await.unwrap();
    let detector=ResistanceShortDetector::from_checkpoint(&saved.payload,&saved.identity.detector,saved.identity.params.clone(),saved.identity.bootstrap,Default::default()).unwrap();
    let admission=super::super::Admission::from_snapshot_at(snapshot,item.id,instrument(item),loaded.admission.bootstrap.emission_floor(),loaded.admission.reconstruction_cutoff).unwrap();
    let run=Run::restore(admission,saved,serde_json::from_value(loaded.progress.clone().unwrap()).unwrap()).unwrap();
    source.append(86);let input=serde_json::from_value(json!({"high":"100","low":"100","close":"100"})).unwrap();let expected=reference.push(origin+85*60,Some(input),origin+86*60).unwrap();assert!(expected.setup.is_none());
    let (next,resident)=owned_page(run,detector,source,origin+86*60).await;assert!(next.setups().is_empty());assert_eq!(next.state.bytes(),reference.encode_compact_checkpoint().unwrap());
    let proof=next.revalidate(source,None).await.unwrap();let mut tx=pool.begin().await.unwrap();let successor=next.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();assert!(store::save_in(&mut tx,"bybit/linear/TEST",&loaded.stamp,&loaded.admission,next.identity(),&json!(successor)).await.unwrap());tx.commit().await.unwrap();
    let accepted=next.into_run(successor.clone()).unwrap();assert_eq!(accepted.cursor(),resident.next_open_at());assert_eq!(resident.next_open_at(),reference.next_open_at());
    let final_record=store::load(pool,"bybit/linear/TEST").await.unwrap().unwrap();assert_eq!(final_record.stamp.head,Some(successor.head));assert_eq!(store::load_state(pool,&final_record).await.unwrap().unwrap().payload,reference.encode_compact_checkpoint().unwrap());
    assert_eq!(counts(pool).await,(before.0,before.1,before.2+1,before.3+1,before.4+1));assert_eq!(source.0.lock().unwrap().reads.len(),reads+2);
    eprintln!("RESIDENT_LOST_ACK emitted=1 push_delta=1 telegram_delta=1 discarded_advanced_ram=true exact_successor=true revision_delta=1 fence_checked=true stale_rejected=true next_page_cooldown=true paged_reads=2");
}

#[test]
fn warmup_rotation_does_not_reuse_two_residents_with_three_runnable_instruments() {
    assert_eq!(WORKERS, 2);
    let warmup = Ok(Step::Advanced {
        caught_up: false,
        head: state::Head {
            id: 1,
            identity_hash: String::new(),
            sequence: 1,
            next_open_unix: 60,
            checksum: String::new(),
        },
        emitted: 0,
        reconciled: false,
    });
    for (count, completion_order, expected_hits, expected_dispatches) in [
        (2, [0, 1, 0, 1], 24, [13, 13, 0]),
        (2, [1, 1, 0, 0], 24, [13, 13, 0]),
        (3, [0, 1, 0, 1], 0, [9, 9, 8]),
        (3, [1, 1, 0, 0], 0, [7, 7, 12]),
    ] {
        let mut schedule = Schedule::default();
        schedule
            .sync((1..=count).map(|id| item(id, &format!("TEST{id}"))).collect())
            .unwrap();
        let mut active: [i64; WORKERS] = std::array::from_fn(|_| schedule.take().unwrap().id);
        let mut dispatches = [0; 3];
        for id in active {
            dispatches[id as usize - 1] += 1;
        }
        let mut hits = 0;
        for slot in completion_order.into_iter().cycle().take(24) {
            let finished = active[slot];
            schedule.finish(finished, &warmup);
            // The other slot still owns its detector. With two total seats,
            // a miss must evict the just-finished detector before starting.
            let next = schedule.take().unwrap().id;
            assert_ne!(next, active[1 - slot]);
            hits += usize::from(next == finished);
            dispatches[next as usize - 1] += 1;
            active[slot] = next;
        }
        assert_eq!(hits, expected_hits, "instruments={count}, order={completion_order:?}");
        assert_eq!(dispatches, expected_dispatches, "instruments={count}, order={completion_order:?}");
    }
}

#[tokio::test]
async fn native_fixed_controller_durable_progress_fairness_restart_rollover_and_watermark() {
    let url = std::env::var("TEST_DATABASE_URL").expect("isolated TEST_DATABASE_URL required");
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    assert!(matches!(
        options.get_host(),
        "127.0.0.1" | "localhost" | "::1"
    ));
    let name = format!(
        "fixed_controller_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let test_pool = pool.clone();
    let result=std::panic::AssertUnwindSafe(async move {
        let pool=test_pool;
        let baseline=include_str!("../../../../../../db/migrations/0010_baseline.sql").lines()
            .filter(|line|!line.starts_with('\\') && !line.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        let instrument=item(1,"TEST");let origin=chrono::Utc::now().timestamp().div_euclid(900)*900-90*60;
        let source=Fixture::new(origin);let first=origin+45*60;
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        assert_eq!(step(&pool,&source,&instrument,first,None).await.unwrap(),Step::Disabled);
        assert_eq!(counts(&pool).await,(0,0,0,0,0));
        let legacy=json!({"cursor":123,"unchanged":"legacy-byte-contract"});
        setups_db::settings_set(&pool,"live-checkpoint:1",&legacy).await.unwrap();
        let params:ResistanceShortParams=serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":5,
            "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
            "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap();
        setups_db::settings_set(&pool,"algorithm:resistance_short",&json!({"enabled":true,"params":params})).await.unwrap();
        setups_db::settings_set(&pool,"notifications",&json!({"maxAgeSeconds":86400})).await.unwrap();
        let relay=setups_db::telegram::get_config(&pool).await.unwrap();setups_db::telegram::set_config(&pool,relay.revision,true,"https://relay.example").await.unwrap();
        assert!(matches!(step_with_ack(&pool,&source,&instrument,first,None,lost_ack).await.unwrap(),Step::Admitted {..}));
        let admitted=record(&pool).await;assert!(admitted.stamp.head.is_none());
        assert_eq!(admitted.admission.bootstrap.emission_floor(),first);assert_eq!(admitted.admission.reconstruction_cutoff,first);
        source.append(60);
        let lost=step_with_ack(&pool,&source,&instrument,origin+60*60,None,lost_ack).await.unwrap();
        let Step::Advanced {head,reconciled:true,..}=lost else{panic!("must prove exact lost-ACK successor");};
        let after=record(&pool).await;assert_eq!(after.stamp.head,Some(head.clone()));
        assert_eq!(store::load_state(&pool,&after).await.unwrap().unwrap().head,head);
        assert_eq!(after.admission.bootstrap.emission_floor(),first,"restart must not move initial floor to newer wall time");
        caught_up(&pool,&source,&instrument,origin+60*60).await;
        assert_eq!(source.0.lock().unwrap().reads[0].0,origin);
        let before=record(&pool).await;assert_eq!(before.stamp.head.as_ref().unwrap().next_open_unix,origin+60*60);
        assert_eq!(counts(&pool).await,(1,1,4,4,4));
        assert_eq!(step(&pool,&source,&instrument,origin+60*60,None).await.unwrap(),Step::Idle {head:before.stamp.head.clone()});
        assert_eq!(record(&pool).await.stamp,before.stamp);

        // Two independent slots, round-robin warm pages, no duplicate in-flight
        // ownership, and no checkpoint buffers in scheduling metadata.
        let mut schedule=Schedule::default();schedule.sync(vec![instrument.clone(),item(2,"OTHER")]).unwrap();
        for _ in 0..4 {
            assert_eq!(schedule.take().unwrap().id,1);assert_eq!(schedule.take().unwrap().id,2);assert!(schedule.take().is_none());
            let result=Ok(Step::Advanced {head:head.clone(),emitted:0,caught_up:false,reconciled:false});
            schedule.finish(1,&result);schedule.finish(2,&result);
        }
        schedule.sync(Vec::new()).unwrap();assert!(schedule.entries.is_empty() && schedule.queue.is_empty());
        assert_eq!(WORKERS,2);assert_eq!(super::super::super::IO_WORKERS,8,"legacy reservations unchanged");

        source.append(65);let (old_record,old_prepared,old_proof)=pending(&pool,&source,&instrument,origin+65*60).await;
        let mut tx=pool.begin().await.unwrap();let old_progress=old_prepared.persist_in(&mut tx,&old_proof,Default::default(),None).await.unwrap().unwrap();
        let old_value=serde_json::to_value(&old_progress).unwrap();
        assert!(store::save_in(&mut tx,"bybit/linear/TEST",&old_record.stamp,&old_record.admission,old_prepared.identity(),&old_value).await.unwrap());
        let stopping_pool=pool.clone();
        let mut stopping=tokio::spawn(async move {setups_db::settings_set(&stopping_pool,"live",&json!({"enabled":false})).await.unwrap();});
        assert!(tokio::time::timeout(Duration::from_millis(40),&mut stopping).await.is_err(),"Stop must serialize behind old admitted commit");
        tx.commit().await.unwrap();stopping.await.unwrap();
        assert_eq!(old_prepared.reconcile(&pool).await.unwrap(),state::Reconciliation::Successor(old_progress.head.clone()));
        assert_eq!(step(&pool,&source,&instrument,origin+65*60,None).await.unwrap(),Step::Disabled);
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        assert!(matches!(step(&pool,&source,&instrument,origin+65*60,None).await.unwrap(),Step::Admitted {..}));
        let restarted=record(&pool).await;
        assert_eq!(restarted.admission.bootstrap.emission_floor(),origin+66*60);
        assert_eq!(restarted.admission.reconstruction_cutoff,origin+65*60);
        assert_ne!(restarted.admission.fence,old_record.admission.fence);
        assert_eq!(counts(&pool).await,(0,0,5,5,5),"rollover frees only retired private state, never saved signals");
        let mut stale=pool.begin().await.unwrap();assert!(old_prepared.persist_in(&mut stale,&old_proof,Default::default(),None).await.unwrap().is_none());stale.rollback().await.unwrap();
        caught_up(&pool,&source,&instrument,origin+65*60).await;
        assert_eq!(counts(&pool).await,(1,1,5,5,5),"future publication floor must not block muted current-prefix warmup or republish same minute");
        source.append(70);caught_up(&pool,&source,&instrument,origin+70*60).await;
        assert_eq!(counts(&pool).await,(1,1,6,6,6),"first subsequent eligible close is emitted");

        let stable=record(&pool).await;source.0.lock().unwrap().unknown=true;
        assert!(matches!(step(&pool,&source,&instrument,origin+70*60,None).await,Err(Error::SourceUnknown)));
        assert_eq!(record(&pool).await.stamp,stable.stamp,"unknown is not proof of repair or permission to replace source");
        source.0.lock().unwrap().unknown=false;source.repair(Some(10));
        assert!(matches!(step(&pool,&source,&instrument,origin+70*60,None).await.unwrap(),Step::Admitted {..}));
        let gap=record(&pool).await;assert!(gap.admission.fence.source.generation>stable.admission.fence.source.generation);
        assert_eq!(gap.admission.bootstrap.emission_floor(),origin+71*60);
        caught_up(&pool,&source,&instrument,origin+70*60).await;assert_eq!(counts(&pool).await,(1,1,6,6,6));
        let gap=record(&pool).await;let saved=store::load_state(&pool,&gap).await.unwrap().unwrap();
        let mut native=ResistanceShortDetector::from_checkpoint(&saved.payload,&saved.identity.detector,saved.identity.params.clone(),saved.identity.bootstrap,Default::default()).unwrap();
        let input=serde_json::from_value(json!({"high":"100","low":"100","close":"100"})).unwrap();
        let output=native.push(origin+70*60,Some(input),origin+71*60).unwrap();
        assert_eq!(serde_json::to_value(output.features.readiness).unwrap()["status"],"historical_gap");assert!(output.setup.is_none());
        source.repair(None);
        assert!(matches!(step(&pool,&source,&instrument,origin+70*60,None).await.unwrap(),Step::Admitted {..}));
        let repaired=record(&pool).await;assert_eq!(repaired.admission.bootstrap.emission_floor(),origin+71*60);
        caught_up(&pool,&source,&instrument,origin+70*60).await;source.append(75);caught_up(&pool,&source,&instrument,origin+75*60).await;
        assert_eq!(counts(&pool).await,(1,1,7,7,7));
        let duplicate:bool=sqlx::query_scalar("select exists(select 1 from live_setups where algorithm_id='resistance_short' and adaptive_slot_id is null group by exchange_code,category,symbol,algorithm_version,open_time having count(*)>1)").fetch_one(&pool).await.unwrap();assert!(!duplicate);

        source.append(80);let (record,prepared,proof)=pending(&pool,&source,&instrument,origin+80*60).await;
        let before=counts(&pool).await;let mut tx=pool.begin().await.unwrap();
        let progress=prepared.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
        let wrong=store::Stamp {revision:record.stamp.revision+1,head:record.stamp.head.clone()};
        assert!(!store::save_in(&mut tx,"bybit/linear/TEST",&wrong,&record.admission,prepared.identity(),&serde_json::to_value(progress).unwrap()).await.unwrap());
        tx.rollback().await.unwrap();assert_eq!(counts(&pool).await,before,"controller/ref CAS failure rolls back checkpoint and both queues");
        let cancelled=CancelToken::new();cancelled.cancel();
        assert!(matches!(step(&pool,&source,&instrument,origin+80*60,Some(&cancelled)).await,Err(Error::Cancelled)));
        // The real controller store owns progress and the state reference. This
        // opt-in transition must commit both queues with that same successor.
        let predecessor=store::load_state(&pool,&record).await.unwrap().unwrap();
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&predecessor.payload).unwrap()["format_version"],1);
        let lz4 = std::env::var_os("FIXED_TIMING_LZ4").is_some();
        if lz4 {
            let method: Option<String> = sqlx::query_scalar("select pg_column_compression(payload) from resistance_live_states where id=$1")
                .bind(predecessor.head.id).fetch_one(&pool).await.unwrap();
            assert_eq!(method.as_deref(), Some("pglz"));
            sqlx::query("alter table resistance_live_states alter column payload set compression lz4")
                .execute(&pool).await.unwrap();
        }
        let mut reference=ResistanceShortDetector::from_checkpoint(&predecessor.payload,&predecessor.identity.detector,predecessor.identity.params.clone(),predecessor.identity.bootstrap,Default::default()).unwrap();
        let mut expected=Vec::new();
        for minute in 75..80 {
            let input=serde_json::from_value(json!({"high":"100","low":"100","close":"100"})).unwrap();
            if let Some(setup)=reference.push(origin+minute*60,Some(input),origin+80*60).unwrap().setup {expected.push(setup);}
        }
        assert_eq!(expected.len(),1,"short deterministic fixture must exercise nonempty publication");
        let (compact_record,compact,proof)=pending_with_codec(&pool,&source,&instrument,origin+80*60,true).await;
        assert_eq!(compact_record.stamp,record.stamp);
        assert_eq!(compact.setups(),expected);
        let before=counts(&pool).await;
        let mut tx=pool.begin().await.unwrap();
        let tentative=compact.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
        assert!(store::save_in(&mut tx,"bybit/linear/TEST",&compact_record.stamp,&compact_record.admission,compact.identity(),&serde_json::to_value(&tentative).unwrap()).await.unwrap());
        let transactional:(i64,i64,i64)=sqlx::query_as("select (select count(*) from live_setups where algorithm_id='resistance_short' and adaptive_slot_id is null),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
            .fetch_one(&mut *tx).await.unwrap();
        assert_eq!(transactional,(before.2+1,before.3+1,before.4+1));
        tx.rollback().await.unwrap();
        assert_eq!(counts(&pool).await,before,"rollback has zero setup/outbox/state/reference delta");
        let rolled_back=store::load(&pool,"bybit/linear/TEST").await.unwrap().unwrap();
        assert_eq!(rolled_back.stamp,compact_record.stamp);assert_eq!(rolled_back.progress,compact_record.progress);
        let unchanged=store::load_state(&pool,&rolled_back).await.unwrap().unwrap();
        assert_eq!(unchanged.head,predecessor.head);assert_eq!(unchanged.payload,predecessor.payload);
        let proof=compact.revalidate(&source,None).await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        let committed=compact.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().unwrap();
        assert!(store::save_in(&mut tx,"bybit/linear/TEST",&compact_record.stamp,&compact_record.admission,compact.identity(),&serde_json::to_value(&committed).unwrap()).await.unwrap());
        tx.commit().await.unwrap();
        assert_eq!(committed.head.id,predecessor.head.id);assert_eq!(committed.head.sequence,predecessor.head.sequence+1);
        assert_eq!(committed.head.next_open_unix,origin+80*60);
        assert_eq!(counts(&pool).await,(before.0,before.1,before.2+1,before.3+1,before.4+1));
        let loaded=store::load(&pool,"bybit/linear/TEST").await.unwrap().unwrap();
        assert_eq!(loaded.stamp.head,Some(committed.head.clone()));assert_eq!(loaded.progress,Some(serde_json::to_value(&committed).unwrap()));
        let saved=store::load_state(&pool,&loaded).await.unwrap().unwrap();
        assert_eq!(saved.head,committed.head);assert_eq!(saved.identity,predecessor.identity);
        assert_eq!(saved.payload,reference.encode_compact_checkpoint().unwrap());
        assert_eq!(&saved.payload[..8],b"RSDETCHK");assert_eq!(u16::from_le_bytes(saved.payload[8..10].try_into().unwrap()),2);
        if lz4 {
            let method: Option<String> = sqlx::query_scalar("select pg_column_compression(payload) from resistance_live_states where id=$1")
                .bind(saved.head.id).fetch_one(&pool).await.unwrap();
            assert_eq!(method.as_deref(), Some("lz4"));
            eprintln!("FIXED_COMPACT_TOAST_TRANSITION pglz->lz4 same_row=true");
        }
        let mut tx=pool.begin().await.unwrap();let snapshot=fixed::read_fence_in(&mut tx,"bybit/linear/TEST").await.unwrap().unwrap();tx.commit().await.unwrap();
        let admission=super::super::Admission::from_snapshot_at(snapshot,instrument.id,super::instrument(&instrument),loaded.admission.bootstrap.emission_floor(),loaded.admission.reconstruction_cutoff).unwrap();
        let restored=Run::restore(admission,saved,serde_json::from_value(loaded.progress.clone().unwrap()).unwrap()).unwrap();
        assert_eq!(restored.cursor(),reference.next_open_at());
        let mut tx=pool.begin().await.unwrap();assert!(compact.persist_in(&mut tx,&proof,Default::default(),None).await.unwrap().is_none());
        assert!(!store::save_in(&mut tx,"bybit/linear/TEST",&compact_record.stamp,&compact_record.admission,compact.identity(),&serde_json::to_value(&committed).unwrap()).await.unwrap());
        tx.rollback().await.unwrap();
        assert_eq!(counts(&pool).await,(before.0,before.1,before.2+1,before.3+1,before.4+1));
        assert_eq!(store::load(&pool,"bybit/linear/TEST").await.unwrap().unwrap().stamp,loaded.stamp);
        eprintln!("FIXED_COMPACT_CONTROLLER_ATOMIC format=1->2 same_row=true sequence={}->{} cursor={} emitted=1 push_delta=1 telegram_delta=1 rollback_zero_delta=true stale_state_and_progress_fenced=true",predecessor.head.sequence,committed.head.sequence,committed.head.next_open_unix);
        if std::env::var_os("FIXED_RESIDENT_LOST_ACK").is_some() {resident_lost_ack(&pool,&source,&instrument,restored,loaded,reference,origin).await;}
        assert_eq!(setups_db::settings_get(&pool,"live-checkpoint:1").await.unwrap(),Some(legacy));
        assert!(source.0.lock().unwrap().reads.len()<128);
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
