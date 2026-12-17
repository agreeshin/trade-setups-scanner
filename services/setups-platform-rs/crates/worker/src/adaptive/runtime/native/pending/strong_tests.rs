//! Each strong-reread case owns a disposable DB, actual paid owner and HTTP MD.
use super::*;

macro_rules! case {
    ($name:ident) => {
        #[tokio::test]
        async fn $name() {
            Box::pin(fixture(stringify!($name))).await;
        }
    };
}
case!(strong_v2_lost_reply_exact);
case!(strong_v2_legitimate_advanced);
case!(strong_v2_predecessor_current);
case!(strong_v2_other_generation);
case!(strong_v2_other_paid_token);
case!(strong_v2_other_attempt);
case!(strong_v2_initializer_mutation);
case!(strong_v2_source_correction);
case!(strong_v2_epoch_control_mutation);
case!(strong_v2_paid_expiry_predecessor);
case!(strong_v2_consumed_paid_successor);
case!(strong_v2_duplicate_intent);
case!(strong_v2_v1_no_identity);
case!(strong_v2_torn_read);
case!(strong_v2_waiting_gap);
case!(strong_v2_transaction_rollback_identity);
case!(strong_v2_identity_conflict);
case!(strong_runtime_lost_reply_exact);
case!(strong_runtime_lost_reply_advanced);
case!(strong_runtime_lost_reply_advanced_after_renewal_rejected);
case!(strong_runtime_predecessor_no_second_attempt);
case!(strong_runtime_conflict_no_second_attempt);
case!(strong_runtime_source_race_held);
case!(strong_runtime_lost_after_stop);
case!(strong_runtime_cancel_cleanup);

#[tokio::test]
#[ignore = "requires disposable local TEST_DATABASE_URL with CREATEDB"]
async fn short_active_sweep_probe() {
    Box::pin(fixture("active_sweep")).await;
}

#[tokio::test]
#[ignore = "requires disposable local TEST_DATABASE_URL with CREATEDB"]
async fn short_active_without_extra_workers() {
    Box::pin(fixture("active_serial")).await;
}

#[tokio::test]
#[ignore = "run alone with disposable TEST_DATABASE_URL and two CPUs"]
async fn short_active_during_search() {
    Box::pin(fixture("active_search")).await;
}

#[path = "strong_tests/search_probe.rs"]
mod search_probe;

struct TimedSource<'a> {
    market: engine::MarketSource<'a>,
    elapsed: std::sync::Mutex<[std::time::Duration; 2]>,
}

impl OhlcSource for TimedSource<'_> {
    async fn read(&self, query: &OhlcSourceQuery) -> Result<setups_replay::OhlcPage, String> {
        let start = std::time::Instant::now();
        let page = self.market.read(query).await;
        self.elapsed.lock().unwrap()[0] += start.elapsed();
        page
    }
}

impl VerifiedSource for TimedSource<'_> {
    async fn observe(&self, query: &TailReadGuardQuery, cutoff: i64) -> Result<engine::Observation, engine::Error> {
        let start = std::time::Instant::now();
        let observation = self.market.observe(query, cutoff).await;
        self.elapsed.lock().unwrap()[1] += start.elapsed();
        observation
    }
}

// Measure the same stages as Active::tick, excluding the outer scan delay and catalog refresh.
async fn sweep(pool: &PgPool, md: &MdFixture, generation: i64, base: i64) {
    use std::time::{Duration, Instant};
    let catalog = md.client.instruments().await.unwrap();
    let mut active = super::super::super::Active::default();
    let stopped = AtomicBool::new(false);
    for minute in 61..=64 {
        md.source.append(minute);
        md.waiting_source.append(minute);
        let target = base + minute * 60;
        let mut keys = std::collections::BTreeSet::new();
        let mut timings = [Duration::ZERO; 7];
        let start = Instant::now();
        for _ in 0..2 {
            let t = Instant::now();
            let mut slots = native_store::slot_projections(pool,"admin").await.unwrap().active;
            timings[0] += t.elapsed();
            assert_eq!(slots.len(), 1);
            let key = active.choose(&slots).unwrap();
            assert_eq!(key.generation, generation);
            assert!(keys.insert(key.instrument.clone()));
            let profile = engine::Profile::parse(slots.remove(0).slot).unwrap();
            let item = catalog.iter().find(|i| format!("{}/{}/{}",i.exchange,i.category,i.symbol)==key.instrument).unwrap();
            let instrument = setups_db::continuous::outbox::resistance::Instrument {
                exchange:item.exchange.clone(), category:item.category.clone(), symbol:item.symbol.clone(),
            };
            let t = Instant::now();
            let progress = native_store::load_progress(pool,generation,&key.instrument).await.unwrap().unwrap();
            let saved = setups_db::resistance_live::load_head(pool,&progress.head).await.unwrap();
            timings[1] += t.elapsed();
            assert_eq!(progress.head.next_open_unix, target-60);
            assert_eq!(progress.instrument_id, item.id);
            let source = TimedSource { market:engine::MarketSource { client:&md.client, instrument_id:item.id }, elapsed:Default::default() };
            let t = Instant::now();
            let run = engine::Run::restore(profile,instrument,progress,saved).unwrap();
            timings[4] += t.elapsed();
            let t = Instant::now();
            let prepared = run.prepare(&source,target,None).await.unwrap();
            let proof = prepared.revalidate(&source,None).await.unwrap();
            let [pages, guards] = *source.elapsed.lock().unwrap();
            timings[2] += pages;
            timings[3] += guards;
            timings[5] += t.elapsed()-pages-guards;
            let t = Instant::now();
            let result = super::super::super::commit(pool,&prepared,&proof,&stopped).await.unwrap();
            timings[6] += t.elapsed();
            assert!(matches!(result, super::super::super::Outcome::Committed {next_open_unix,..} if next_open_unix==target));
        }
        eprintln!("SHORT_SWEEP minute={minute} total_us={} projection/load/pages/guards/restore/prepare/commit_us={:?}",start.elapsed().as_micros(),timings.map(|d| d.as_micros()));
        for key in keys {
            assert_eq!(native_store::load_progress(pool,generation,&key).await.unwrap().unwrap().head.next_open_unix,target);
        }
    }
}

async fn fixture(case: &str) {
    let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
        .expect("explicit private TEST_DATABASE_URL required")
        .parse()
        .unwrap();
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap().ends_with("_test"));
    let name = format!(
        "strong_{}_{:x}_test",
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
    let result = std::panic::AssertUnwindSafe(async {
        let baseline = include_str!("../../../../../../db/migrations/0010_baseline.sql")
            .lines().filter(|s| !s.starts_with('\\') && !s.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        continuous::configure(&pool,"admin","resistance_short",&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
        let permission = continuous::profiles::set_permission(&pool,"admin","resistance_short",true).await.unwrap();
        assert!(matches!(permission, continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
        // Model a previously admitted profile in the disposable database only.
        let changed = sqlx::query("update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id='resistance_short' and not enabled")
            .execute(&pool).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let slot: i64 = sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();
        let base = (chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;
        let f = base+3600;
        let old = accepted(&pool,slot,"OTHER",false,base).await;
        md = Some(MdFixture::with_shape(base,true,false).await);
        let md = md.as_ref().unwrap();
        let catalog = md.client.instruments().await.unwrap();
        let stopped = AtomicBool::new(false);
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],f,&stopped).await.unwrap();
        round(&mut owner,&pool,md,&catalog,f).await;
        owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,f,&stopped).await.unwrap();
        assert!(owner.warmup.is_none());
        let active = native_store::slot_projections(&pool,"admin").await.unwrap().active.remove(0).slot;
        assert_eq!(active.generation_id,old.generation_id);
        assert!(active.live_readiness.iter().all(|r| r.status=="ready"));
        sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1").bind(slot)
            .bind(json!({"version":1,"epochRevision":1,"admissionCloseUnix":f,"publicationFloorCloseUnix":f})).execute(&pool).await.unwrap();
        super::recovery_tests::referenced_tests::fixture_markers(&pool,old.generation_id).await;
        if matches!(case, "active_sweep" | "active_serial" | "active_search") {
            let minute = if case == "active_sweep" {
                Box::pin(sweep(&pool, md, old.generation_id, base)).await;
                65
            } else {
                owner.try_extra = Some(|_, _| None);
                61
            };
            assert_eq!(active.live_readiness.len(), 2);
            md.source.append(minute);
            md.waiting_source.append(minute);
            let target = base + minute * 60;
            let search = if case == "active_search" {
                owner.try_extra = Some(|n, bytes| setups_api::resources::ComputeBudget::process().try_live_extra(n, bytes));
                Some(search_probe::start().await)
            } else { None };
            let start = std::time::Instant::now();
            let mut first = start;
            for turn in 1..=2 {
                let delay = owner.tick_with_delay(&pool, &pool, &md.client, &stopped, target + 5).await.unwrap();
                eprintln!("SHORT_SCAN turn={turn} elapsed_us={} requested_delay_ms={}",
                    start.elapsed().as_micros(), delay.as_millis());
                if turn == 1 {
                    assert!(delay.is_zero());
                    if case != "active_sweep" {
                        let mut cursors = Vec::new();
                        for ready in &active.live_readiness {
                            let progress = native_store::load_progress(&pool, old.generation_id, &ready.instrument_key).await.unwrap().unwrap();
                            cursors.push(progress.head.next_open_unix);
                        }
                        cursors.sort_unstable();
                        assert_eq!(cursors, [target - 60, target]);
                        first = std::time::Instant::now();
                    }
                    tokio::time::sleep(delay).await;
                } else { assert_eq!(delay, SCAN_DELAY); }
            }
            let second = std::time::Instant::now();
            if let Some(search) = search {
                let checkpoints = search.await.unwrap();
                let during = checkpoints.iter().filter(|(n, t)| *n < 128 && first < *t && *t < second).count();
                eprintln!("SHORT_SEARCH checkpoints_between_cursors={during}");
                assert!(during > 0);
            }
            for ready in &active.live_readiness {
                let progress = native_store::load_progress(&pool, old.generation_id, &ready.instrument_key).await.unwrap().unwrap();
                assert_eq!(progress.head.next_open_unix, target);
            }
            assert_eq!(owner.tick_with_delay(&pool, &pool, &md.client, &stopped, target + 5).await.unwrap(), SCAN_DELAY);
            return;
        }
        let candidate = accepted(&pool,slot,"NEW",false,base).await;
        md.catalog_fault.store(5,Ordering::SeqCst);
        let catalog = md.client.instruments().await.unwrap();
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],f,&stopped).await.unwrap();
        round(&mut owner,&pool,md,&catalog,f).await;
        let lease = owner.warmup.as_ref().unwrap().lease.clone();
        assert_eq!(lease.generation_id,candidate.generation_id);
        super::recovery_tests::referenced_tests::fixture_markers(&pool,candidate.generation_id).await;
        assert!(live::report_warmup(&pool,&lease,"ready",Some(f),None).await.unwrap());
        let permit = owner.warmup.as_ref().unwrap().supervisor.permit().clone();
        if case.starts_with("strong_runtime_") {
            assert_eq!(owner.warmup.as_ref().unwrap().pending.expected_active_generation_id,Some(old.generation_id),"real native owner must pin incumbent");
            let fixture=owner.warmup.as_ref().unwrap().native.as_ref().unwrap().promotion_fixture.clone();
            if case.ends_with("cancel_cleanup") {
                owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,f,&stopped).await.unwrap();
                assert!(owner.warmup.as_ref().unwrap().native.as_ref().unwrap().hot_preparation.is_some());
                assert_eq!(fixture.attempts.load(Ordering::SeqCst),0);
                assert!(native_store::pending_lease_current(&pool,&lease).await.unwrap());
                assert!(owner.shutdown_warmup(&pool).await.unwrap());
                assert!(owner.warmup.is_none(),"owner teardown must drop retained proof metadata");
                assert!(!permit.current());
                assert!(!native_store::pending_lease_current(&pool,&lease).await.unwrap());
                assert_eq!(fixture.attempts.load(Ordering::SeqCst),0);
                let active: Option<i64> = sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1")
                    .bind(slot).fetch_one(&pool).await.unwrap();
                assert_eq!(active,Some(old.generation_id));
                return;
            }
            fixture.discard_successful_reply.store(true,Ordering::SeqCst);
            let rollback=case.contains("predecessor")||case.contains("conflict");
            let mut trigger=None;
            if rollback {
                let mut connection=pool.acquire().await.unwrap();
                sqlx::raw_sql("create function pg_temp.strong_runtime_fault() returns trigger language plpgsql as $$begin raise exception 'actual runtime rollback after identity' using errcode='23514';end$$;create trigger strong_runtime_fault after insert on adaptive_native_hot_commit_identity for each row execute function pg_temp.strong_runtime_fault();").execute(&mut *connection).await.unwrap();
                trigger=Some(connection);
            }
            let wait_for_renewal = case == "strong_runtime_lost_reply_advanced_after_renewal_rejected";
            if case.contains("advanced") {
                let permit = permit.clone();
                let source=md.source.clone();let waiting=md.waiting_source.clone();let pool=pool.clone();let client=md.client.clone();let catalog=catalog.clone();
                *fixture.after_hot_attempt.lock().unwrap()=Some(Box::pin(async move {
                    source.append(62);waiting.append(62);
                    let mut active=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
                    for _ in 0..4 {active.native_active_tick(&pool,&pool,&client,None,Some(&catalog),f+120,&AtomicBool::new(false)).await.unwrap();}
                    if wait_for_renewal {
                        // The COMMIT consumed the paid lane. Let the real heartbeat
                        // observe that before the first strong-reread snapshot.
                        tokio::time::timeout(std::time::Duration::from_secs(15), async {
                            while permit.current() {
                                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                            }
                        }).await.expect("heartbeat did not observe the consumed lease");
                        assert!(matches!(permit.check(), Err(crate::WorkerError::WarmupControl(
                            crate::adaptive::WarmupControlOutcome::RenewalRejected
                        ))));
                    }
                }));
            } else if case.contains("source_race") {
                let source=md.source.clone();
                *fixture.after_hot_attempt.lock().unwrap()=Some(Box::pin(async move {source.repair_prefix();}));
            } else if case.contains("conflict") {
                let pool=pool.clone();
                *fixture.after_hot_attempt.lock().unwrap()=Some(Box::pin(async move {
                    sqlx::query("update adaptive_live_checkpoints set state=jsonb_set(state,'{nextOpenUnix}',to_jsonb($2::bigint)) where slot_id=$1").bind(slot).bind(f+60).execute(&pool).await.unwrap();
                }));
            } else if case.contains("lost_after_stop") {
                let pool=pool.clone();let generation=lease.generation_id;let revision=lease.config_revision;
                *fixture.after_hot_attempt.lock().unwrap()=Some(Box::pin(async move {
                    let command=continuous::profiles::ProfileCommand {expected_revision:revision,expected_generation_id:generation,request_id:"strong-runtime-real-stop-0001".into()};
                    assert!(matches!(continuous::profiles::command(&pool,"admin",slot,false,&command).await.unwrap(),continuous::profiles::CommandOutcome::Applied(_)));
                }));
            }
            let original_paid=claim_snapshot(&pool,lease.generation_id).await;
            for tick in 0..16 {
                if fixture.attempts.load(Ordering::SeqCst)>0 {break;}
                // Caller time advances; the preparation ledger must retain its
                // original W rather than silently replacing the fixed cut.
                owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,if tick==0 {f}else{f+60},&stopped).await.unwrap();
                if fixture.attempts.load(Ordering::SeqCst)==0 {assert_eq!(claim_snapshot(&pool,lease.generation_id).await,original_paid);}
            }
            assert_eq!(fixture.attempts.load(Ordering::SeqCst),1,"actual native_promotion_tick must use the hot writer; preparation_timeout={}",fixture.hot_preparation_timeout.load(Ordering::SeqCst));
            assert_eq!(fixture.rereads.load(Ordering::SeqCst),1,"lost response must reach actual strong reconciler");
            use setups_db::continuous::live::native_hot::commit_identity::Reconciled;
            let observed=*fixture.hot_reconciled.lock().unwrap();
            let expected=match case {
                "strong_runtime_lost_reply_exact"=>Some(Reconciled::ExactSuccessor),
                "strong_runtime_lost_reply_advanced"=>Some(Reconciled::AdvancedSuccessor),
                "strong_runtime_lost_reply_advanced_after_renewal_rejected"=>Some(Reconciled::Lost),
                "strong_runtime_predecessor_no_second_attempt"=>Some(Reconciled::PredecessorCurrent),
                "strong_runtime_conflict_no_second_attempt"=>Some(Reconciled::Conflict),
                "strong_runtime_lost_after_stop"=>Some(Reconciled::Lost),
                _=>None,
            };
            let hot_error=fixture.hot_error.lock().unwrap().clone();
            assert_eq!(observed,expected,"{case}: hot_error={hot_error:?}, committed={}",fixture.committed.load(Ordering::SeqCst));
            if case.contains("source_race") {assert_eq!(hot_error.as_deref(),Some("source_changed"));}
            assert_eq!(owner.warmup.is_some(),rollback||case.contains("source_race"));
            let paid=claim_snapshot(&pool,lease.generation_id).await;
            owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,f,&stopped).await.unwrap();
            assert_eq!(fixture.attempts.load(Ordering::SeqCst),1,"next tick must not repeat COMMIT");
            assert_eq!(claim_snapshot(&pool,lease.generation_id).await,paid,"no additional paid credit, attempt, deadline or token");
            if wait_for_renewal {
                assert_eq!(fixture.committed.load(Ordering::SeqCst), 1);
                assert!(hot_error.is_none());
                let active = native_store::slot_projections(&pool,"admin").await.unwrap().active.remove(0).slot;
                assert_eq!(active.generation_id, lease.generation_id);
                assert_eq!(active.live_readiness.len(), 2);
                for ready in &active.live_readiness {
                    let progress = native_store::load_progress(&pool, lease.generation_id, &ready.instrument_key).await.unwrap().unwrap();
                    assert_eq!(progress.head.next_open_unix, f+120);
                }
            }
            if let Some(mut connection)=trigger.take() {sqlx::raw_sql("drop trigger strong_runtime_fault on adaptive_native_hot_commit_identity;drop function pg_temp.strong_runtime_fault();").execute(&mut *connection).await.unwrap();}
            return;
        }
        let delay = md.guard_delay_ms.clone();
        let calls = md.guards.clone();
        let source = md.source.clone();
        let waiting_source = md.waiting_source.clone();
        let advance = async || {
            source.append(62); waiting_source.append(62);
            for _ in 0..4 {
                owner.native_active_tick(&pool,&pool,&md.client,None,Some(&catalog),f+120,&stopped).await.unwrap();
            }
        };
        Box::pin(super::super::super::promotion::strong_tests::exercise(
            &pool,&md.client,&lease,&active,f,||permit.current(),case,
            &md.source,delay,calls,advance,
        )).await;
        assert!(!continuous::profiles::native_activation::AUTHORITY_CUT_READY);
    }).catch_unwind().await;
    let _ = owner.shutdown_warmup(&pool).await;
    if let Some(md) = md.as_mut() {
        assert!(md.close().await);
    }
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
