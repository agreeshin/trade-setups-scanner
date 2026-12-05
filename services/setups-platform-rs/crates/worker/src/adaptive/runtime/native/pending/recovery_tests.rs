use super::*;

fn rss() -> Value {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let value = |name: &str| {
        status
            .lines()
            .find(|line| line.starts_with(name))
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    json!({"rss_kib":value("VmRSS:"),"high_water_kib":value("VmHWM:")})
}
fn no_credit(owner: &AdaptiveLiveRuntime, stamp: u64) {
    let warmup = owner.warmup.as_ref().unwrap();
    let native = warmup.native.as_ref().unwrap();
    assert!(native.credited.is_empty());
    assert!(native.confirmed_dispositions.is_empty());
    assert_eq!(native.credited_pages, 0);
    assert!(native.fixture.last_ack.is_none());
    assert_eq!(warmup.supervisor.permit().fixture_progress_stamp(), stamp);
}

#[tokio::test]
async fn native_readiness_recovery_empty_ram_real_md_pg_waiting_and_zero_credit() {
    let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
        .expect("explicit private TEST_DATABASE_URL required")
        .parse()
        .unwrap();
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "native_readiness_{}_{:x}_test",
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
            .filter(|s|!s.starts_with('\\')&&!s.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        continuous::configure(&pool,"admin","resistance_short",&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
        continuous::profiles::set_permission(&pool,"admin","resistance_short",true).await.unwrap();setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let slot:i64=sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();
        let base=(chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;let frontier=base+3600;
        let accepted=accepted(&pool,slot,"OTHER",false,base).await;
        md=Some(MdFixture::with_waiting(base,true).await);let md=md.as_ref().unwrap();let catalog=md.client.instruments().await.unwrap();let stopped=AtomicBool::new(false);
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier,&stopped).await.unwrap();
        let lease=owner.warmup.as_ref().unwrap().lease.clone();let permit=owner.warmup.as_ref().unwrap().supervisor.permit().clone();let stamp=permit.fixture_progress_stamp();
        let original=claim_snapshot(&pool,lease.generation_id).await;
        let fixture=&mut owner.warmup.as_mut().unwrap().native.as_mut().unwrap().fixture;
        fixture.discard_next_commit_reply=true;fixture.discard_owner_acks=true;
        round(&mut owner,&pool,md,&catalog,frontier).await;
        let native=owner.warmup.as_ref().unwrap().native.as_ref().unwrap();
        assert_eq!(native.fixture.discarded_owner_acks,2);assert_eq!(native.fixture.discarded_commit_replies,1);
        no_credit(&owner,stamp);
        // Lose only request-local native metadata. Same actual paid claim and
        // supervisor survive; no restart/readmission grant is manufactured.
        let native=owner.warmup.as_mut().unwrap().native.take().unwrap();
        let mut fresh=Pending::new(native.scope.into_iter()).unwrap();fresh.promotion_fixture=native.promotion_fixture;
        owner.warmup.as_mut().unwrap().native=Some(fresh);
        let ready=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap();
        let waiting=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/OTHER").await.unwrap().unwrap();
        let ready_before=state::load_head(&pool,&ready.head).await.unwrap();let waiting_before=state::load_head(&pool,&waiting.head).await.unwrap();
        let page_calls=md.pages.load(Ordering::SeqCst);assert_eq!(page_calls,2);
        md.invalid_guard.store(true,Ordering::SeqCst);
        assert!(owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,frontier,&stopped).await.is_err());
        md.invalid_guard.store(false,Ordering::SeqCst);no_credit(&owner,stamp);
        let rss_before=rss();let begun=Instant::now();
        for _ in 0..3 {
            assert_eq!(super::super::super::promotion::fixture_barrier_counts(owner.warmup.as_ref().unwrap(),&pool,&md.client,&catalog,frontier,&stopped).await,
                (2,2,1,1,0),"restore must distinguish real Ready TEST from real Waiting OTHER at equal cursor");
            no_credit(&owner,stamp);assert_eq!(claim_snapshot(&pool,lease.generation_id).await,original);
        }
        println!("READINESS_RECOVERY_RESOURCE {}",json!({"case":"two_real_bodies_three_complete_barriers_debug","iterations":3,"body_bytes":[ready_before.payload.len(),waiting_before.payload.len()],"elapsed_ms":begun.elapsed().as_millis(),"before":rss_before,"after":rss(),"note":"representative process RSS observation, not retained heap or large-scope capacity proof"}));
        assert_eq!(md.pages.load(Ordering::SeqCst),page_calls,"recovery performs no page/replay input reads");
        assert_eq!(state::load_head(&pool,&ready.head).await.unwrap().payload,ready_before.payload);
        assert_eq!(state::load_head(&pool,&waiting.head).await.unwrap().payload,waiting_before.payload);
        owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,frontier,&stopped).await.unwrap();
        assert!(owner.warmup.is_none());assert!(!permit.current());assert_eq!(permit.fixture_progress_stamp(),stamp);
        let active=native_store::slot_projections(&pool,"admin").await.unwrap().active.remove(0);
        assert_eq!(active.slot.generation_id,accepted.generation_id);
        assert_eq!(active.slot.live_readiness.iter().find(|r|r.instrument_key=="bybit/linear/TEST").unwrap().status,"ready");
        let other=active.slot.live_readiness.iter().find(|r|r.instrument_key=="bybit/linear/OTHER").unwrap();
        assert_eq!(other.status,"waiting");assert_eq!(other.reason.as_deref(),Some("native_quality_not_ready"));
        assert_eq!(state::load_head(&pool,&ready.head).await.unwrap().payload,ready_before.payload);
        assert_eq!(state::load_head(&pool,&waiting.head).await.unwrap().payload,waiting_before.payload);
        assert_eq!(md.pages.load(Ordering::SeqCst),page_calls);
    }).catch_unwind().await;
    let cleanup = owner.shutdown_warmup(&pool).await;
    if cleanup.is_err() {
        let _ = owner.discard_warmup("readiness_fixture_cleanup").await;
    }
    let closed = if let Some(md) = md.as_mut() {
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
    cleanup.unwrap();
    assert!(closed);
}
