//! Actual private fixtures only. Epoch markers are setup, not an admission API.
use super::*;
use setups_db::continuous::live::resistance::scoped_absence::Side;

pub(super) async fn adapters(
    owner: &mut AdaptiveLiveRuntime,
    pool: &PgPool,
    md: &MdFixture,
    catalog: &[CatalogInstrument],
    base: i64,
    birth: &continuous::ActiveAdaptiveSlot,
    ready: &native_store::Progress,
    waiting: &native_store::Progress,
) {
    let f = ready.head.next_open_unix;
    let slot = birth.slot_id;
    sqlx::query("update adaptive_profiles set control_revision=2,native_activation=$2 where id=$1").bind(slot).bind(json!({"version":1,"epochRevision":1,"admissionCloseUnix":f,"publicationFloorCloseUnix":f})).execute(pool).await.unwrap();
    super::recovery_tests::referenced_tests::fixture_markers(pool, birth.generation_id).await;
    let mut current = birth.clone();
    current.config_revision = 2;
    let source = engine::MarketSource {
        client: &md.client,
        instrument_id: 1,
    };
    Box::pin(
        engine::referenced::tests::exercise_active_original_identity(
            pool,
            &current,
            birth,
            1,
            ready,
            "TEST",
            &source,
            &md.invalid_guard,
        ),
    )
    .await;
    let source = engine::MarketSource {
        client: &md.client,
        instrument_id: 2,
    };
    let next = Box::pin(engine::referenced::tests::exercise_actual_cut_step(
        pool,
        &current,
        &engine::referenced::MutedAuthority::IncumbentWaiting(&current),
        1,
        waiting,
        "OTHER",
        &source,
        f + 120,
    ))
    .await;
    assert!(
        next.head.next_open_unix > waiting.head.next_open_unix
            && next.head.next_open_unix <= f + 120
    );
    let candidate = accepted(pool, slot, "MISSING", false, base).await;
    owner
        .refresh_warmup(
            pool,
            pool,
            vec![],
            None,
            catalog,
            &[],
            &[],
            f,
            &AtomicBool::new(false),
        )
        .await
        .unwrap();
    let lease = owner.warmup.as_ref().unwrap().lease.clone();
    assert_eq!(lease.generation_id, candidate.generation_id);
    let permit = owner.warmup.as_ref().unwrap().supervisor.permit().clone();
    let before = super::custody_tests::protected(pool, slot).await;
    use engine::catalog_waiting::{self as c, Read, Unavailable};
    let Read::NotListed(fact) = c::assess(
        pool,
        &md.client,
        &lease,
        &current,
        1,
        "bybit/linear/MISSING",
        Side::Candidate,
        f,
        None,
        || permit.current(),
    )
    .await
    .unwrap() else {
        panic!("actual declared candidate absence/catalog must be available")
    };
    assert_eq!(fact.reason(), "not_listed");
    assert_eq!(fact.catalog_rows(), 2);
    assert!(matches!(
        c::revalidate(pool, &md.client, &lease, &current, 1, &fact, None, || {
            permit.current()
        })
        .await
        .unwrap(),
        Read::NotListed(_)
    ));
    assert!(matches!(
        c::assess(
            pool,
            &md.client,
            &lease,
            &current,
            1,
            "bybit/linear/MISSING",
            Side::Incumbent,
            f,
            None,
            || permit.current()
        )
        .await
        .unwrap(),
        Read::Unavailable(Unavailable::OldNonmember)
    ));
    for mode in [3, 6, 7, 8] {
        md.catalog_fault.store(mode, Ordering::SeqCst);
        let result = c::revalidate(pool, &md.client, &lease, &current, 1, &fact, None, || {
            permit.current()
        })
        .await;
        assert!(
            !matches!(result, Ok(Read::NotListed(_))),
            "duplicate/inactive/alias/incomplete catalog cannot mint absence, mode={mode}"
        );
    }
    md.catalog_fault.store(0, Ordering::SeqCst);
    let cancel = setups_replay::CancelToken::new();
    cancel.cancel();
    assert!(
        c::revalidate(
            pool,
            &md.client,
            &lease,
            &current,
            1,
            &fact,
            Some(&cancel),
            || permit.current()
        )
        .await
        .is_err()
    );
    assert!(
        c::revalidate(pool, &md.client, &lease, &current, 1, &fact, None, || false)
            .await
            .is_err()
    );
    assert_eq!(super::custody_tests::protected(pool, slot).await, before);
    let stop = continuous::profiles::ProfileCommand {
        expected_revision: 2,
        expected_generation_id: lease.generation_id,
        request_id: "combined-catalog-actual-stop".into(),
    };
    assert!(matches!(
        continuous::profiles::command(pool, "admin", slot, false, &stop)
            .await
            .unwrap(),
        continuous::profiles::CommandOutcome::Applied(_)
    ));
    assert!(!matches!(
        c::revalidate(pool, &md.client, &lease, &current, 1, &fact, None, || {
            permit.current()
        })
        .await,
        Ok(Read::NotListed(_))
    ));
    assert_eq!(
        state::load_head(pool, &ready.head).await.unwrap().head,
        ready.head
    );
    assert!(!continuous::profiles::native_activation::AUTHORITY_CUT_READY);
}

#[tokio::test]
async fn combined_active_cut_catalog_actual() {
    Box::pin(hot_fixture(None)).await;
}
#[tokio::test]
async fn combined_present_old_nonmember_ack_actual() {
    Box::pin(hot_fixture(Some(false))).await;
}
#[tokio::test]
async fn combined_db_error_needs_strong_reread_no_retry() {
    Box::pin(hot_fixture(Some(true))).await;
}
async fn hot_fixture(db_fault: Option<bool>) {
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
        "combined_{}_{:x}_test",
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
        let baseline=include_str!("../../../../../../db/migrations/0010_baseline.sql").lines().filter(|s|!s.starts_with('\\')&&!s.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');")).execute(&pool).await.unwrap();setups_db::migrate::ensure_migrations(&pool).await.unwrap();continuous::configure(&pool,"admin","resistance_short",&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
        let permission = continuous::profiles::set_permission(&pool,"admin","resistance_short",true).await.unwrap();
        assert!(matches!(permission, continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
        // Model a previously admitted profile in the disposable database only.
        let changed = sqlx::query("update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id='resistance_short' and not enabled")
            .execute(&pool).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();let slot:i64=sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();let base=(chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;let f=base+3600;
        let old=accepted(&pool,slot,"OTHER",false,base).await;md=Some(MdFixture::with_shape(base,true,db_fault.is_none()).await);let md=md.as_ref().unwrap();let catalog=md.client.instruments().await.unwrap();let stopped=AtomicBool::new(false);owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],f,&stopped).await.unwrap();round(&mut owner,&pool,md,&catalog,f).await;owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,f,&stopped).await.unwrap();assert!(owner.warmup.is_none());let active=native_store::slot_projections(&pool,"admin").await.unwrap().active.remove(0).slot;assert_eq!(active.generation_id,old.generation_id);
        if db_fault.is_none() {
            let ready=native_store::load_progress(&pool,old.generation_id,"bybit/linear/TEST").await.unwrap().unwrap();let waiting=native_store::load_progress(&pool,old.generation_id,"bybit/linear/OTHER").await.unwrap().unwrap();
            adapters(&mut owner,&pool,md,&catalog,base,&active,&ready,&waiting).await;return;
        }
        assert!(active.live_readiness.iter().all(|r|r.status=="ready"));
        sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1").bind(slot).bind(json!({"version":1,"epochRevision":1,"admissionCloseUnix":f,"publicationFloorCloseUnix":f})).execute(&pool).await.unwrap();super::recovery_tests::referenced_tests::fixture_markers(&pool,old.generation_id).await;
        let candidate=accepted(&pool,slot,"NEW",false,base).await;md.catalog_fault.store(5,Ordering::SeqCst);let catalog=md.client.instruments().await.unwrap();owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],f,&stopped).await.unwrap();round(&mut owner,&pool,md,&catalog,f).await;let lease=owner.warmup.as_ref().unwrap().lease.clone();assert_eq!(lease.generation_id,candidate.generation_id);super::recovery_tests::referenced_tests::fixture_markers(&pool,candidate.generation_id).await;assert!(live::report_warmup(&pool,&lease,"ready",Some(f),None).await.unwrap());let permit=owner.warmup.as_ref().unwrap().supervisor.permit().clone();
        Box::pin(super::super::super::promotion::combined_tests::exercise(&pool,&md.client,&lease,&active,1,f,||permit.current(),&md.invalid_guard,db_fault.unwrap())).await;
        assert!(!continuous::profiles::native_activation::AUTHORITY_CUT_READY);
    }).catch_unwind().await;
    let _ = owner.shutdown_warmup(&pool).await;
    if let Some(md) = md.as_mut() {
        md.close().await;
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
