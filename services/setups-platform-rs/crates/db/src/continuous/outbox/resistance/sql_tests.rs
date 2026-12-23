//! Opt-in, one disposable DB only. Never uses DATABASE_URL or app migrations at
//! runtime. Missing explicit isolated credentials is a failure, not fake PASS.
use super::*;
use crate::resistance_live::{self, Limits};
use sqlx::{
    Connection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};

async fn isolated<F, Fut>(test: F)
where
    F: FnOnce(PgPool) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("explicit isolated TEST_DATABASE_URL is required");
    let options: PgConnectOptions = url.parse().expect("valid isolated PostgreSQL options");
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "resistance_carrier_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let owned = pool.clone();
    let result = tokio::spawn(async move {
        // PG16 fixture compatibility only; checked-in PG17 baseline unchanged.
        let baseline = include_str!("../../../../migrations/0010_baseline.sql")
            .lines()
            .filter(|line| !line.starts_with("SET transaction_timeout") && !line.starts_with('\\'))
            .collect::<Vec<_>>()
            .join("\n");
        sqlx::raw_sql(&format!("{baseline}\nSET search_path=public;"))
            .execute(&owned)
            .await
            .unwrap();
        for migration in [
            include_str!("../../../../migrations/0011_run_names.sql"),
            include_str!("../../../../migrations/0012_optimization_studies.sql"),
            include_str!("../../../../migrations/0013_continuous_studies.sql"),
            include_str!("../../../../migrations/0014_adaptive_live_readiness.sql"),
            include_str!("../../../../migrations/0019_telegram_relay.sql"),
            include_str!("../../../../migrations/0021_telegram_v2_queue.sql"),
            include_str!("../../../../migrations/0023_standalone_adaptive_profiles.sql"),
            include_str!("../../../../migrations/0034_resistance_live_state.sql"),
            include_str!("../../../../migrations/0035_resistance_fixed_fence.sql"),
            include_str!("../../../../migrations/0055_telegram_routes.sql"),
            include_str!("../../../../migrations/0057_fixed_recommendation.sql"),
        ] {
            sqlx::raw_sql(migration).execute(&owned).await.unwrap();
        }
        sqlx::raw_sql(r#"
            insert into telegram_registry(owner_id,channels)
              select owner_id,'[{"id":"fixture","name":"Fixture"}]'::jsonb
              from (values ('admin'),('owner')) owners(owner_id)
              on conflict(owner_id) do update set channels=excluded.channels;
            insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode)
              select owner_id,algorithm_id,array['fixture'],'immediate' from telegram_registry
              cross join (values ('resistance_short'),('price_volume_spike')) algorithms(algorithm_id);
        "#).execute(&owned).await.unwrap();
        test(owned).await;
    })
    .await;
    pool.close().await;
    let cleanup = sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await;
    if let Err(error) = result {
        if let Err(cleanup_error) = cleanup {
            eprintln!("isolated carrier cleanup failed: {cleanup_error}");
        }
        std::panic::resume_unwind(error.into_panic());
    }
    cleanup.unwrap();
}

async fn admitted(
    pool: &PgPool,
    start: i64,
) -> (
    crate::resistance_live::PreparedState,
    ResistanceShortSetup,
    fixed::Fence,
) {
    let (source_run, _) = super::tests::native_at(start);
    crate::settings_set(pool, "live", &json!({"enabled":true}))
        .await
        .unwrap();
    crate::settings_set(
        pool,
        "algorithm:resistance_short",
        &json!({"enabled":true,"params":source_run.identity().params}),
    )
    .await
    .unwrap();
    let control = fixed::read_control(pool).await.unwrap();
    let source = fixed::Source::from_detector(&source_run.identity().detector).unwrap();
    let mut tx = pool.begin().await.unwrap();
    let fence = fixed::bind_source_in(&mut tx, &control, "bybit/linear/TEST", None, &source)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    let (state, setup) = super::tests::native_fenced_at(start, Some(&fence), 45);
    (state, setup, fence)
}

#[tokio::test]
#[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
async fn native_carrier_sql_atomic_checkpoint_outboxes_retry_and_conflict() {
    isolated(|pool| async move {
        sqlx::query("insert into settings(key,value) values('notifications','{\"maxAgeSeconds\":86400}') on conflict(key) do update set value=excluded.value")
            .execute(&pool).await.unwrap();
        sqlx::query("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1")
            .execute(&pool).await.unwrap();
        let start = Utc::now().timestamp().div_euclid(900)*900-90*60;
        let (checkpoint, setup, fence) = admitted(&pool,start).await;
        let route = Instrument { exchange:"bybit".into(),category:"linear".into(),symbol:"TEST".into() };
        let transition = Transition { state:checkpoint.identity(),instrument:&route,from_open_unix:start,
            next_open_unix:setup.close_time_unix,observation_cutoff:setup.close_time_unix,
            config_revision:None,fixed_fence:Some(fence.clone()),external_name:"Native resistance",recommendation:None };
        let event = PreparedEvent::new(&transition,&setup).unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(fixed::state_permitted_in(&mut tx,&fence,&checkpoint).await.unwrap());
        resistance_live::compare_and_swap_in(&mut tx,&checkpoint,None,Limits::default()).await.unwrap().unwrap();
        assert!(matches!(persist_in(&mut tx,&event).await.unwrap(),Persisted::Inserted { .. }));
        let invisible:(i64,i64,i64,i64)=sqlx::query_as("select (select count(*) from resistance_live_states),(select count(*) from live_setups),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(invisible,(0,0,0,0));
        tx.rollback().await.unwrap();

        let mut tx = pool.begin().await.unwrap();
        assert!(fixed::state_permitted_in(&mut tx,&fence,&checkpoint).await.unwrap());
        let head=resistance_live::compare_and_swap_in(&mut tx,&checkpoint,None,Limits::default()).await.unwrap().unwrap();
        let Persisted::Inserted { setup_id } = persist_in(&mut tx,&event).await.unwrap() else { panic!("first commit must insert"); };
        tx.commit().await.unwrap();
        let counts:(i64,i64,i64,i64)=sqlx::query_as("select (select count(*) from resistance_live_states),(select count(*) from live_setups),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(counts,(1,1,1,1));
        let mut expected = event.payload.clone();
        expected["fixedRecommendation"] = json!({"direction":"short","tpPct":null,"slPct":null,"timeShiftMinutes":0,"priceChangePct":null});
        let snapshot:Value = sqlx::query_scalar("select fixed_recommendation from live_setups where id=$1 and recommendation is null")
            .bind(setup_id as i32).fetch_one(&pool).await.unwrap();
        assert_eq!(snapshot,expected["fixedRecommendation"]);
        let rows:Vec<(Value,i64,i64,Value)>=sqlx::query_as("select payload,raw_close_unix,extract(epoch from expires_at)::bigint,fixed_config from adaptive_notification_outbox union all select payload,raw_close_unix,extract(epoch from expires_at)::bigint,fixed_config from telegram_delivery_outbox")
            .fetch_all(&pool).await.unwrap();
        for (payload,close,expiry,config) in &rows {
            assert_eq!(payload,&expected); assert_eq!(*close,setup.close_time_unix);
            assert_eq!(*expiry,setup.close_time_unix+86400);
            assert_eq!(config["resistanceFence"],json!(fence));
            assert_eq!(crate::telegram::resistance_fixed_fence("admin",*close,payload,config),Some(fence.clone()));
        }
        let mut renamed=Transition { external_name:"Later name", ..transition };
        renamed.observation_cutoff+=60;
        let retry=PreparedEvent::new(&renamed,&setup).unwrap();
        let mut tx=pool.begin().await.unwrap();
        assert_eq!(persist_in(&mut tx,&retry).await.unwrap(),Persisted::Existing { setup_id });
        tx.commit().await.unwrap();
        let original:Value=sqlx::query_scalar("select payload from adaptive_notification_outbox where setup_id=$1")
            .bind(setup_id as i32).fetch_one(&pool).await.unwrap();
        assert_eq!(original,expected);

        // A bad event must not advance the checkpoint that shares its tx.
        let mut altered=setup.clone();altered.close_price=serde_json::from_value(json!("100.00000001")).unwrap();
        let conflict=PreparedEvent::new(&renamed,&altered).unwrap();
        let mut tx=pool.begin().await.unwrap();
        assert!(fixed::state_permitted_in(&mut tx,&fence,&checkpoint).await.unwrap());
        resistance_live::compare_and_swap_in(&mut tx,&checkpoint,Some(&head),Limits::default()).await.unwrap().unwrap();
        assert!(matches!(persist_in(&mut tx,&conflict).await,Err(Error::IdentityConflict)));
        tx.rollback().await.unwrap();
        assert_eq!(resistance_live::load(&pool,checkpoint.identity()).await.unwrap().unwrap().head,head);
        sqlx::query("delete from adaptive_notification_outbox").execute(&pool).await.unwrap();
        sqlx::query("delete from telegram_delivery_outbox").execute(&pool).await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        assert_eq!(persist_in(&mut tx,&retry).await.unwrap(),Persisted::Existing { setup_id });
        tx.commit().await.unwrap();
        let pending:(i64,i64)=sqlx::query_as("select (select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)").fetch_one(&pool).await.unwrap();
        assert_eq!(pending,(0,0));

        // A later actual detector emission is admitted with the same durable
        // token; delivery uses the exact stored token/payload and active lease.
        let (later_state,later_raw)=super::tests::native_fenced_at(start,Some(&fence),50);
        let later_context=Transition { state:later_state.identity(),instrument:&route,from_open_unix:setup.close_time_unix,
            next_open_unix:later_raw.close_time_unix,observation_cutoff:later_raw.close_time_unix,
            config_revision:None,fixed_fence:Some(fence.clone()),external_name:"Native resistance",recommendation:None };
        let later_event=PreparedEvent::new(&later_context,&later_raw).unwrap();
        let mut tx=pool.begin().await.unwrap();
        assert!(fixed::state_permitted_in(&mut tx,&fence,&later_state).await.unwrap());
        let later_head=resistance_live::compare_and_swap_in(&mut tx,&later_state,Some(&head),Limits::default()).await.unwrap().unwrap();
        assert!(matches!(persist_in(&mut tx,&later_event).await.unwrap(),Persisted::Inserted { .. }));
        tx.commit().await.unwrap();
        let worker="native-carrier-acceptance";
        let job=super::super::claim_notifications(&pool,worker,1).await.unwrap().pop().unwrap();
        assert!(super::super::notification_permitted(&pool,worker,&job).await.unwrap());
        let mut forged=job.clone();forged.payload["externalName"]=json!("not admitted");
        assert!(!super::super::notification_permitted(&pool,worker,&forged).await.unwrap());
        forged=job.clone();forged.lease_token+=1;
        assert!(!super::super::notification_permitted(&pool,worker,&forged).await.unwrap());
        forged=job.clone();forged.expires_at_unix+=1;
        assert!(!super::super::notification_permitted(&pool,worker,&forged).await.unwrap());
        forged=job.clone();forged.fixed_config.as_mut().unwrap().as_object_mut().unwrap().remove("resistanceFence");
        assert!(!super::super::notification_permitted(&pool,worker,&forged).await.unwrap());
        forged=job.clone();forged.algorithm_id=setups_domain::SPIKE_ALGORITHM_ID.into();
        assert!(!super::super::notification_permitted(&pool,worker,&forged).await.unwrap());

        // A rolled-back permission edit never publishes its transient epoch.
        let mut tx=pool.begin().await.unwrap();
        sqlx::query("update settings set value='{\"enabled\":false}' where key='live'").execute(&mut *tx).await.unwrap();
        assert!(!fixed::lock_control_in(&mut tx).await.unwrap().enabled);
        tx.rollback().await.unwrap();
        assert!(super::super::notification_permitted(&pool,worker,&job).await.unwrap());

        let source=fixed::Source::from_detector(&later_state.identity().detector).unwrap();
        let mut repaired=later_state.identity().detector.clone();repaired.source.snapshot="source-B".into();
        let changed=fixed::Source::from_detector(&repaired).unwrap();
        let control=fixed::read_control(&pool).await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        let b=fixed::bind_source_in(&mut tx,&control,&fence.instrument_key,Some(&fence.source),&changed).await.unwrap().unwrap();
        tx.commit().await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        let restored=fixed::bind_source_in(&mut tx,&control,&fence.instrument_key,Some(&b.source),&source).await.unwrap().unwrap();
        tx.commit().await.unwrap();
        assert_eq!(restored.source.hash,fence.source.hash);
        assert_ne!(restored.source.generation,fence.source.generation);
        assert!(!super::super::notification_permitted(&pool,worker,&job).await.unwrap());
        let mut tx=pool.begin().await.unwrap();
        assert!(!fixed::state_permitted_in(&mut tx,&fence,&later_state).await.unwrap());
        assert!(matches!(persist_in(&mut tx,&later_event).await,Err(Error::PermissionDenied)));
        tx.rollback().await.unwrap();
        assert_eq!(resistance_live::load(&pool,later_state.identity()).await.unwrap().unwrap().head,later_head);

        // Legacy fixed permission remains settings-based, including Stop/Start.
        let params=setups_domain::AlgorithmParams::default();
        let legacy=setups_domain::SpikeSetup { algorithm_id:params.algorithm_id().into(),algorithm_version:params.algorithm_version().into(),
            params,open_time_unix:setup.open_time_unix,close_time_unix:setup.close_time_unix,close_price:"100".into(),details:None };
        let key = format!("algorithm:{}",legacy.algorithm_id);
        let analytics=json!({"direction":"long","tpPct":2.0,"slPct":1.0,"timeShiftMinutes":7,"priceChangePct":0.0});
        crate::settings_set(&pool,&key,&json!({"fixedAnalytics":analytics})).await.unwrap();
        let id=super::super::commit_fixed_setup(&pool,"bybit","linear","LEGACY",&legacy).await.unwrap().unwrap();
        crate::settings_set(&pool,&key,&json!({})).await.unwrap();
        assert!(super::super::commit_fixed_setup(&pool,"bybit","linear","LEGACY",&legacy).await.unwrap().is_none());
        let snapshot:Value=sqlx::query_scalar("select fixed_recommendation from live_setups where id=$1 and recommendation is null")
            .bind(id as i32).fetch_one(&pool).await.unwrap();
        assert_eq!(snapshot,analytics);
        let legacy_job=super::super::claim_notifications(&pool,worker,1).await.unwrap().pop().unwrap();
        assert_eq!(legacy_job.payload["fixedRecommendation"],analytics);
        assert_eq!(legacy_job.algorithm_id,setups_domain::SPIKE_ALGORITHM_ID);
        assert!(super::super::notification_permitted(&pool,worker,&legacy_job).await.unwrap());

        // A newly admitted source token works before control ABA. This isolates
        // the control epoch test from the already rejected source-A/B/A token.
        let (fresh_state,fresh_raw)=super::tests::native_fenced_at(start,Some(&restored),55);
        let fresh_context=Transition { state:fresh_state.identity(),instrument:&route,from_open_unix:later_raw.close_time_unix,
            next_open_unix:fresh_raw.close_time_unix,observation_cutoff:fresh_raw.close_time_unix,
            config_revision:None,fixed_fence:Some(restored.clone()),external_name:"Native resistance",recommendation:None };
        let fresh_event=PreparedEvent::new(&fresh_context,&fresh_raw).unwrap();
        let mut tx=pool.begin().await.unwrap();
        assert!(fixed::state_permitted_in(&mut tx,&restored,&fresh_state).await.unwrap());
        resistance_live::compare_and_swap_in(&mut tx,&fresh_state,None,Limits::default()).await.unwrap().unwrap();
        assert!(matches!(persist_in(&mut tx,&fresh_event).await.unwrap(),Persisted::Inserted { .. }));
        tx.commit().await.unwrap();
        let fresh_job=super::super::claim_notifications(&pool,worker,1).await.unwrap().pop().unwrap();
        assert_eq!(fresh_job.algorithm_id,ALGORITHM);
        assert!(super::super::notification_permitted(&pool,worker,&fresh_job).await.unwrap());
        crate::settings_set(&pool,"live",&json!({"enabled":false})).await.unwrap();
        crate::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        assert!(super::super::notification_permitted(&pool,worker,&legacy_job).await.unwrap());
        assert!(!super::super::notification_permitted(&pool,worker,&job).await.unwrap());
        assert!(!super::super::notification_permitted(&pool,worker,&fresh_job).await.unwrap());
        let mut tx=pool.begin().await.unwrap();
        assert!(matches!(persist_in(&mut tx,&fresh_event).await,Err(Error::PermissionDenied)));
        tx.rollback().await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
async fn native_adaptive_delivery_sql_saved_identity_promotion_revision_and_legacy() {
    isolated(|pool| async move {
        crate::settings_set(&pool, "live", &json!({"enabled":true})).await.unwrap();
        crate::settings_set(&pool, "notifications", &json!({"maxAgeSeconds":86400})).await.unwrap();
        sqlx::query("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1")
            .execute(&pool).await.unwrap();
        sqlx::query("insert into continuous_owner_lanes(owner_id) values('owner')").execute(&pool).await.unwrap();
        sqlx::query("insert into continuous_processes(owner_id,algorithm_id,config) values('owner',$1,'{}')")
            .bind(ALGORITHM).execute(&pool).await.unwrap();
        let slot: i64 = sqlx::query_scalar("insert into continuous_slots(owner_id,algorithm_id,min_setups_per_day) values('owner',$1,1) returning id")
            .bind(ALGORITHM).fetch_one(&pool).await.unwrap();
        let mut generations = Vec::new();
        for _ in 0..2 {
            let id: i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,execution_started_at,observation_cutoff,accepted) values('owner',$1,$2,13,1,'completed','{}',clock_timestamp(),0,true) returning id")
                .bind(ALGORITHM).bind(slot).fetch_one(&pool).await.unwrap();
            generations.push(id);
        }
        let (original, promoted) = (generations[0], generations[1]);
        sqlx::query("update continuous_slots set active_generation_id=$2 where id=$1")
            .bind(slot).bind(original).execute(&pool).await.unwrap();
        sqlx::query("insert into adaptive_live_permissions(owner_id,algorithm_id,enabled) values('owner',$1,true)")
            .bind(ALGORITHM).execute(&pool).await.unwrap();
        sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,control_revision,accepted_generation_id) values($1,'owner',$2,1,13,$3)")
            .bind(slot).bind(ALGORITHM).bind(original).execute(&pool).await.unwrap();
        let start = Utc::now().timestamp().div_euclid(900)*900-90*60;
        let event = super::tests::adaptive_delivery_event(start, "owner", slot, original, 13);
        let mut tx = pool.begin().await.unwrap();
        let Persisted::Inserted { setup_id } = persist_in(&mut tx, &event).await.unwrap() else { panic!("insert"); };
        tx.commit().await.unwrap();
        let saved: Value = sqlx::query_scalar("select recommendation from live_setups where id::bigint=$1 and algorithm_id=$2 and adaptive_slot_id=$3 and adaptive_generation_id=$4")
            .bind(setup_id).bind(ALGORITHM).bind(slot).bind(original).fetch_one(&pool).await.unwrap();
        assert_eq!(saved["direction"], "short");
        assert_eq!((saved["tpPct"].as_f64(), saved["slPct"].as_f64()), (Some(4.), Some(6.)));
        assert_eq!(saved["timeShiftMinutes"], 5);
        assert_eq!(saved["priceChangePct"].as_f64(), Some(-1.));
        let worker = "native-adaptive-binding";
        let push = super::super::claim_notifications(&pool, worker, 1).await.unwrap().pop().unwrap();
        let telegram = crate::telegram::claim(&pool, worker, 1).await.unwrap().pop().unwrap();
        assert!(super::super::notification_permitted(&pool, worker, &push).await.unwrap());
        assert!(crate::telegram::permitted(&pool, worker, &telegram).await.unwrap());

        macro_rules! deny_forged {
            ($field:ident, $value:expr) => {{
                let mut forged = push.clone(); forged.$field = $value;
                assert!(!super::super::notification_permitted(&pool, worker, &forged).await.unwrap(), "{}", stringify!($field));
                let mut forged = telegram.clone(); forged.$field = $value;
                assert!(!crate::telegram::permitted(&pool, worker, &forged).await.unwrap(), "{}", stringify!($field));
            }};
        }
        deny_forged!(setup_id, setup_id + 1);
        deny_forged!(owner_id, "other".into());
        deny_forged!(algorithm_id, setups_domain::SPIKE_ALGORITHM_ID.into());
        deny_forged!(slot_id, Some(slot + 1));
        deny_forged!(generation_id, Some(promoted));
        deny_forged!(config_revision, Some(14));
        deny_forged!(raw_close_unix, push.raw_close_unix + 60);
        deny_forged!(expires_at_unix, push.expires_at_unix + 1);
        deny_forged!(lease_token, push.lease_token + 1);
        let mut spliced = push.payload.clone();
        spliced["externalName"] = json!("not-admitted");
        spliced["recommendation"]["externalName"] = json!("not-admitted");
        deny_forged!(payload, spliced.clone());
        let mut forged = telegram.clone(); forged.delivery_id.push_str("-other");
        assert!(!crate::telegram::permitted(&pool, worker, &forged).await.unwrap());

        // Even a genuine queue payload must still match its saved setup record.
        sqlx::query("update live_setups set recommendation=jsonb_set(recommendation,'{tpPct}','5') where id::bigint=$1")
            .bind(setup_id).execute(&pool).await.unwrap();
        assert!(!super::super::notification_permitted(&pool, worker, &push).await.unwrap());
        assert!(!crate::telegram::permitted(&pool, worker, &telegram).await.unwrap());
        sqlx::query("update live_setups set recommendation=$2 where id::bigint=$1")
            .bind(setup_id).bind(&event.payload["recommendation"]).execute(&pool).await.unwrap();

        // Ordinary promotion keeps old committed pre-watermark jobs deliverable.
        // There is deliberately no native private state/checkpoint to retain.
        sqlx::query("update continuous_slots set active_generation_id=$2,live_watermark=$3 where id=$1")
            .bind(slot).bind(promoted).bind(event.close.timestamp()+60).execute(&pool).await.unwrap();
        sqlx::query("update adaptive_profiles set accepted_generation_id=$2 where id=$1")
            .bind(slot).bind(promoted).execute(&pool).await.unwrap();
        let private_states: i64 = sqlx::query_scalar("select count(*) from resistance_live_states").fetch_one(&pool).await.unwrap();
        assert_eq!(private_states, 0);
        assert!(super::super::notification_permitted(&pool, worker, &push).await.unwrap());
        assert!(crate::telegram::permitted(&pool, worker, &telegram).await.unwrap());

        let params = setups_domain::AlgorithmParams::default();
        let legacy = setups_domain::SpikeSetup { algorithm_id:params.algorithm_id().into(),
            algorithm_version:params.algorithm_version().into(),params,open_time_unix:event.open.timestamp(),
            close_time_unix:event.close.timestamp(),close_price:"100".into(),details:None };
        super::super::commit_fixed_setup(&pool,"bybit","linear","LEGACY",&legacy).await.unwrap().unwrap();
        let legacy_push = super::super::claim_notifications(&pool,worker,1).await.unwrap().pop().unwrap();
        let legacy_telegram = crate::telegram::claim(&pool,worker,1).await.unwrap().pop().unwrap();
        assert!(super::super::notification_permitted(&pool,worker,&legacy_push).await.unwrap());
        assert!(crate::telegram::permitted(&pool,worker,&legacy_telegram).await.unwrap());
        for (running, revision) in [(false,14_i64),(true,15_i64)] {
            sqlx::query("update adaptive_profiles set desired_running=$2,control_revision=$3 where id=$1")
                .bind(slot).bind(running).bind(revision).execute(&pool).await.unwrap();
            assert!(!super::super::notification_permitted(&pool,worker,&push).await.unwrap());
            assert!(!crate::telegram::permitted(&pool,worker,&telegram).await.unwrap());
            assert!(super::super::notification_permitted(&pool,worker,&legacy_push).await.unwrap());
            assert!(crate::telegram::permitted(&pool,worker,&legacy_telegram).await.unwrap());
        }
    }).await;
}
