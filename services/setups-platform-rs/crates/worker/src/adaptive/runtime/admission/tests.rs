use super::*;

// Routing metadata only. The PG case below uses genuine accepted native science.
fn profile(id: i64, algorithm: &str) -> ActiveAdaptiveSlot {
    let params = if algorithm == "resistance_short" {
        json!(setups_domain::ResistanceShortParams::default())
    } else if algorithm == setups_domain::SPIKE_DROP_ALGORITHM_ID {
        json!(setups_domain::SpikeDropParams::default())
    } else {
        json!(setups_domain::SpikeParams::default())
    };
    ActiveAdaptiveSlot {
        owner_id: continuous::ADMIN_OWNER.into(),
        algorithm_id: algorithm.into(),
        slot_id: id,
        generation_id: id + 100,
        study_id: id + 200,
        config_revision: 1,
        min_setups_per_day: 0.0,
        spec: json!({"algorithmId":algorithm}),
        result: json!({"routingMetadata":true}),
        params,
        analytics: json!({}),
        selected_cell: json!({}),
        mean_expectancy: 0.0,
        direction: "short".into(),
        external_name: "Fixture".into(),
        live_initialization: None,
        live_readiness: vec![],
    }
}
fn legacy(id: i64) -> live::PendingAdaptiveSlot {
    live::PendingAdaptiveSlot {
        profile: profile(id, "price_volume_spike"),
        expected_active_generation_id: None,
        warmup_status: "warming".into(),
        readiness_frontier: None,
    }
}
fn native(id: i64) -> PendingSlotProjection {
    PendingSlotProjection {
        profile: live::resistance::SlotProjection {
            slot: profile(id, "resistance_short"),
            params: Default::default(),
            study_hash: "1".repeat(64),
            input_hash: "2".repeat(64),
            live_origin: live::resistance::LiveOrigin {
                version: 1,
                captured_at: "2026-01-01T00:00:00Z".into(),
                seed: 42,
            },
        },
        expected_active_generation_id: None,
        warmup_status: "warming".into(),
        readiness_frontier: None,
    }
}

#[test]
fn native_claim_caller_union_is_stable_and_keeps_native_wire_types() {
    let drop = || live::PendingAdaptiveSlot {
        profile: profile(9, setups_domain::SPIKE_DROP_ALGORITHM_ID),
        ..legacy(9)
    };
    let a = pending_candidates(vec![legacy(7), drop()], vec![native(3), native(1)]).unwrap();
    let b = pending_candidates(vec![drop(), legacy(7)], vec![native(1), native(3)]).unwrap();
    assert!(matches!(a[3], PendingCandidate::Legacy(_)));
    assert_eq!(
        a[3].claim_metadata().profile.params,
        json!(setups_domain::SpikeDropParams::default())
    );
    assert_eq!(
        a.iter().map(|p| p.profile().slot_id).collect::<Vec<_>>(),
        vec![1, 3, 7, 9]
    );
    assert_eq!(
        a.iter().map(|p| p.profile().slot_id).collect::<Vec<_>>(),
        b.iter().map(|p| p.profile().slot_id).collect::<Vec<_>>()
    );
    let metadata = a[0].claim_metadata();
    assert_eq!(metadata.profile.algorithm_id, "resistance_short");
    assert!(metadata.profile.params["requireDivergence"].is_boolean());
    assert!(metadata.profile.params["imbalance"]["timeframes"].is_array());
    assert!(metadata.profile.params.get("priceGrowthPct").is_none());
    assert_eq!(metadata.profile.result, json!({"routingMetadata":true}));
    assert!(metadata.profile.live_initialization.is_none());
}

#[test]
fn native_claim_caller_rotor_is_shared_fair_and_skips_unclaimable_rows() {
    let candidates =
        pending_candidates(vec![legacy(2), legacy(4)], vec![native(1), native(3)]).unwrap();
    let count = candidates.len();
    let mut cursor = usize::MAX;
    let mut grants = [0; 4];
    for _ in 0..10_000 {
        let index = candidate_index(cursor, 0, count);
        grants[index] += 1;
        cursor = (index + 1) % count;
    }
    assert_eq!(grants, [2500; 4]);
    let mut grants = [0; 4];
    for _ in 0..10_000 {
        let index = (0..count)
            .map(|offset| candidate_index(cursor, offset, count))
            .find(|index| matches!(*index, 1 | 2))
            .unwrap();
        grants[index] += 1;
        cursor = (index + 1) % count;
    }
    assert_eq!(grants, [0, 5000, 5000, 0]);
    assert!(matches!(candidates[1], PendingCandidate::Legacy(_)));
    assert!(matches!(candidates[2], PendingCandidate::Native(_)));
}

#[test]
fn native_claim_caller_roster_caps_and_family_identity_fail_closed() {
    assert_eq!(
        pending_candidates(
            (1..=256).map(legacy).collect(),
            (257..=768).map(native).collect()
        )
        .unwrap()
        .len(),
        768
    );
    assert!(pending_candidates((1..=257).map(legacy).collect(), vec![]).is_err());
    assert!(pending_candidates(vec![], (1..=513).map(native).collect()).is_err());
    assert!(pending_candidates(vec![legacy(1)], vec![native(1)]).is_err());
    let mut wrong = legacy(1);
    wrong.profile.algorithm_id = "resistance_short".into();
    assert!(pending_candidates(vec![wrong], vec![]).is_err());
    for id in [
        "price_volume_spike",
        setups_domain::SPIKE_DROP_ALGORITHM_ID,
        "unknown",
    ] {
        let mut wrong = native(1);
        wrong.profile.slot.algorithm_id = id.into();
        assert!(pending_candidates(vec![], vec![wrong]).is_err(), "{id}");
    }
    assert!(pending_candidates(vec![], vec![]).unwrap().is_empty());
}

#[tokio::test]
async fn native_claim_caller_stopped_refresh_never_projects_or_claims() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://fixture@127.0.0.1:1/unused_test")
        .unwrap();
    let mut owner = AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
    owner.next_pending = usize::MAX;
    owner
        .refresh_warmup(
            &pool,
            &pool,
            vec![],
            None,
            &[],
            &[],
            &[],
            120,
            &AtomicBool::new(true),
        )
        .await
        .unwrap();
    assert!(owner.warmup.is_none());
    assert_eq!(owner.next_pending, usize::MAX);
    pool.close().await;
}

async fn snapshot(pool: &PgPool, generation: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('attempt',g.live_init_attempts,'deadline',g.live_init_deadline,'initializer',g.live_initialization,'owner',w.lease_owner,'token',w.lease_token,'generation',w.generation_id) from continuous_generations g cross join adaptive_live_warmup_lane w where g.id=$1 and w.id=1")
        .bind(generation).fetch_one(pool).await.unwrap()
}

async fn claim_database() -> (sqlx::PgConnection, String, PgPool) {
    use sqlx::Connection;
    let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
        .expect("private TEST_DATABASE_URL required")
        .parse()
        .unwrap();
    assert!(matches!(
        options.get_host(),
        "127.0.0.1" | "localhost" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "native_claim_caller_{}_{:x}_test",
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
    (admin, name, pool)
}

async fn migrate_claim_database(pool: &PgPool) {
    let baseline=include_str!("../../../../../db/migrations/0010_baseline.sql").lines()
            .filter(|line|!line.starts_with('\\')&&!line.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(pool).await.unwrap();setups_db::migrate::ensure_migrations(pool).await.unwrap();
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_claim_shared_lane_pg() {
    use futures::FutureExt;
    use setups_domain::triangles::DirectionalTrianglesParams;
    use sqlx::Connection;
    let (mut admin, name, pool) = claim_database().await;
    let result = std::panic::AssertUnwindSafe(async {
        migrate_claim_database(&pool).await;
        let owner = continuous::ADMIN_OWNER;
        let mut expected = Vec::new();
        for (identity, direction, params) in [
            (DirectionalTrianglesParams::<true>::IDENTITY, "long", json!(DirectionalTrianglesParams::<true>::default())),
            (DirectionalTrianglesParams::<false>::IDENTITY, "short", json!(DirectionalTrianglesParams::<false>::default())),
        ] {
            let id = identity.algorithm_id;
            continuous::configure(&pool,owner,id,&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
            continuous::profiles::set_permission(&pool,owner,id,true).await.unwrap();
            let slot:i64 = sqlx::query_scalar("select id from continuous_slots where owner_id=$1 and algorithm_id=$2")
                .bind(owner).bind(id).fetch_one(&pool).await.unwrap();
            let spec = json!({"algorithmId":id,"algorithmVersion":identity.version,"direction":direction,"algorithmParams":params});
            let outcome = json!({"best":{"params":params,"analytics":{"clusterEnabled":false}},"selectedCell":{"tpPct":2,"slPct":1},"meanExpectancy":0.5});
            let study:i64 = sqlx::query_scalar("insert into optimization_studies(owner_id,algorithm_id,status,spec,progress,origin) values($1,$2,'completed',$3,'{}','continuous') returning id")
                .bind(owner).bind(id).bind(&spec).fetch_one(&pool).await.unwrap();
            let generation:i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,study_id,config_revision,lease_token,status,phase,spec,result,accepted,execution_started_at,observation_cutoff) values($1,$2,$3,$4,1,1,'completed','completed',$5,$6,true,now(),180) returning id")
                .bind(owner).bind(id).bind(slot).bind(study).bind(&spec).bind(&outcome).fetch_one(&pool).await.unwrap();
            sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,$2,$3)")
                .bind(generation).bind(owner).bind(slot).execute(&pool).await.unwrap();
            expected.push((slot,generation,study,id,direction,spec));
        }
        assert_eq!(continuous::profiles::accept_handoffs(&pool,owner).await.unwrap(),2);
        let roster = pending_candidates(live::pending_adaptive_slots(&pool,owner).await.unwrap(),vec![]).unwrap();
        assert_eq!(roster.len(),2);
        let candidates = [roster[0].claim_metadata(),roster[1].claim_metadata()];
        let init = live::LiveInitialization { version:1, anchor_close_unix:3600, detector_from_open_unix:0, emit_from_close_unix:3660 };
        for (candidate,(slot,generation,study,id,direction,spec)) in candidates.iter().zip(expected) {
            let p = &candidate.profile;
            assert_eq!((p.slot_id,p.generation_id,p.study_id),(slot,generation,study));
            assert_eq!((p.owner_id.as_str(),p.algorithm_id.as_str(),p.direction.as_str()),(owner,id,direction));
            assert_eq!(p.spec,spec);
            let before = snapshot(&pool,generation).await;
            assert_eq!(before["attempt"],0);
            assert!(live::claim_pending_warmup_at(&pool,candidate,"ordinary",3600).await.unwrap().is_none());
            for anchor in [-60,3601,i64::MAX/60*60] {
                assert!(live::claim_directional_fixture(&pool,candidate,"invalid",anchor).await.is_err());
            }
            for key in ["algorithmId","algorithmVersion","direction"] {
                let mut wrong = candidate.clone();
                wrong.profile.spec[key] = json!("wrong");
                assert!(live::claim_directional_fixture(&pool,&wrong,"invalid",3600).await.unwrap().is_none());
            }
            let mut wrong = candidate.clone();
            wrong.profile.params["atrPeriod"] = json!(0);
            assert!(live::claim_directional_fixture(&pool,&wrong,"invalid",3600).await.unwrap().is_none());
            wrong.profile.result["best"]["params"] = wrong.profile.params.clone();
            assert!(live::claim_directional_fixture(&pool,&wrong,"invalid",3600).await.is_err());
            wrong.profile.params = json!({"signalMode":"retest"});
            wrong.profile.result["best"]["params"] = wrong.profile.params.clone();
            assert!(live::claim_directional_fixture(&pool,&wrong,"invalid",3600).await.unwrap().is_none());
            assert_eq!(snapshot(&pool,generation).await,before);
        }
        for i in 0..2 {
            let p = &candidates[i].profile;
            let peer = &candidates[1-i];
            let lease = live::claim_directional_fixture(&pool,&candidates[i],"holder",3600).await.unwrap().unwrap();
            assert_eq!((lease.slot_id,lease.generation_id,lease.config_revision),(p.slot_id,p.generation_id,p.config_revision));
            assert_eq!(lease.algorithm_id,p.algorithm_id);
            assert_eq!(lease.initialization,init);
            assert_eq!(lease.attempt,1);
            let before = snapshot(&pool,peer.profile.generation_id).await;
            assert_eq!(before["attempt"],0);
            assert_eq!(before["generation"],p.generation_id);
            assert!(live::claim_directional_fixture(&pool,peer,"contender",3600).await.unwrap().is_none());
            assert_eq!(snapshot(&pool,peer.profile.generation_id).await,before);
            assert!(live::release_pending_warmup(&pool,&lease).await.unwrap());
            // Reuse stale metadata so only the durable initializer can preserve the first anchor.
            let retry = live::claim_directional_fixture(&pool,&candidates[i],"retry",7200).await.unwrap().unwrap();
            assert_eq!(retry.initialization,init);
            assert!(retry.token > lease.token);
            assert!(live::release_pending_warmup(&pool,&retry).await.unwrap());
            let released = snapshot(&pool,p.generation_id).await;
            assert_eq!(released["attempt"],0);
            assert!(released["deadline"].is_null() && released["owner"].is_null() && released["generation"].is_null());
            assert!(sqlx::query_scalar::<_,bool>("select slot_id is null and lease_until is null from adaptive_live_warmup_lane where id=1").fetch_one(&pool).await.unwrap());
        }
    }).catch_unwind().await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&mut admin).await.unwrap();
    admin.close().await.unwrap();
    if let Err(panic) = result { std::panic::resume_unwind(panic); }
}

#[tokio::test]
#[ignore = "requires explicit private loopback/socket TEST_DATABASE_URL ending _test with CREATEDB"]
async fn native_claim_caller_actual_paid_selection_adopts_once_and_preserves_owned_attempt() {
    use futures::FutureExt;
    use sqlx::Connection;
    let (mut admin, name, pool) = claim_database().await;
    let mut owner = AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
    let result=std::panic::AssertUnwindSafe(async {
        migrate_claim_database(&pool).await;
        continuous::configure(&pool,"admin","resistance_short",&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
        let permission = continuous::profiles::set_permission(&pool,"admin","resistance_short",true).await.unwrap();
        assert!(matches!(permission, continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
        // Model a previously admitted profile in the disposable database only.
        let changed = sqlx::query("update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id='resistance_short' and not enabled")
            .execute(&pool).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let slot:i64=sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();
        let base=(chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;
        let accepted=crate::adaptive::resistance::tests::accepted(&pool,slot,"OTHER",false,base).await;
        assert_eq!(sqlx::query_scalar::<_,i32>("select live_init_attempts from continuous_generations where id=$1").bind(accepted.generation_id).fetch_one(&pool).await.unwrap(),0);
        // Skip an unknown ID and unsupported version before decoding, then fence a stale slot.
        let mut unknown = legacy(-2);
        unknown.profile.algorithm_id = "unknown".into();
        unknown.profile.spec = json!({"algorithmId":"unknown","algorithmVersion":setups_domain::SPIKE_ALGORITHM_VERSION});
        unknown.profile.params = Value::Null;
        let mut unsupported = legacy(-1);
        unsupported.profile.spec["algorithmVersion"] = json!("unsupported");
        unsupported.profile.params = Value::Null;
        let mut stale = legacy(0);
        stale.profile.spec["algorithmVersion"] = json!(setups_domain::SPIKE_ALGORITHM_VERSION);
        owner.refresh_warmup(&pool,&pool,vec![unknown,unsupported,stale],None,&[],&[],&[],base+3600,&AtomicBool::new(false)).await.unwrap();
        let warmup=owner.warmup.as_ref().unwrap();let lease=warmup.lease.clone();let permit=warmup.supervisor.permit().clone();
        assert!(warmup.native.is_some());assert!(warmup.plans.is_empty());
        assert_eq!(lease.generation_id,accepted.generation_id);assert_eq!(lease.attempt,1);
        assert_eq!(warmup.pending.profile.params,accepted.params);
        assert_eq!(warmup.pending.profile.live_initialization,Some(lease.initialization.clone()));
        assert_eq!(owner.retained_history_bytes(),0);assert_eq!(owner.next_pending,0);
        let original=snapshot(&pool,lease.generation_id).await;
        owner.refresh_warmup(&pool,&pool,vec![],None,&[],&[],&[],base+3660,&AtomicBool::new(false)).await.unwrap();
        assert!(owner.warmup.as_ref().unwrap().supervisor.permit().fixture_same_owner(&permit));
        let same=&owner.warmup.as_ref().unwrap().lease;
        assert_eq!((same.attempt,same.attempt_deadline_unix,same.token,&same.initialization),(lease.attempt,lease.attempt_deadline_unix,lease.token,&lease.initialization));
        let mut foreign=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());foreign.next_pending=usize::MAX;
        foreign.refresh_warmup(&pool,&pool,vec![],None,&[],&[],&[],base+3660,&AtomicBool::new(false)).await.unwrap();
        assert!(foreign.warmup.is_none());assert_eq!(foreign.next_pending,usize::MAX);
        assert_eq!(snapshot(&pool,lease.generation_id).await,original,"no second attempt, changed origin or replacement supervisor");
        let active:Option<i64>=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1").bind(slot).fetch_one(&pool).await.unwrap();assert!(active.is_none(),"claim caller must not perform native promotion");
    }).catch_unwind().await;
    let released = owner.shutdown_warmup(&pool).await;
    if released.is_err() {
        let _ = owner.discard_warmup("claim_fixture_cleanup").await;
    }
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    admin.close().await.unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    assert!(released.unwrap());
}
