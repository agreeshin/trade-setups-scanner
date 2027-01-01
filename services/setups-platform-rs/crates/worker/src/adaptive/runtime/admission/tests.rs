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
        manual: false,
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
    setups_db::migrate::ensure_migrations(pool).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL with CREATEDB"]
async fn manual_archive_metrics_reach_live_profile() {
    use continuous::manual_profiles::{create, ManualProfileOutcome};
    let (mut admin, name, pool) = claim_database().await;
    migrate_claim_database(&pool).await;
    sqlx::query("insert into settings(key,value) values('live','{\"enabled\":true}') on conflict(key) do update set value=excluded.value")
        .execute(&pool).await.unwrap();
    use setups_domain::triangles::{DirectionalTrianglesParams, GeometryTrianglesParams};
    for (algorithm, version, direction, params) in [
        ("price_volume_spike", "1.1.1", "short", json!(setups_domain::SpikeParams::default())),
        ("triangles_bullish", "1", "long", json!(DirectionalTrianglesParams::<true>::default())),
        ("triangles_bearish", "2", "short", json!(GeometryTrianglesParams::<false>::default())),
    ] {
    continuous::profiles::set_permission(&pool,"admin",algorithm,true).await.unwrap();
    for (mode, first, second) in [("mean",0.75,0.25),("forecast",1.25,0.75),("blend",1.0,0.5)] {
        let spec = json!({"algorithmId":algorithm,"algorithmVersion":version,"algorithmParams":params,
            "analyticsParams":setups_optimizer::AnalyticsParams::default(),"seed":7,"direction":direction,
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"ABC"}],"fromUnix":0,"toUnix":86400,
            "tpLevels":[2,3],"slLevels":[1],"trendMode":mode,"trendBlendLambda":0.5,"minClosedPerCell":1,"minSetupsPerDay":0});
        let matrix: Vec<_> = [(2.0,0.75,1.25,first),(3.0,0.25,0.75,second)].into_iter().map(|(tp,m,f,r)|
            setups_optimizer::MatrixCell { tp_pct:tp, sl_pct:1.0, risk_expectancy:Some(r), avg_move_pct:None,
                mean_risk_expectancy:(mode!="mean").then_some(m), forecast_risk_expectancy:(mode=="blend").then_some(f),
                closed_count:48, tp_count:28, sl_count:20, unclosed_count:0, no_data_count:0, price_change_filtered_count:0 }).collect();
        let score = (first+second)/2.0;
        let result = json!({"best":{"params":params,"trendMode":mode,"trendBlendLambda":if mode=="blend" {0.5} else {0.7},"matrix":matrix,
            "score":score,"support":{"score":score},"meanScore":(mode!="mean").then_some(0.5),
            "analytics":{"clusterEnabled":false,"timeShiftMinutes":3,"priceChangePct":0.25,"horizonMinutes":60},
            "provenance":{"seed":7,"optimizerVersion":"fixture","snapshotHash":"test","capturedAt":"1970-01-02T00:00:00Z"}}});
        let archive = async |tp:i32| {
        let id:i64 = sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,result,owner_id,execution_started_at)
            values($1::jsonb->>'algorithmId','completed',$1,'{}',$2,'admin',to_timestamp(86400)) returning id")
            .bind(&spec).bind(&result).fetch_one(&pool).await.unwrap();
        sqlx::query("insert into study_manual_original_outcomes(study_id,owner_id,study_identity,source_key,kernel,source,minutes,payload_sha256,payload_bytes)
            select id,owner_id,identity,repeat('a',64),'original-manual-close-1',jsonb_build_object('ownerId',owner_id,'studyId',id,
            'studyIdentity',identity,'analytics',result#>'{best,analytics}','provenance',result#>'{best,provenance}',
            'fromUnix',0,'toUnix',86400,'observationCutoff',86520,'tpPct',$2::int,'slPct',1),'[]',repeat('b',64),2
            from (select *,md5(spec::text||result::text) identity from optimization_studies where id=$1) s")
            .bind(id).bind(tp).execute(&pool).await.unwrap();
        id
        };
        assert!(matches!(create(&pool,"admin",archive(3).await).await.unwrap(),ManualProfileOutcome::Invalid("study_pair_mismatch")));
        let id = archive(2).await;
        match create(&pool,"admin",id).await.unwrap() {
            ManualProfileOutcome::Created(_) => (),
            ManualProfileOutcome::Invalid(reason) => panic!("{mode}: {reason}"),
            _ => panic!("{mode}: not created"),
        }
        let slot = live::pending_adaptive_slots(&pool,"admin").await.unwrap().into_iter()
            .find(|s| s.profile.study_id==id).unwrap().profile;
        let live;
        let r = if algorithm=="price_volume_spike" {
            live = LiveProfile::parse(&slot).unwrap();
            assert_eq!(live.recommendation["studyId"],id);
            live.recommendation.as_ref()
        } else {
            assert!(live::directional_warmup_supported(&slot));
            assert_eq!(slot.params,params);
            &slot.result["recommendation"]
        };
        assert_eq!(r["provenance"]["observationCutoff"],86520);
        assert_eq!((r["tpPct"].as_f64(),r["slPct"].as_f64()),(Some(2.0),Some(1.0)));
        assert_eq!(r["rawR"],0.75);
        assert_eq!(r["meanR"],0.5);
        assert_eq!(r["robustScore"],(first+second)/2.0);
        let forecast = &r["searchForecast"];
        assert_eq!(forecast["cellR"].as_f64(),(mode!="mean").then_some(1.25));
        assert_eq!(forecast["matrixR"].as_f64(),(mode!="mean").then_some(1.0));
        assert_eq!(forecast["blend"]["cellR"].as_f64(),(mode=="blend").then_some(1.0));
        assert_eq!(forecast["blend"]["matrixR"].as_f64(),(mode=="blend").then_some(0.75));
        let mut source = slot.result.clone();
        source["recommendation"] = Value::Null;
        let mut spec = spec.clone();
        spec["minForecastExpectancy"] = json!(2.0);
        let research:i64 = sqlx::query_scalar("insert into continuous_slots(owner_id,algorithm_id,min_setups_per_day)
            values('admin',$1,0) on conflict(owner_id,algorithm_id,min_setups_per_day) where kind='research'
            do update set enabled=false returning id").bind(algorithm).fetch_one(&pool).await.unwrap();
        let generation:i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,execution_started_at,observation_cutoff,result,accepted)
            values('admin',$2::jsonb->>'algorithmId',$1,1,1,'completed',$2,to_timestamp(86400),86400,$3,false) returning id")
            .bind(research).bind(&spec).bind(&source).fetch_one(&pool).await.unwrap();
        let study:i64 = sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,result,owner_id,origin,continuous_generation_id,continuous_slot_id)
            values($1::jsonb->>'algorithmId','completed',$1,'{}',$2,'admin','continuous',$3,$4) returning id")
            .bind(&spec).bind(&result).bind(generation).bind(research).fetch_one(&pool).await.unwrap();
        sqlx::query("update continuous_generations set study_id=$2 where id=$1").bind(generation).bind(study).execute(&pool).await.unwrap();
        sqlx::query("update continuous_generations set result=jsonb_set(result,'{meanExpectancy}','0.75') where id=$1")
            .bind(generation).execute(&pool).await.unwrap();
        assert!(matches!(create(&pool,"admin",study).await.unwrap(),ManualProfileOutcome::Invalid("study_recommendation_mismatch")));
        let history = setups_db::optimization::list(&pool,Some(algorithm),20,0).await.unwrap();
        assert!(!history.studies.iter().find(|row| row.id==study).unwrap().manual_profile_eligible);
        assert!(!sqlx::query_scalar::<_,bool>("select exists(select from adaptive_profiles where source_study_id=$1)")
            .bind(study).fetch_one(&pool).await.unwrap());
        sqlx::query("update continuous_generations set result=$2 where id=$1").bind(generation).bind(&source).execute(&pool).await.unwrap();
        let history = setups_db::optimization::list(&pool,Some(algorithm),20,0).await.unwrap();
        for source_id in [id,study] {
            assert!(history.studies.iter().find(|row| row.id==source_id).unwrap().manual_profile_eligible);
        }
        let check_limit = algorithm == "price_volume_spike" && mode == "mean";
        if check_limit {
            sqlx::query("update continuous_generations set accepted=true where id=$1")
                .bind(generation).execute(&pool).await.unwrap();
            sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,'admin',$2)")
                .bind(generation).bind(research).execute(&pool).await.unwrap();
            assert!(matches!(create(&pool,"admin",study).await.unwrap(),
                ManualProfileOutcome::Conflict("profile_already_exists_for_study")));
            sqlx::query("update adaptive_profile_handoffs set status='superseded' where generation_id=$1")
                .bind(generation).execute(&pool).await.unwrap();
            sqlx::query("update continuous_generations set accepted=false where id=$1")
                .bind(generation).execute(&pool).await.unwrap();
            sqlx::query("insert into adaptive_profile_limits(owner_id,total_profiles,running_profiles) values('admin',30,1)")
                .execute(&pool).await.unwrap();
            assert!(matches!(create(&pool,"admin",id).await.unwrap(), ManualProfileOutcome::Conflict(_)));
            assert!(matches!(create(&pool,"admin",study).await.unwrap(),
                ManualProfileOutcome::Limited { resource: "profile_running_limit", limit: 1 }));
            assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>("select (select count(*) from adaptive_profiles),
                (select count(*) from continuous_slots where kind='manual_profile'),
                (select count(*) from continuous_generations where kind='manual_profile')")
                .fetch_one(&pool).await.unwrap(), (1,1,1));
            sqlx::query("update adaptive_profile_limits set running_profiles=30 where owner_id='admin'")
                .execute(&pool).await.unwrap();
            continuous::profiles::set_permission(&pool,"admin",algorithm,false).await.unwrap();
        }
        match create(&pool,"admin",study).await.unwrap() {
            ManualProfileOutcome::Created(_) => (),
            ManualProfileOutcome::Invalid(reason) => panic!("continuous {mode}: {reason}"),
            _ => panic!("continuous {mode}: not created"),
        }
        if check_limit {
            assert!(sqlx::query_scalar::<_,bool>("select desired_running from adaptive_profiles where source_study_id=$1")
                .bind(study).fetch_one(&pool).await.unwrap());
            assert!(live::pending_adaptive_slots(&pool,"admin").await.unwrap().is_empty());
            continuous::profiles::set_permission(&pool,"admin",algorithm,true).await.unwrap();
        }
        let mut pinned = live::pending_adaptive_slots(&pool,"admin").await.unwrap().into_iter()
            .find(|s| s.profile.study_id==study).unwrap().profile;
        assert!(pinned.manual);
        assert_eq!(pinned.selected_cell,slot.selected_cell);
        assert_eq!(pinned.result["recommendation"]["provenance"]["observationCutoff"],86400);
        if algorithm=="price_volume_spike" {
            LiveProfile::parse(&pinned).unwrap();
            if mode == "mean" {
                use continuous::readmission::{grant, LiveReadmissionOutcome, LiveReadmissionRequest};
                let anchor = 60 * 86400;
                use setups_db::telegram;
                telegram::set_config(&pool,0,true,"https://relay.example").await.unwrap();
                telegram::routes::sync_channels(&pool,"admin",&json!([{"id":"fixture","name":"Test",
                    "telegramTitle":"Test","maskedChatId":"***","status":"ready","isDefault":false}])).await.unwrap();
                telegram::routes::set_route(&pool,"admin",algorithm,&["fixture".into()],"immediate",&Default::default()).await.unwrap();
                let at = chrono::Utc::now().timestamp().div_euclid(60)*60;
                for original in [&slot, &pinned] {
                    let candidate = live::pending_adaptive_slots(&pool,"admin").await.unwrap().into_iter()
                        .find(|s| s.profile.generation_id == original.generation_id).unwrap();
                    let mut origin = None;
                    for attempt in 1..=3 {
                        sqlx::query("update continuous_generations set live_init_next_attempt_at=null where id=$1")
                            .bind(original.generation_id).execute(&pool).await.unwrap();
                        let lease = live::claim_pending_warmup_at(&pool,&candidate,"manual-retry",anchor)
                            .await.unwrap().unwrap();
                        assert_eq!(lease.attempt, attempt);
                        origin.get_or_insert(lease.initialization.clone());
                        assert!(live::report_warmup_failure(&pool,&lease,&json!({"code":"fixture"}),true).await.unwrap());
                    }
                    let request = LiveReadmissionRequest {
                        expected_generation_id: original.generation_id,
                        expected_config_revision: original.config_revision,
                        request_id: format!("manual-readmission-{}", original.slot_id),
                    };
                    for duplicate in [false, true] {
                        let outcome = grant(&pool,"admin",algorithm,original.slot_id,&request).await.unwrap();
                        let LiveReadmissionOutcome::Granted(receipt) = outcome else { panic!("{outcome:?}") };
                        assert_eq!((receipt.duplicate, receipt.attempts_before, receipt.attempt_limit), (duplicate,3,6));
                    }
                    let restored = live::pending_adaptive_slots(&pool,"admin").await.unwrap().into_iter()
                        .find(|s| s.profile.generation_id == original.generation_id).unwrap();
                    assert!(restored.profile.manual);
                    assert_eq!(restored.profile.study_id, original.study_id);
                    assert_eq!(restored.profile.result, original.result);
                    let lease = live::claim_pending_warmup_at(&pool,&restored,"manual-restored",anchor+3600).await.unwrap().unwrap();
                    assert_eq!(lease.attempt, 4);
                    assert_eq!(lease.initialization, origin.unwrap());
                    assert!(live::report_warmup(&pool,&lease,"ready",Some(at-60),None).await.unwrap());
                    let key = "bybit/linear/ABC";
                    let checkpoint = AdaptiveCheckpoint { generation_id: original.generation_id, next_open_unix: at-60,
                        last_raw_open_unix: None, last_raw_cluster_time: None };
                    assert!(live::promote_pending(&pool,&lease,None,
                        &[live::CheckpointExpectation { instrument_key:key.into(), checkpoint:None }],at-60,
                        &[live::InitialAdaptiveCheckpoint { instrument_key:key.into(), state:json!(checkpoint) }]).await.unwrap());
                    let active = continuous::active_adaptive_slots(&pool,"admin").await.unwrap().into_iter()
                        .find(|s| s.slot_id==original.slot_id).unwrap();
                    let profile = LiveProfile::parse(&active).unwrap();
                    let instrument = AdaptiveInstrument { exchange:"bybit".into(),category:"linear".into(),symbol:"ABC".into() };
                    let raw = setups_domain::SpikeSetup { algorithm_id:algorithm.into(),algorithm_version:version.into(),
                        open_time_unix:at-60,close_time_unix:at,close_price:"100".into(),params:profile.params,details:None };
                    let mut recommendation = (*profile.recommendation).clone();
                    recommendation["rawSignalAt"] = json!(at);
                    recommendation["recommendedEntryAt"] = json!(at+recommendation["timeShiftMinutes"].as_i64().unwrap()*60);
                    let mut rows = [AdaptiveSetup { identity:adaptive_setup_identity(&profile.fence,&instrument,at),raw:raw.clone(),recommendation }];
                    let next = AdaptiveCheckpoint { generation_id:original.generation_id,next_open_unix:at,
                        last_raw_open_unix:Some(at-60),last_raw_cluster_time:Some(at) };
                    let store = PgAdaptiveStore {pool:&pool,slot:&active};
                    assert_eq!(store.commit_page(&profile.fence,&instrument,Some(&checkpoint),&next,&mut rows).await.unwrap().unwrap().len(),1);
                    let (saved,payload):(Value,Value) = sqlx::query_as("select l.recommendation,o.payload from live_setups l
                        join telegram_delivery_outbox o on o.setup_id=l.id where l.adaptive_slot_id=$1 and l.adaptive_generation_id=$2")
                        .bind(original.slot_id).bind(original.generation_id).fetch_one(&pool).await.unwrap();
                    assert_eq!(saved,payload["recommendation"]);
                    assert_eq!(saved["studyId"],original.study_id);
                    assert_eq!(saved["recommendedEntryAt"],at+180);
                    for field in ["tpPct","slPct","rawR","meanR","provenance"] {
                        assert_eq!(saved[field],original.result["recommendation"][field]);
                    }
                    let caption = crate::adaptive::recommendation_current_telegram_caption(&instrument,&raw,&saved,&payload["studyPresentation"]).unwrap();
                    assert!(caption.text.contains("TP = 2%, SL = 1%"));
                    assert!(caption.text.contains(&format!("Исследование №{} от 02.01.1970",original.study_id)));
                    assert!(caption.text.contains(&chrono::DateTime::from_timestamp(at+180,0).unwrap().format("%H:%M:%S UTC").to_string()));
                }
            }
            pinned.manual = false;
            assert_eq!(LiveProfile::parse(&pinned).is_ok(),mode=="mean");
        } else {
            assert!(live::directional_warmup_supported(&pinned));
            assert_eq!(pinned.params,params);
            let pending = live::pending_adaptive_slots(&pool,"admin").await.unwrap();
            for source_id in [id,study] {
                let candidate = pending.iter().find(|s| s.profile.study_id==source_id).unwrap();
                let lease = live::claim_directional_warmup_at(&pool,candidate,"manual-triangle",90000)
                    .await.unwrap().expect("manual triangle warmup");
                assert_eq!(lease.generation_id,candidate.profile.generation_id);
                assert!(live::release_pending_warmup(&pool,&lease).await.unwrap());
            }
        }
        assert!(!sqlx::query_scalar::<_,bool>("select accepted from continuous_generations where id=$1")
            .bind(generation).fetch_one(&pool).await.unwrap());
        if check_limit {
            // Replay a legacy handoff committed before the manual reservation check existed.
            sqlx::query("update continuous_generations set accepted=true where id=$1")
                .bind(generation).execute(&pool).await.unwrap();
            sqlx::query("update adaptive_profile_handoffs set status='pending' where generation_id=$1")
                .bind(generation).execute(&pool).await.unwrap();
            assert_eq!(continuous::profiles::accept_handoffs(&pool,"admin").await.unwrap(),1);
            assert!(sqlx::query_scalar::<_,bool>("select status='blocked' and error->>'code'='profile_already_exists_for_study'
                and not exists(select from adaptive_profiles where id=$2) from adaptive_profile_handoffs where generation_id=$1")
                .bind(generation).bind(research).fetch_one(&pool).await.unwrap());
        }
    }
    }
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&mut admin).await.unwrap();
}

#[cfg(feature = "replay-test-support")]
async fn check_directional_prefix<const B: bool>(pool: &PgPool, candidate: &live::PendingAdaptiveSlot,
    lease: &live::WarmupLease, race: Option<(&str,bool)>, revise_signal: bool, batch: bool, expiry:live::TriangleExpiry) -> live::WarmupLease {
    use axum::{Json, Router, extract::Query, routing::{get,post}};
    use crate::live::VerifiedHistory;
    use setups_mdclient::{CandlesQuery, CatalogInstrument, MarketDataClient};
    use setups_optimizer::{SnapshotCandle, exact_minutes};
    use setups_detector::triangles::TriangleDetector;
    use setups_domain::{RecommendationDirection, triangles::DirectionalTrianglesParams};
    use setups_indicators::{Fixed, TriangleMinute};

    let p = &candidate.profile;
    let gap = p.analytics["clusterGapMinutes"].as_i64();
    let wrap = |bytes,last| live::triangle_body(bytes,gap,p.generation_id,last);
    assert_eq!(lease.algorithm_id, DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id);
    assert_eq!((lease.slot_id, lease.generation_id), (p.slot_id, p.generation_id));
    assert_eq!(p.params, p.result["best"]["params"]);
    assert_ne!(p.params, p.spec["algorithmParams"]);
    let params: DirectionalTrianglesParams<B> = serde_json::from_value(p.params.clone()).unwrap();
    let init = &lease.initialization;
    let anchor = init.anchor_close_unix;
    let shift = anchor - 3600;
    let advanced_at = shift + 3840;
    let signal_open = shift + 4380;
    let page_end = shift + 4560;
    let instrument = CatalogInstrument { id:if B {42} else {43}, exchange:"test".into(),
        category:"linear".into(), symbol:if B {"ABC"} else {"DEF"}.into(), status:"active".into() };
    let id = instrument.id;
    let tied = p.params["signalMode"]=="retest";
    let multi = p.spec["instruments"].as_array().unwrap().len()>1;
    let both = multi && gap==Some(12);
    let first_signal = both || (multi && gap==Some(13));
    let through = page_end + if multi && batch {2000*60} else {0};
    let second_end = through + if both { 16*60 } else { 120 };
    let rows = directional_rows::<B>();
    let tie_start = anchor-84*60;
    let mut wick = rows[14];
    let offset = |v: Fixed| Fixed::from_units(v.units()+(if B {54} else {-54})*Fixed::SCALE).unwrap();
    wick.high = if B { offset(wick.high) } else { Fixed::from_units(110*Fixed::SCALE).unwrap() };
    wick.low = if B { Fixed::from_units(90*Fixed::SCALE).unwrap() } else { offset(wick.low) };
    wick.close = offset(wick.close);
    wick.open = Some(wick.close);
    let (fault, invalid) = tokio::sync::watch::channel(false);
    let (tail_fault, invalid_tail) = tokio::sync::watch::channel(false);
    let (revision, head) = tokio::sync::watch::channel(1u8);
    let (expected_revision, previous_revision) = tokio::sync::watch::channel(1u8);
    let (publish, publishing) = tokio::sync::watch::channel(false);
    let inserts = revision.clone();
    let post_read = expected_revision.clone();
    let app = Router::new().route("/v1/candles",get(move |Query(q):Query<std::collections::HashMap<String,i64>>| {
        let cold = multi && q["instrumentId"]==id+200;
        let late = cold || (multi && q["instrumentId"]==id+100);
        if late {
            assert!(q["fromUnix"]>=if cold {shift+2880} else {anchor});
            assert!(q["toUnix"]<=second_end && q["limit"]<=1000);
        } else if q["fromUnix"] == advanced_at && q["toUnix"] == page_end && *publishing.borrow() {
            // A new candle at the exclusive page end does not invalidate the signal page.
            assert_eq!(inserts.send_replace(2),1);
        } else if gap.is_some() && q["fromUnix"] >= page_end {
            assert_eq!(q["toUnix"],q["fromUnix"]+960);
        } else if q["fromUnix"] == page_end && *inserts.borrow() == 3 {
            assert_eq!(post_read.send_replace(3),2);
        } else if q["fromUnix"] >= page_end {
            inserts.send_modify(|rev| {
                assert_eq!((q["fromUnix"]-page_end,*rev),if *rev == 2 { (0,2) } else { (60,3) });
                *rev += 1;
            });
        }
        async move {
        let id = if cold {id+200} else if late {id+100} else {id};
        assert_eq!(q["instrumentId"],id);
        let range = match (q["fromUnix"]-shift,q["toUnix"]-shift,q["limit"]) {
            (3840,3900,1) if multi && !late => 0..1,
            (3840,63600,996) if multi => 0..996,
            (3600,63600,1000) if multi && !late => 12..1012,
            (from,to,n) if late => {
                assert_eq!(to-from,n*60);
                let start = ((from-2880)/60) as usize;
                start..start+n as usize
            },
            (3600,3660,1) if tied => 0..1,
            (2880,3600,12) | (3840,4560,12) => 0..12,
            (3840,6480,44) if batch => 0..44,
            (3840,4380,9) => 0..9,
            (4560,5520,16) | (5520,6480,16) => 12..28,
            (4560,4620,1) => 12..13,
            (4620,4680,1) => 13..14,
            (3600,3840,4) => 12..16, other => panic!("unexpected page {other:?}"),
        };
        let candles:Vec<_> = range.map(|j| if tied { &wick } else if multi && !first_signal && !late && (q["fromUnix"]>=advanced_at || j>=16) { &rows[14] } else { &rows[j%16] }).enumerate().map(|(i,c)| json!({"instrumentId":id,"source":"fixture",
            "openTimeUnix":q["fromUnix"]+i as i64*60,"open":c.open.unwrap().to_string(),"high":c.high.to_string(),
            "low":c.low.to_string(),"close":c.close.to_string(),"volume":"1","quoteTurnover":"0"})).collect();
        Json(json!({"candles":candles,"nextCursorUnix":null}))
        }
    })).route("/v1/candles/tail-batch",post(move |Json(body):Json<Value>| {
        let changed = *invalid.borrow();
        let tail_changed = *invalid_tail.borrow();
        let rev = *head.borrow();
        let previous = *previous_revision.borrow();
        async move {
            let guard = &body["readGuards"][0];
            let id = if multi && guard["instrumentId"]==id+200 {id+200} else if multi && guard["instrumentId"]==id+100 {id+100} else {id};
            assert_eq!(guard["instrumentId"],id);
            let token = json!({"epoch":"fixture","revision":rev.to_string()});
            if !guard["previous"].is_null() {
                let expected = if multi && rev==3 {
                    match guard["toUnix"].as_i64().unwrap() {
                        t if t==advanced_at => 1,
                        t if t==through+60 => 2,
                        t if t==advanced_at+60 || t==second_end || (first_signal && t==page_end) => 3,
                        t => panic!("unexpected pair frontier {t}"),
                    }
                } else if guard["toUnix"] == through+60 { previous.max(2) } else { previous };
                assert_eq!(guard["previous"],json!({"epoch":"fixture","revision":expected.to_string()}));
                assert_eq!(guard["fromUnix"],if tied {tie_start} else {shift+2880});
            }
            // Same half-open overlap rule as market-data readGuards: two appends, then a prefix repair.
            let overlap = guard["previous"]["revision"].as_str().is_some_and(|s| {
                let previous = s.parse::<u8>().unwrap();
                [(2,through),(3,through+60),(4,signal_open)].into_iter().any(|(r,at)|
                    previous < r && r <= rev && at < guard["toUnix"].as_i64().unwrap() && at+60 > guard["fromUnix"].as_i64().unwrap())
            });
            let reject = overlap || (changed && guard["toUnix"]==anchor) || (tail_changed && guard["toUnix"]==if multi {through} else {advanced_at});
            let latest = match rev { 1 if !multi && (batch || gap==Some(16)) => page_end+1860, 1 => through-60, 2 => through, _ => second_end-60 };
            Json(json!({"checkedAt":"fixture","instruments":[{"instrumentId":id,"status":"known",
                "earliestStoredOpenTimeUnix":if tied {tie_start} else {shift+2880},"latestStoredOpenTimeUnix":if tied {anchor} else {latest},"candles":[],
                "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                "readGuard":{"status":if reject {"invalid"} else {"valid"},"token":token}}]}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = MarketDataClient::new(format!("http://{}",listener.local_addr().unwrap()),"fixture");
    let read = async {
        let end = init.anchor_close_unix;
        let source = VerifiedHistory::capture(&market,&instrument,end).await.unwrap().unwrap();
        assert_eq!(source.canonical_start,shift+2880);
        let from = source.canonical_start;
        let read_page = async || {
            let token = VerifiedHistory::verify_fixture(&market,&instrument,&source,None,from,end).await?;
            let page = market.chart_canonical_page(&CandlesQuery { instrument_id:id,from_unix:from,to_unix:end,
                after_unix:None,limit:Some(((end-from)/60) as u32) }).await.unwrap();
            assert!(page.next_cursor_unix.is_none());
            let confirmed = VerifiedHistory::verify_fixture(&market,&instrument,&source,Some(token),end,end).await?;
            assert_eq!(VerifiedHistory::snapshot(id,&confirmed).unwrap(),source.snapshot);
            Ok::<_,crate::WorkerError>(page)
        };
        let page = read_page().await.unwrap();
        fault.send(true).unwrap();
        assert!(read_page().await.unwrap_err().to_string().contains("triangle history changed or unproven"));
        let candles:Vec<_> = page.candles.into_iter().map(|r| {
            assert_eq!(r.instrument_id,id);
            let c = r.candle;
            SnapshotCandle { instrument_id:id,open_time_unix:c.open_time_unix,open:c.open,high:c.high,
                low:c.low,close:c.close,volume:c.volume,quote_turnover:c.quote_turnover }
        }).collect();
        let prefix:Vec<_> = exact_minutes(id,from,end,&candles).unwrap().map(|r| {
            let (at,row) = r.unwrap();
            (at,TriangleMinute::from(row.unwrap()))
        }).collect();
        assert_eq!(prefix.len(),12);
        (source,prefix)
    };
    let server = async move { axum::serve(listener,app).await };
    tokio::pin!(server);
    if multi {
        let check = async {
            let second = CatalogInstrument {id:id+100,symbol:"ZZZ".into(),..instrument.clone()};
            let build = async |holder:&live::WarmupLease, profile:&ActiveAdaptiveSlot, target:&CatalogInstrument| {
                let source = VerifiedHistory::capture(&market,target,anchor).await.unwrap().unwrap();
                let mut detector = TriangleDetector::new_directional::<B>(serde_json::from_value(profile.params.clone()).unwrap(),source.canonical_start).unwrap();
                let mut last = None;
                for i in 0..12 {
                    let at = source.canonical_start+i*60;
                    let row = if target.id==id { rows[i as usize] } else { rows[1] };
                    for raw in detector.step(at,Some(row)).unwrap() { last=Some(raw.close_time_unix); }
                }
                let token = VerifiedHistory::verify_fixture(&market,target,&source,None,anchor,anchor).await.unwrap();
                assert_eq!(VerifiedHistory::snapshot(target.id,&token).unwrap(),source.snapshot);
                let body = live::triangle_body(detector.encode_checkpoint(&source).unwrap(),gap,profile.generation_id,last);
                assert!(live::save_pending_triangle(pool,holder,target.id,&source,&body).await.unwrap());
                live::ActiveTriangleCheckpoint { catch_up_through:None,gap_minutes:gap,generation_id:profile.generation_id,control_revision:holder.config_revision,
                    watermark:anchor,algorithm_id:p.algorithm_id.clone(),instrument_id:target.id,source,cursor:anchor,emit_from:anchor+60,
                    winner:profile.params.clone(),body }
            };
            let database = race.unwrap().0;
            let first = build(lease,p,&instrument).await;
            let slow = build(lease,p,&second).await;
            let (at,bytes,source) = VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&first,advanced_at).await.unwrap();
            let old = live::start_triangle_scope_fixture(pool,database,p,lease,&first,&slow,at,&source,&bytes).await.unwrap();
            let mut winner = p.params.clone();
            winner["timeframes"] = json!(["1m"]);
            let (spec,outcome) = directional_outcome(p.spec.clone(),winner,setups_optimizer::TrendMode::Mean,false,gap);
            assert_eq!(spec,p.spec);
            let pending = triangle_handoff(pool,p,outcome).await;
            let stale = live::claim_directional_fixture(pool,&pending,"scope",anchor).await.unwrap().unwrap();
            let fast = build(&stale,&pending.profile,&instrument).await;
            let lag = build(&stale,&pending.profile,&second).await;
            assert!(live::release_pending_warmup(pool,&stale).await.unwrap());
            let holder = live::claim_directional_fixture(pool,&pending,"scope-retry",anchor).await.unwrap().unwrap();
            let (cursor,body,proof,raw) = VerifiedHistory::catch_up_triangle::<B>(&market,&instrument,&fast,at).await.unwrap();
            let mut reference = TriangleDetector::new_directional::<B>(serde_json::from_value(fast.winner.clone()).unwrap(),proof.canonical_start).unwrap();
            let mut previous = None;
            for (i,row) in rows.into_iter().enumerate() {
                for signal in reference.step(proof.canonical_start+i as i64*60,Some(row)).unwrap() {
                    previous=Some(signal.close_time_unix);
                }
            }
            assert_eq!(previous,Some(anchor));
            assert_eq!((cursor,&proof,raw),(at,&source,None));
            assert_eq!(body,live::triangle_body(reference.encode_checkpoint(&proof).unwrap(),gap,fast.generation_id,previous));
            let saved = live::replace_triangle_scope_fixture(pool,database,p,&old,&slow,&pending,&stale,&holder,&fast,&lag,&body,raw,&lag.body).await.unwrap();
            for (head,target,expected,last) in [(&saved[0],&instrument,&body,previous),(&saved[1],&second,&lag.body,None)] {
                let token = VerifiedHistory::verify_fixture(&market,target,&head.source,None,head.cursor,head.cursor).await.unwrap();
                assert_eq!(VerifiedHistory::snapshot(target.id,&token).unwrap(),head.source.snapshot);
                let (detector,seen) = live::triangle_parts(&head.body,gap,head.generation_id,head.source.canonical_start,head.cursor).unwrap();
                assert_eq!(seen,last);
                let restored = TriangleDetector::from_directional_checkpoint::<B>(detector,&head.source,&serde_json::from_value(head.winner.clone()).unwrap(),head.cursor).unwrap();
                assert_eq!(restored.next_open_at(),head.cursor);
                assert_eq!(&live::triangle_body(restored.encode_checkpoint(&head.source).unwrap(),gap,head.generation_id,seen),expected);
            }
            let [mut peer,mut waiting] = saved;
            let mut active = pending.profile;
            let swap = batch && race.unwrap().1;
            let mut reference = TriangleDetector::new_directional::<B>(serde_json::from_value(waiting.winner.clone()).unwrap(),waiting.source.canonical_start).unwrap();
            let mut last = None;
            let mut i = 0;
            for count in if batch { &[1000,1000,16][..] } else { &[16][..] } {
                assert!(VerifiedHistory::restore_active_triangle::<B>(&market,&second,&waiting).await.is_err());
                if waiting.catch_up_through.is_some() {
                    assert!(VerifiedHistory::catch_up_triangle::<B>(&market,&second,&waiting,through-60).await.unwrap_err()
                        .to_string().contains("invalid triangle catch-up frontier"));
                }
                if *count==16 {
                    tail_fault.send(true).unwrap();
                    assert!(VerifiedHistory::catch_up_triangle::<B>(&market,&second,&waiting,through).await.unwrap_err()
                        .to_string().contains("triangle history changed or unproven"));
                    tail_fault.send(false).unwrap();
                }
                let (end,body,proof,raw) = VerifiedHistory::catch_up_triangle::<B>(&market,&second,&waiting,through).await.unwrap();
                assert_eq!(end,waiting.cursor+count*60);
                while reference.next_open_at()<end {
                    let row = if i<12 {rows[1]} else {rows[i%16]};
                    for signal in reference.step(reference.next_open_at(),Some(row)).unwrap() {
                        last=Some(signal.close_time_unix);
                    }
                    i+=1;
                }
                assert_eq!(raw,last.filter(|&t| t>waiting.cursor));
                assert_eq!(body,live::triangle_body(reference.encode_checkpoint(&proof).unwrap(),gap,waiting.generation_id,last));
                waiting = live::join_triangle_fixture(pool,database,&active,&peer,&waiting,through,end,&proof,&body,raw).await.unwrap();
                if swap && end==anchor+1000*60 {
                    let stale_page = VerifiedHistory::catch_up_triangle::<B>(&market,&second,&waiting,through).await.unwrap();
                    let mut winner = active.params.clone();
                    winner["minCompressionPct"]=json!(100);
                    let (spec,outcome) = directional_outcome(active.spec.clone(),winner,setups_optimizer::TrendMode::Mean,false,gap);
                    assert_eq!(spec,active.spec);
                    let next = triangle_handoff(pool,&active,outcome).await;
                    let stale = live::claim_directional_fixture(pool,&next,"swap",anchor).await.unwrap().unwrap();
                    let fast = build(&stale,&next.profile,&instrument).await;
                    let lag = build(&stale,&next.profile,&second).await;
                    assert!(live::release_pending_warmup(pool,&stale).await.unwrap());
                    let holder = live::claim_directional_fixture(pool,&next,"swap-retry",anchor).await.unwrap().unwrap();
                    let (_,short,_,_) = VerifiedHistory::catch_up_triangle::<B>(&market,&instrument,&fast,peer.cursor).await.unwrap();
                    let (cursor,lag_bytes,lag_source,lag_raw) = VerifiedHistory::catch_up_triangle::<B>(&market,&second,&lag,end).await.unwrap();
                    live::reject_unready_triangle_fixture(pool,database,&active,&peer,&waiting,&next.profile,&holder,&fast,&lag,&short,&lag_bytes).await.unwrap();
                    let (w,bytes,source) = VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&peer,end).await.unwrap();
                    peer = live::advance_joined_triangle_fixture(pool,database,&active,&peer,w,&source,&bytes).await.unwrap();
                    let (at,fast_bytes,fast_source,fast_raw) = VerifiedHistory::catch_up_triangle::<B>(&market,&instrument,&fast,w).await.unwrap();
                    assert_eq!((at,cursor,fast_source,lag_source,lag_raw),(w,w,source,proof,None));
                    assert!(last.is_some());
                    let [ready,resumed] = live::replace_triangle_scope_fixture(pool,database,&active,&peer,&waiting,&next,&stale,&holder,
                        &fast,&lag,&fast_bytes,fast_raw,&lag_bytes).await.unwrap();
                    live::stale_triangle_page_fixture(pool,database,&active,&waiting,&stale_page).await.unwrap();
                    assert_eq!((resumed.cursor,resumed.watermark,resumed.catch_up_through),(w,w,Some(through)));
                    assert_ne!(resumed.winner,waiting.winner);
                    reference = TriangleDetector::new_directional::<B>(serde_json::from_value(resumed.winner.clone()).unwrap(),resumed.source.canonical_start).unwrap();
                    for j in 0..i {
                        let row = if j<12 {rows[1]} else {rows[j%16]};
                        assert!(reference.step(reference.next_open_at(),Some(row)).unwrap().is_empty());
                    }
                    last=None;
                    assert_eq!(resumed.body,live::triangle_body(reference.encode_checkpoint(&resumed.source).unwrap(),gap,resumed.generation_id,last));
                    active=next.profile;
                    peer=ready;
                    waiting=resumed;
                }
            }
            assert_eq!(last,(!swap).then_some(through-120));
            let joined = waiting;
            let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&second,&joined).await.unwrap();
            assert_eq!(restored.encode_checkpoint(&joined.source).unwrap(),reference.encode_checkpoint(&joined.source).unwrap());
            revision.send(2).unwrap();
            let (next,bytes,source) = VerifiedHistory::prepare_active_page::<B>(&market,&second,&joined,through+60).await.unwrap();
            assert!(reference.step(through,Some(rows[12])).unwrap().is_empty());
            assert_eq!(bytes,live::triangle_body(reference.encode_checkpoint(&source).unwrap(),gap,joined.generation_id,last));
            let advanced = live::advance_joined_triangle_fixture(pool,database,&active,&joined,next,&source,&bytes).await.unwrap();
            let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&second,&advanced).await.unwrap();
            assert_eq!(restored.encode_checkpoint(&source).unwrap(),reference.encode_checkpoint(&source).unwrap());
            if !swap {
                expected_revision.send(2).unwrap();
                let cold = CatalogInstrument {id:id+200,symbol:"WAIT".into(),..instrument.clone()};
                let mut head = VerifiedHistory::capture_waiting_triangle::<B>(&market,&cold,&active,peer.watermark,through).await.unwrap().unwrap();
                assert!(head.body.is_empty());
                assert_eq!(head.cursor,shift+2880);
                let mut uninterrupted = TriangleDetector::new_directional::<B>(serde_json::from_value(active.params.clone()).unwrap(),head.cursor).unwrap();
                let mut previous = None;
                let mut index = 0;
                for count in if batch { &[1000,1000,28][..] } else { &[28][..] } {
                    assert!(VerifiedHistory::restore_active_triangle::<B>(&market,&cold,&head).await.is_err());
                    if *count==28 {
                        tail_fault.send(true).unwrap();
                        assert!(VerifiedHistory::catch_up_triangle::<B>(&market,&cold,&head,through).await.unwrap_err()
                            .to_string().contains("triangle history changed or unproven"));
                        tail_fault.send(false).unwrap();
                    }
                    let page = VerifiedHistory::catch_up_triangle::<B>(&market,&cold,&head,through).await.unwrap();
                    assert_eq!(page.0,head.cursor+count*60);
                    while uninterrupted.next_open_at()<page.0 {
                        for signal in uninterrupted.step(uninterrupted.next_open_at(),Some(rows[index%16])).unwrap() {
                            previous=Some(signal.close_time_unix);
                        }
                        index+=1;
                    }
                    assert_eq!(page.3,previous.filter(|&t| t>head.cursor));
                    assert_eq!(page.1,live::triangle_body(uninterrupted.encode_checkpoint(&page.2).unwrap(),gap,active.generation_id,previous));
                    let alternate;
                    let short;
                    let competing = if revise_signal {
                        assert!(!batch);
                        let earlier = through-4*60;
                        alternate = VerifiedHistory::capture_waiting_triangle::<B>(&market,&cold,&active,peer.watermark,earlier).await.unwrap().unwrap();
                        short = VerifiedHistory::catch_up_triangle::<B>(&market,&cold,&alternate,earlier).await.unwrap();
                        assert_eq!((short.0,short.3),(earlier,Some(anchor)));
                        Some((race.unwrap().1,&alternate,&short))
                    } else { None };
                    head=live::cold_triangle_fixture(pool,database,&active,[&peer,&advanced],&head,through,&page,competing).await.unwrap();
                }
                assert_eq!(previous,Some(through-120));
                assert!(head.emit_from>head.watermark+60);
                let (next,bytes,source) = VerifiedHistory::prepare_active_page::<B>(&market,&cold,&head,through+60).await.unwrap();
                assert!(uninterrupted.step(through,Some(rows[12])).unwrap().is_empty());
                assert_eq!(bytes,live::triangle_body(uninterrupted.encode_checkpoint(&source).unwrap(),gap,active.generation_id,previous));
                let saved = live::advance_joined_triangle_fixture(pool,database,&active,&head,next,&source,&bytes).await.unwrap();
                let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&cold,&saved).await.unwrap();
                assert_eq!(restored.encode_checkpoint(&source).unwrap(),uninterrupted.encode_checkpoint(&source).unwrap());
                if !batch && !revise_signal {
                    revision.send(3).unwrap();
                    // Finish both guarded reads before opening the pair transaction.
                    let (a,signal) = if first_signal {
                        let (end,body,proof,raw) = VerifiedHistory::prepare_publication_fixture::<B>(&market,&instrument,&peer,page_end).await.unwrap();
                        assert_eq!((end,raw.open_time_unix,raw.close_time_unix),(page_end,signal_open,signal_open+60));
                        ((end,body,proof),Some(raw))
                    } else {
                        (VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&peer,peer.cursor+60).await.unwrap(),None)
                    };
                    let (b,other) = if both {
                        let (end,body,proof,raw) = VerifiedHistory::prepare_publication_fixture::<B>(&market,&second,&advanced,second_end).await.unwrap();
                        assert_eq!((end,raw.close_time_unix),(second_end,second_end-120));
                        ((end,body,proof),Some(raw))
                    } else {
                        (VerifiedHistory::prepare_active_page::<B>(&market,&second,&advanced,second_end).await.unwrap(),None)
                    };
                    assert_ne!(a.2.snapshot,peer.source.snapshot);
                    assert_ne!(b.2.snapshot,advanced.source.snapshot);
                    let heads = live::triangle_pair_fixture(pool,database,&active,&saved,(&peer,&a,signal.as_ref()),(&advanced,&b,other.as_ref()),expiry).await.unwrap();
                    for (head,target) in heads.iter().zip([&instrument,&second]) {
                        let detector = VerifiedHistory::restore_active_triangle::<B>(&market,target,head).await.unwrap();
                        assert_eq!(detector.next_open_at(),head.cursor);
                        let (bytes,_) = live::triangle_parts(&head.body,gap,head.generation_id,head.source.canonical_start,head.cursor).unwrap();
                        assert_eq!(detector.encode_checkpoint(&head.source).unwrap(),bytes);
                    }
                }
            }
        };
        tokio::select! { () = check => (), result = &mut server => panic!("loopback stopped: {result:?}") }
        return lease.clone();
    }
    if tied {
        let check = async {
            let source = VerifiedHistory::capture(&market,&instrument,anchor).await.unwrap().unwrap();
            assert_eq!(source.canonical_start,tie_start);
            let mut reference = TriangleDetector::new_directional(params,tie_start).unwrap();
            for i in 0..84 {
                let mut row = if i<70 { rows[i/5] } else { rows[i-70] };
                if i>=70 {
                    row.high = offset(row.high);
                    row.low = offset(row.low);
                    row.close = offset(row.close);
                    row.open = Some(row.close);
                }
                assert!(reference.step(tie_start+i as i64*60,Some(row)).unwrap().is_empty());
            }
            let bytes = wrap(reference.encode_checkpoint(&source).unwrap(),None);
            assert!(live::save_pending_triangle(pool,lease,id,&source,&bytes).await.unwrap());
            assert!(live::report_warmup(pool,lease,"ready",Some(anchor),None).await.unwrap());
            let old = live::rollback_first_triangle(pool,lease,p,id,&source,&bytes).await.unwrap().unwrap();
            let expected = reference.step(anchor,Some(wick)).unwrap();
            assert_eq!(expected.len(),2);
            assert_ne!(expected[0].figure.id,expected[1].figure.id);
            for (i,s) in expected.iter().enumerate() {
                assert_eq!(s.close_time_unix,tie_start+85*60);
                assert_eq!(p.params["timeframes"][i],s.figure.timeframe);
            }
            let (at,body,proof,signals) = VerifiedHistory::prepare_triangle_publication::<B>(&market,&instrument,&old,anchor+60).await.unwrap();
            assert_eq!(signals,expected);
            assert_eq!(body,wrap(reference.encode_checkpoint(&proof).unwrap(),Some(at)));
            let caught = VerifiedHistory::catch_up_triangle::<B>(&market,&instrument,&old,at).await.unwrap();
            assert_eq!(caught,(at,body.clone(),proof.clone(),gap.map(|_|at)));
            let head = live::triangle_page_fixture(pool,race.unwrap().0,p,lease,&old,&old,&proof,at,&body,&signals).await.unwrap();
            let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&head).await.unwrap();
            assert_eq!(restored.encode_checkpoint(&proof).unwrap(),reference.encode_checkpoint(&proof).unwrap());
        };
        tokio::select! { () = check => (), result = &mut server => panic!("loopback stopped: {result:?}") }
        return lease.clone();
    }
    let (source,prefix) = tokio::select! {
        result = read => result,
        result = &mut server => panic!("loopback stopped: {result:?}"),
    };
    let start = source.canonical_start.max(init.detector_from_open_unix);
    let mut warm = TriangleDetector::new_directional(params.clone(), start).unwrap();
    let mut reference = TriangleDetector::new_directional(params.clone(), source.canonical_start).unwrap();
    let mut recognized = Vec::new();
    for (i,&(open,row)) in prefix.iter().enumerate() {
        let candle = rows[i];
        let at = source.canonical_start + i as i64 * 60;
        let expected = reference.step(at,Some(candle)).unwrap();
        assert_eq!((open,row.open,row.high,row.low,row.close,row.volume),
            (at,candle.open,candle.high,candle.low,candle.close,candle.volume));
        let actual = warm.step(open,Some(row)).unwrap();
        assert_eq!(actual,expected);
        assert!(at + 60 <= init.anchor_close_unix);
        assert!(!actual.iter().any(|s| s.close_time_unix >= init.emit_from_close_unix));
        recognized.extend(actual);
    }
    assert_eq!(recognized.len(),1);
    assert_eq!(recognized[0].close_time_unix,init.anchor_close_unix);
    assert_eq!(recognized[0].direction,if B {RecommendationDirection::Long} else {RecommendationDirection::Short});
    assert_eq!(warm.next_open_at(),init.anchor_close_unix);
    let bytes = warm.encode_checkpoint(&source).unwrap();
    assert_eq!(bytes,reference.encode_checkpoint(&source).unwrap());
    let last = recognized.last().map(|s| s.close_time_unix);
    if gap.is_some() { assert!(!live::save_pending_triangle(pool,lease,id,&source,&bytes).await.unwrap()); }
    let bytes = wrap(bytes,last);
    assert!(live::save_pending_triangle(pool,lease,id,&source,&bytes).await.unwrap());
    assert!(live::save_pending_triangle(pool,lease,id,&source,&bytes).await.unwrap());
    drop(warm);
    // Same valid codec, winner, source and cursor, but different detector history.
    let mut other = TriangleDetector::new_directional(params.clone(),start).unwrap();
    for &(at,mut row) in &prefix {
        if at+60 == init.anchor_close_unix { row.high = Fixed::from_units(row.high.units()+Fixed::SCALE).unwrap(); }
        other.step(at,Some(row)).unwrap();
    }
    let changed = other.encode_checkpoint(&source).unwrap();
    assert_ne!(changed,bytes);
    TriangleDetector::from_directional_checkpoint(&changed,&source,&params,init.anchor_close_unix).unwrap();
    let changed = wrap(changed,last);
    assert!(!live::save_pending_triangle(pool,lease,id,&source,&changed).await.unwrap());
    let load = async |holder:&live::WarmupLease, instrument:i64| {
        live::read_pending_triangle(pool,holder,instrument).await.unwrap()
    };
    let mut wrong = lease.clone();
    wrong.generation_id = -1;
    assert!(load(&wrong,id).await.is_none());
    assert!(load(lease,id+1).await.is_none());
    let original = load(lease,id).await.unwrap();
    assert_eq!(original,(source.clone(),init.anchor_close_unix,bytes));
    assert!(live::release_pending_warmup(pool,lease).await.unwrap());
    // Reuse stale metadata so only the durable initializer can preserve the first anchor.
    let retry = live::claim_directional_fixture(pool,candidate,"retry",shift+7200).await.unwrap().unwrap();
    assert_eq!(&retry.initialization,init);
    assert!(retry.token > lease.token);
    assert!(load(lease,id).await.is_none());
    assert!(!live::save_pending_triangle(pool,lease,id,&source,&original.2).await.unwrap());
    assert!(live::save_pending_triangle(pool,&retry,id,&source,&original.2).await.unwrap());
    let mut foreign = source.clone();
    foreign.snapshot = format!("ft:{id}:fixture:2");
    let foreign_bytes = wrap(reference.encode_checkpoint(&foreign).unwrap(),last);
    assert!(!live::save_pending_triangle(pool,&retry,id,&foreign,&foreign_bytes).await.unwrap());
    let stored = load(&retry,id).await.unwrap();
    assert_eq!(stored,original);
    let (saved,cursor,body) = stored;
    assert_eq!(saved,source);
    assert_eq!(cursor,retry.initialization.anchor_close_unix);
    let decode = |bytes: &[u8]| live::triangle_parts(bytes,gap,p.generation_id,start,cursor).unwrap().0.to_vec();
    assert!(TriangleDetector::from_directional_checkpoint(&decode(&body),&foreign,&params,cursor).is_err());
    let assert_pending = async |status: &str, frontier: Option<i64>| {
        let state = sqlx::query_as::<_,(String,Option<i64>,Value,bool)>(
            "select s.pending_status,s.readiness_frontier,g.live_initialization,
                s.active_generation_id is null and s.live_watermark is null and s.status <> 'active'
                and not exists(select 1 from adaptive_live_checkpoints c where c.slot_id=s.id)
             from continuous_slots s join continuous_generations g on g.id=s.pending_generation_id
             where s.id=$1 and g.id=$2 and g.live_init_status='running'")
            .bind(retry.slot_id).bind(retry.generation_id).fetch_one(pool).await.unwrap();
        assert_eq!(state,(status.to_owned(),frontier,json!(init),true));
    };
    assert_eq!(retry.initialization.emit_from_close_unix,anchor+60);
    assert_pending("warming",None).await;
    let restore = async || {
        VerifiedHistory::verify_fixture(&market,&instrument,&saved,None,cursor,cursor).await?;
        Ok::<_,crate::WorkerError>(TriangleDetector::from_directional_checkpoint(&decode(&body),&saved,&params,cursor).unwrap())
    };
    tokio::select! {
        result = async {
            fault.send(true).unwrap();
            let err = restore().await.err().expect("invalid source must prevent restore");
            assert!(err.to_string().contains("triangle history changed or unproven"));
            assert_eq!(load(&retry,id).await.unwrap(),original);
            fault.send(false).unwrap();
            assert_pending("warming",None).await;
            let restored = restore().await.unwrap();
            let frontier = restored.next_open_at();
            assert_eq!(frontier,cursor);
            assert_eq!(frontier+60,retry.initialization.emit_from_close_unix);
            // A valid restore does not prove the prefix is still current at report time.
            let report = async |holder: &live::WarmupLease| {
                let token = VerifiedHistory::verify_fixture(&market,&instrument,&saved,None,frontier,frontier).await?;
                assert_eq!(VerifiedHistory::snapshot(id,&token).unwrap(),saved.snapshot);
                Ok::<_,crate::WorkerError>(live::report_warmup(pool,holder,"ready",Some(frontier),None).await.unwrap())
            };
            fault.send(true).unwrap();
            assert!(report(&retry).await.unwrap_err().to_string().contains("triangle history changed or unproven"));
            assert_pending("warming",None).await;
            fault.send(false).unwrap();
            assert!(!report(lease).await.unwrap());
            assert_pending("warming",None).await;
            assert!(report(&retry).await.unwrap());
            assert_pending("ready",Some(anchor)).await;
            // Re-read after ready; the earlier restore is not a promotion proof.
            let prepare = async |holder: &live::WarmupLease, profile: &ActiveAdaptiveSlot| {
                let (proof,at,bytes) = load(&retry,id).await.unwrap();
                assert_eq!(proof,saved);
                assert_eq!(at,frontier);
                let token = VerifiedHistory::verify_fixture(&market,&instrument,&proof,None,at,at).await?;
                assert_eq!(VerifiedHistory::snapshot(id,&token).unwrap(),proof.snapshot);
                let detector = TriangleDetector::from_directional_checkpoint(&decode(&bytes),&proof,&params,at).unwrap();
                assert_eq!(wrap(detector.encode_checkpoint(&proof).unwrap(),last),body);
                let next = detector.next_open_at();
                assert_eq!(next+60,anchor+60);
                Ok::<_,crate::WorkerError>(live::rollback_first_triangle(pool,holder,profile,id,&proof,&bytes).await.unwrap())
            };
            fault.send(true).unwrap();
            assert!(prepare(&retry,p).await.unwrap_err().to_string().contains("triangle history changed or unproven"));
            fault.send(false).unwrap();
            assert!(prepare(lease,p).await.unwrap().is_none());
            let mut stale = p.clone();
            stale.study_id += 1;
            assert!(prepare(&retry,&stale).await.unwrap().is_none());
            let mut multiple = p.clone();
            multiple.spec["instruments"].as_array_mut().unwrap().push(json!({"exchange":"test","category":"linear","symbol":"OTHER"}));
            assert!(prepare(&retry,&multiple).await.unwrap().is_none());
            let mut shifted = retry.clone();
            shifted.initialization.emit_from_close_unix += 60;
            assert!(prepare(&shifted,p).await.unwrap().is_none());
            assert!(live::rollback_first_triangle(pool,&retry,p,id,&saved,&changed).await.unwrap().is_none());
            assert!(live::rollback_first_triangle(pool,&retry,p,id,&foreign,&foreign_bytes).await.unwrap().is_none());
            setups_db::settings_set(pool,"live",&json!({"enabled":false})).await.unwrap();
            assert!(live::rollback_first_triangle(pool,&retry,p,id,&saved,&body).await.unwrap().is_none());
            setups_db::settings_set(pool,"live",&json!({"enabled":true})).await.unwrap();
            sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state)
                values($1,'test/linear/EXISTING',$2,'{}')").bind(retry.slot_id).bind(retry.generation_id)
                .execute(pool).await.unwrap();
            assert!(prepare(&retry,p).await.unwrap().is_none());
            assert_eq!(sqlx::query("delete from adaptive_live_checkpoints where slot_id=$1 and instrument_key='test/linear/EXISTING'
                and generation_id=$2 and state='{}'").bind(retry.slot_id).bind(retry.generation_id)
                .execute(pool).await.unwrap().rows_affected(),1);
            assert_pending("ready",Some(anchor)).await;
            let mut active = prepare(&retry,p).await.unwrap().unwrap();
            assert_pending("ready",Some(anchor)).await;
            assert!(!sqlx::query_scalar::<_,bool>("select exists(select 1 from triangle_active_checkpoints where slot_id=$1)")
                .bind(retry.slot_id).fetch_one(pool).await.unwrap());
            assert_eq!(load(&retry,id).await.unwrap(),original);
            assert_eq!((active.cursor,active.emit_from),(anchor,anchor+60));
            assert_eq!(active.winner,p.params);
            drop(restored);
            fault.send(true).unwrap();
            let err = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&active).await.err().unwrap();
            assert!(err.to_string().contains("triangle history changed or unproven"));
            fault.send(false).unwrap();
            let winner = active.winner.clone();
            active.winner["signalMode"] = json!("retest");
            assert!(VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&active).await.is_err());
            active.winner = winner;
            let detector = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&active).await.unwrap();
            assert_eq!(detector.encode_checkpoint(&active.source).unwrap(),reference.encode_checkpoint(&source).unwrap());
            assert_eq!(detector.next_open_at(),cursor);
            drop(detector);
            tail_fault.send(true).unwrap();
            let err = VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&active,advanced_at+1).await.unwrap_err();
            assert!(err.to_string().contains("triangle history changed or unproven"));
            tail_fault.send(false).unwrap();
            let (next,bytes,proof) = VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&active,advanced_at+1).await.unwrap();
            assert_eq!(proof,source);
            assert_eq!(next,advanced_at);
            for (i,&row) in rows[prefix.len()..].iter().enumerate() {
                assert!(reference.step(cursor+i as i64*60,Some(row)).unwrap().is_empty());
            }
            assert_eq!(bytes,wrap(reference.encode_checkpoint(&source).unwrap(),last));
            let advanced = live::rollback_triangle_advance(pool,&retry,p,&active,next,&bytes).await.unwrap();
            assert_eq!((advanced.cursor,advanced.watermark,advanced.emit_from),(advanced_at,anchor,anchor+60));
            assert_pending("ready",Some(anchor)).await;
            assert_eq!(load(&retry,id).await.unwrap(),original);
            tail_fault.send(true).unwrap();
            assert!(VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&advanced).await.is_err());
            tail_fault.send(false).unwrap();
            let warm = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&advanced).await.unwrap();
            assert_eq!(warm.next_open_at(),init.anchor_close_unix+4*60);
            assert_eq!(warm.encode_checkpoint(&source).unwrap(),reference.encode_checkpoint(&source).unwrap());

            // Repeat the five pivots at new timestamps without resetting the reference stream.
            let replay = |detector: &mut TriangleDetector| rows[..12].iter().enumerate()
                .flat_map(|(i,&row)| detector.step(advanced_at+i as i64*60,Some(row)).unwrap()).collect::<Vec<_>>();
            let expected = replay(&mut reference);
            assert_eq!(expected.len(),1,"{expected:?}");
            assert_eq!(expected[0].direction,if B {RecommendationDirection::Long} else {RecommendationDirection::Short});
            assert_eq!((expected[0].open_time_unix,expected[0].close_time_unix),(signal_open,shift+4440));
            let (before_signal,_,_) = VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&advanced,signal_open).await.unwrap();
            assert_eq!(before_signal,signal_open);
            for _ in 0..2 {
                let err = VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&advanced,page_end).await.unwrap_err();
                assert!(err.to_string().contains("active triangle page requires atomic publication"),"{err}");
                assert_eq!((advanced.cursor,advanced.watermark,advanced.emit_from),(advanced_at,anchor,anchor+60));
                assert_eq!(advanced.body,bytes);
                let mut again = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&advanced).await.unwrap();
                assert_eq!(again.next_open_at(),advanced_at);
                assert_eq!(replay(&mut again),expected);
            }
            if batch {
                let (database,_) = race.unwrap();
                let (end,body,proof,signals) = VerifiedHistory::prepare_triangle_publication::<B>(&market,&instrument,&advanced,page_end+1920).await.unwrap();
                assert_eq!(end,start+60*60);
                assert_eq!(proof,source);
                let mut continuous = expected;
                for i in 28..60 {
                    continuous.extend(reference.step(start+i*60,Some(rows[i as usize%16])).unwrap());
                }
                assert_eq!(signals,continuous);
                assert_eq!(signals.iter().map(|s| (s.close_time_unix-start)/60).collect::<Vec<_>>(),[26,42,58]);
                assert_eq!(body,wrap(reference.encode_checkpoint(&proof).unwrap(),Some(signals[2].close_time_unix)));
                let head = live::triangle_page_fixture(pool,database,p,&retry,&active,&advanced,&proof,end,&body,&signals).await.unwrap();
                let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&head).await.unwrap();
                assert_eq!(restored.next_open_at(),end);
                assert_eq!(restored.encode_checkpoint(&proof).unwrap(),reference.encode_checkpoint(&proof).unwrap());
                return;
            }
            publish.send(revise_signal).unwrap();
            let (end,body,proof,signal) = VerifiedHistory::prepare_publication_fixture::<B>(&market,&instrument,&advanced,page_end)
                .await.unwrap();
            let signal_revision = if revise_signal { 2 } else { 1 };
            let mut expected_source = source.clone();
            expected_source.snapshot = format!("ft:{id}:fixture:{signal_revision}");
            assert_eq!(proof,expected_source);
            assert_eq!(signal,expected[0]);
            assert_eq!(end,page_end);
            assert_eq!(body,wrap(reference.encode_checkpoint(&proof).unwrap(),Some(signal.close_time_unix)));
            let replacement = async |outcome: Value| {
                let pending = triangle_handoff(pool,p,outcome).await;
                let generation = pending.profile.generation_id;
                let stale = live::claim_directional_fixture(pool,&pending,"replacement",page_end).await.unwrap().unwrap();
                let winner: DirectionalTrianglesParams<B> = serde_json::from_value(pending.profile.params.clone()).unwrap();
                let mut warming = TriangleDetector::new_directional(winner,proof.canonical_start).unwrap();
                let mut last = None;
                for (i,&row) in rows.iter().chain(&rows[..12]).enumerate() {
                    for raw in warming.step(proof.canonical_start+i as i64*60,Some(row)).unwrap() {
                        last = Some(raw.close_time_unix);
                    }
                }
                assert_eq!(warming.next_open_at(),page_end);
                let token = VerifiedHistory::verify_fixture(&market,&instrument,&proof,None,page_end,page_end).await.unwrap();
                assert_eq!(VerifiedHistory::snapshot(id,&token).unwrap(),proof.snapshot);
                let bytes = live::triangle_body(warming.encode_checkpoint(&proof).unwrap(),gap,generation,last);
                assert!(live::save_pending_triangle(pool,&stale,id,&proof,&bytes).await.unwrap());
                assert!(live::release_pending_warmup(pool,&stale).await.unwrap());
                let holder = live::claim_directional_fixture(pool,&pending,"replacement-retry",page_end).await.unwrap().unwrap();
                let (origin,at,body) = live::read_pending_triangle(pool,&holder,id).await.unwrap().unwrap();
                assert_eq!((&origin,at,&body),(&proof,page_end,&bytes));
                let head = live::ActiveTriangleCheckpoint { catch_up_through:None,gap_minutes:gap,generation_id:generation,control_revision:holder.config_revision,
                    watermark:at,algorithm_id:p.algorithm_id.clone(),instrument_id:id,source:origin,cursor:at,emit_from:at+60,
                    winner:pending.profile.params.clone(),body };
                (pending,stale,holder,head,warming)
            };
            if let Some(minutes) = gap {
                let (database,_) = race.expect("cluster commit requires disposable database");
                assert_eq!(signal.close_time_unix-anchor,14*60);
                let saved = live::cluster_triangle_fixture(pool,database,p,Some((&retry,&active)),&advanced,&proof,end,&body,&signal,
                    i64::from(minutes<14)).await.unwrap();
                if minutes == 13 {
                    let issued: Value = sqlx::query_scalar("select recommendation from live_setups where algorithm_id=$1 and algorithm_version='1' and adaptive_slot_id=$2 and adaptive_generation_id=$3")
                        .bind(&p.algorithm_id).bind(p.slot_id).bind(p.generation_id).fetch_one(pool).await.unwrap();
                    assert_eq!(issued["direction"], if B { "long" } else { "short" });
                    for key in ["tpPct", "slPct"] {
                        assert_eq!(issued[key].as_f64().unwrap(), p.selected_cell[key].as_f64().unwrap());
                    }
                    assert_eq!(issued["timeShiftMinutes"], 3);
                    assert_eq!(issued["priceChangePct"], -0.25);
                    assert_eq!(issued["recommendedEntryAt"], signal.close_time_unix + 180);
                }
                let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&saved).await.unwrap();
                assert_eq!(restored.encode_checkpoint(&proof).unwrap(),reference.encode_checkpoint(&proof).unwrap());
                if minutes==16 {
                    // The candidate needs one more right bar than the incumbent for confirmation.
                    let mut params = p.params.clone();
                    params["rightBars"] = json!(2);
                    params["timeframes"] = json!(["1m"]);
                    let (spec,outcome) = directional_outcome(p.spec.clone(),params,setups_optimizer::TrendMode::Mean,false,gap);
                    assert_eq!(spec,p.spec);
                    let (pending,stale,holder,initial,mut warming) = replacement(outcome).await;
                    let generation = pending.profile.generation_id;
                    let previous = live::triangle_parts(&initial.body,gap,generation,start,end).unwrap().1;
                    assert_eq!(previous,Some(end-60));
                    // This is > gap from warmup but exactly gap from the suppressed close.
                    let (at,bytes,source,second) = VerifiedHistory::prepare_publication_fixture::<B>(&market,&instrument,&saved,end+960).await.unwrap();
                    assert_eq!(second.close_time_unix-signal.close_time_unix,minutes*60);
                    let head = live::cluster_triangle_fixture(pool,database,p,None,&saved,&source,at,&bytes,&second,0).await.unwrap();
                    assert_eq!(live::triangle_parts(&head.body,gap,p.generation_id,start,at).unwrap().1,Some(second.close_time_unix));
                    let mut late = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&head).await.unwrap();
                    assert_eq!(late.next_open_at(),at);
                    assert!(late.step(at,Some(rows[12])).unwrap().is_empty());
                    let late = wrap(late.encode_checkpoint(&source).unwrap(),Some(second.close_time_unix));
                    let (cursor,body,confirmed,raw) = VerifiedHistory::catch_up_triangle::<B>(&market,&instrument,&initial,at).await.unwrap();
                    assert_eq!((cursor,&confirmed,raw),(at,&source,Some(at-60)));
                    let advance = |detector: &mut TriangleDetector,from,to| (from..to).step_by(60)
                        .flat_map(|t| detector.step(t,Some(rows[((t-start)/60) as usize%16])).unwrap()).collect::<Vec<_>>();
                    let history = advance(&mut warming,end,at);
                    assert_eq!(history.len(),1);
                    assert_eq!(Some(history[0].close_time_unix),raw);
                    let mut cluster = setups_analytics::CausalCluster::new(minutes*60,previous).unwrap();
                    assert!(!cluster.observe_raw(history[0].close_time_unix).unwrap());
                    assert_eq!(body,live::triangle_body(warming.encode_checkpoint(&source).unwrap(),gap,generation,cluster.last_raw_close_unix()));
                    let saved = live::replace_triangle_fixture(pool,database,p,&head,&pending,&stale,&holder,&initial,&body,raw,&late).await.unwrap();
                    let resumed = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&saved).await.unwrap();
                    assert_eq!(resumed.encode_checkpoint(&source).unwrap(),warming.encode_checkpoint(&source).unwrap());
                    let (next,bytes,proof,third) = VerifiedHistory::prepare_publication_fixture::<B>(&market,&instrument,&saved,at+960).await.unwrap();
                    assert_eq!(advance(&mut warming,at,next),[third.clone()]);
                    assert!(third.close_time_unix-second.close_time_unix>minutes*60);
                    assert!(!cluster.observe_raw(third.close_time_unix).unwrap());
                    let final_head = live::cluster_triangle_fixture(pool,database,&pending.profile,None,&saved,&proof,next,&bytes,&third,0).await.unwrap();
                    assert_eq!(final_head.body,live::triangle_body(warming.encode_checkpoint(&proof).unwrap(),gap,generation,cluster.last_raw_close_unix()));
                }
                return;
            }
            let saved = live::rollback_triangle_publication(pool,&retry,p,&active,&advanced,&proof,end,&body,&signal).await.unwrap();
            expected_revision.send(signal_revision).unwrap();
            let resumed = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&saved).await.unwrap();
            assert_eq!(resumed.encode_checkpoint(&proof).unwrap(),body);
            assert_pending("ready",Some(anchor)).await;
            assert_eq!(load(&retry,id).await.unwrap(),original);
            if let Some((name,rollback_first)) = race {
                let durable = live::lost_triangle_ack_fixture(pool,name,rollback_first,&retry,p,&active,&advanced,&saved,&signal).await.unwrap();
                let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&durable).await.unwrap();
                assert_eq!(durable.source,proof);
                assert_eq!(restored.encode_checkpoint(&proof).unwrap(),body);
                let readback = async |profile: &ActiveAdaptiveSlot, expected: &live::ActiveTriangleCheckpoint| {
                    let mut tx = pool.begin().await.unwrap();
                    sqlx::query("set transaction isolation level repeatable read read only").execute(&mut *tx).await.unwrap();
                    assert_eq!(live::read_active_triangle(&mut tx,profile,id).await.unwrap().as_ref(),Some(expected));
                    let records = sqlx::query_scalar::<_,Value>("select jsonb_build_array(
                        (select jsonb_agg(l order by l.id) from live_setups l where adaptive_slot_id=$1),
                        (select jsonb_agg(o order by o.id) from adaptive_notification_outbox o where slot_id=$1))")
                        .bind(p.slot_id).fetch_one(&mut *tx).await.unwrap();
                    tx.rollback().await.unwrap();
                    records
                };
                let committed = readback(p,&durable).await;
                // Only seed the research result. Handoff, claim and progress use the real slot and lease.
                let replacement = if revise_signal {
                    let mut outcome = p.result.clone();
                    outcome["best"]["params"]["atrPeriod"] = json!(3);
                    Some(replacement(outcome).await)
                } else { None };
                if !revise_signal { revision.send(2).unwrap(); }
                let (next,prepared,proof) = VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&durable,page_end+60).await.unwrap();
                assert_eq!(next,page_end+60);
                assert_eq!(proof.snapshot,format!("ft:{id}:fixture:3"));
                assert!(reference.step(page_end,Some(rows[12])).unwrap().is_empty());
                assert_eq!(prepared,reference.encode_checkpoint(&proof).unwrap());
                assert_eq!(readback(p,&durable).await,committed);
                let appended = live::triangle_append_fixture(pool,name,p,&durable,&proof,next,&prepared,&reference).await.unwrap();
                expected_revision.send(3).unwrap();
                assert_eq!(readback(p,&appended).await,committed);
                let restored = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&appended).await.unwrap();
                assert_eq!(restored.next_open_at(),next);
                assert_eq!(restored.encode_checkpoint(&proof).unwrap(),prepared);

                let (owner,head) = if let Some((pending,stale,holder,anchor,mut warming)) = replacement {
                    // Re-read the same minute from the candidate's older anchor at revision 2.
                    expected_revision.send(2).unwrap();
                    let (at,bytes,confirmed,raw) = VerifiedHistory::catch_up_triangle::<B>(&market,&instrument,&anchor,next).await.unwrap();
                    assert_eq!((at,&confirmed),(next,&proof));
                    assert!(warming.step(page_end,Some(rows[12])).unwrap().is_empty());
                    assert_eq!(bytes,warming.encode_checkpoint(&proof).unwrap());
                    let mut late = restored;
                    assert!(late.step(next,Some(rows[13])).unwrap().is_empty());
                    let late = late.encode_checkpoint(&proof).unwrap();
                    let token = VerifiedHistory::verify_fixture(&market,&instrument,&confirmed,None,next,next).await.unwrap();
                    assert_eq!(VerifiedHistory::snapshot(id,&token).unwrap(),proof.snapshot);
                    let saved = live::replace_triangle_fixture(pool,name,p,&appended,&pending,&stale,&holder,&anchor,&bytes,raw,&late).await.unwrap();
                    let resumed = VerifiedHistory::restore_active_triangle::<B>(&market,&instrument,&saved).await.unwrap();
                    assert_eq!(resumed.encode_checkpoint(&proof).unwrap(),bytes);
                    assert_eq!(readback(&pending.profile,&saved).await,committed);
                    (pending.profile,saved)
                } else { (p.clone(),appended) };
                // The next GET changes the already consumed prefix after the append committed.
                let scan = async || VerifiedHistory::prepare_active_page::<B>(&market,&instrument,&head,next+60).await;
                let err = scan().await.unwrap_err();
                assert_eq!(*revision.borrow(),4);
                assert!(err.to_string().contains("triangle history changed or unproven"),"{err}");
                assert_eq!(readback(&owner,&head).await,committed);
                let err = VerifiedHistory::verify_fixture(&market,&instrument,&proof,None,next,next).await.unwrap_err();
                assert!(err.to_string().contains("triangle history changed or unproven"),"{err}");
                let err = scan().await.unwrap_err();
                assert!(err.to_string().contains("triangle history changed or unproven"),"{err}");
                assert_eq!(readback(&owner,&head).await,committed);
            }
        } => result,
        result = &mut server => panic!("loopback stopped: {result:?}"),
    };
    retry
}

#[cfg(feature = "replay-test-support")]
fn directional_rows<const B: bool>() -> [setups_indicators::TriangleMinute;16] {
    use setups_indicators::{Fixed, TriangleMinute};
    // Mirrored five-pivot fixture from the detector tests, with confirmation at the anchor.
    [(72,68,70),(102,98,100),(120,98,100),(102,98,100),
        (102,80,100),(102,98,100),(120,98,100),(102,98,100),(102,88,100),(102,98,100),
        (120,98,100),(102,98,100),(145,98,100),(145,98,140),(145,139,140),(145,90,135)]
        .map(|(h,l,c)| {
        let (h,l,c) = if B {(h,l,c)} else {(200-l,200-h,200-c)};
        let f = |n:i128| Fixed::from_units(n * Fixed::SCALE).unwrap();
        TriangleMinute { open:Some(f(c)),high:f(h),low:f(l),close:f(c),volume:f(1) }
    })
}

#[cfg(feature = "replay-test-support")]
fn directional_winner() -> Value {
    json!({"signalMode":"recognition","timeframes":["2m","1m"],"atrPeriod":2,
        "leftBars":1,"rightBars":1,"minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20})
}

#[cfg(feature = "replay-test-support")]
type PendingPage = (setups_indicators::Identity,i64,Vec<u8>);

#[cfg(feature = "replay-test-support")]
async fn supervised_first_page<const B: bool>(pool:&PgPool, warmup:&Warmup,
    previous:Option<(&live::WarmupLease,&PendingPage)>, repair:bool) -> PendingPage {
    use axum::{Json, Router, extract::Query, routing::{get,post}};
    use crate::live::VerifiedHistory;
    use setups_detector::triangles::TriangleDetector;
    use setups_mdclient::{CandlesQuery,CatalogInstrument,MarketDataClient};
    use setups_optimizer::{SnapshotCandle,exact_minutes};
    let permit = warmup.supervisor.permit();
    let p = &warmup.pending.profile;
    let end = warmup.lease.initialization.anchor_close_unix;
    let from = end-12*60;
    let id = 42;
    let instrument = CatalogInstrument {id,exchange:"test".into(),category:"linear".into(),symbol:"ABC".into(),status:"active".into()};
    let rows = directional_rows::<B>();
    let restoring = previous.is_some();
    let through = end+4*60;
    let mut corrected = rows;
    corrected[13].close = rows[12].close;
    assert_ne!(corrected[13].close,rows[13].close);
    let (read,seen) = tokio::sync::watch::channel(0u8);
    let app = Router::new().route("/v1/candles",get(move |Query(q):Query<std::collections::HashMap<String,i64>>| {
        read.send_modify(|count| *count+=1);
        let count = *read.borrow();
        assert!(count==1 || (repair && count==2));
        let retry = count==2;
        let rows = if retry { corrected } else { rows };
        async move {
        let (start,stop,page) = if restoring { (end,through,&rows[12..]) } else { (from,end,&rows[..12]) };
        assert_eq!((q["instrumentId"],q["fromUnix"],q["toUnix"],q["limit"]),(id,start,stop,page.len() as i64));
        assert!(!q.contains_key("afterUnix"));
        let candles:Vec<_> = page.iter().enumerate().map(|(i,c)| json!({"instrumentId":id,"source":"fixture",
            "openTimeUnix":start+i as i64*60,"open":c.open.unwrap().to_string(),"high":c.high.to_string(),
            "low":c.low.to_string(),"close":c.close.to_string(),"volume":"1","quoteTurnover":"0"})).collect();
        Json(json!({"candles":candles,"nextCursorUnix":null}))
        }
    })).route("/v1/candles/tail-batch",post(move |Json(body):Json<Value>| {
        let reads = *seen.borrow();
        async move {
        let guard = &body["readGuards"][0];
        let extended = restoring && reads>0 && !(repair && reads==1 && guard["toUnix"]==end);
        let guarded_end = if extended { through } else { end };
        let token = json!({"epoch":"fixture","revision":if extended && reads==2 {"2"} else {"1"}});
        assert_eq!(guard["instrumentId"],id);
        assert!(!restoring || !guard["previous"].is_null());
        if !guard["previous"].is_null() {
            assert_eq!(guard["previous"],token);
            assert_eq!((&guard["fromUnix"],&guard["toUnix"]),(&json!(from),&json!(guarded_end)));
        }
        // Revision 2 repairs the second new minute while the page is in flight.
        let changed = repair && reads>0;
        let overlap = changed && guard["previous"]["revision"]=="1" && end+60 < guard["toUnix"].as_i64().unwrap()
            && end+120 > guard["fromUnix"].as_i64().unwrap();
        let token = if changed { json!({"epoch":"fixture","revision":"2"}) } else { token };
        Json(json!({"checkedAt":"fixture","instruments":[{"instrumentId":id,"status":"known",
            "earliestStoredOpenTimeUnix":from,"latestStoredOpenTimeUnix":if restoring {through-60} else {end-60},"candles":[],
            "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
            "readGuard":{"status":if overlap {"invalid"} else {"valid"},"token":token}}]}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = MarketDataClient::new(format!("http://{}",listener.local_addr().unwrap()),"fixture");
    if let Some((old,original)) = previous {
        let lease = permit.confirmed_lease(&warmup.lease).unwrap();
        assert!(live::read_pending_triangle(pool,old,id).await.unwrap().is_none());
        let saved = live::read_pending_triangle(pool,&lease,id).await.unwrap().unwrap();
        assert_eq!(&saved,original);
        let (source,cursor,body) = &saved;
        assert_eq!(*cursor,end);
        let server = async move { axum::serve(listener,app).await };
        tokio::pin!(server);
        let token = tokio::select! {
            result = VerifiedHistory::verify_fixture(&market,&instrument,source,None,end,end) => result.unwrap(),
            result = &mut server => panic!("loopback stopped: {result:?}"),
        };
        assert_eq!(VerifiedHistory::snapshot(id,&token).unwrap(),source.snapshot);
        let (bytes,last) = live::triangle_parts(body,live::triangle_gap(&p.analytics).unwrap(),p.generation_id,source.canonical_start,end).unwrap();
        let params = serde_json::from_value::<setups_domain::triangles::DirectionalTrianglesParams<B>>(p.params.clone()).unwrap();
        let mut restored = TriangleDetector::from_directional_checkpoint(bytes,source,&params,end).unwrap();
        assert_eq!((restored.next_open_at(),last),(end,Some(end)));
        assert_eq!(restored.encode_checkpoint(source).unwrap(),bytes);
        assert!(!live::save_pending_triangle(pool,old,id,source,body).await.unwrap());
        permit.check().unwrap();
        assert!(live::save_pending_triangle(pool,&lease,id,source,body).await.unwrap());
        permit.check().unwrap();
        let read_page = async |token:setups_mdclient::TailReadToken| {
                let revision = token.revision.clone();
                let page = market.chart_canonical_page(&CandlesQuery { instrument_id:id,from_unix:*cursor,
                    to_unix:through,after_unix:None,limit:Some(4) }).await.unwrap();
                assert!(page.next_cursor_unix.is_none());
                assert_eq!(page.candles.len(),4);
                let expected = if revision=="2" { corrected[13] } else { rows[13] };
                assert_eq!(page.candles[1].candle.close,expected.close.to_string());
                let confirmed = VerifiedHistory::verify_fixture(&market,&instrument,source,Some(token),through,through).await?;
                assert_eq!(confirmed.revision,revision);
                Ok::<_,crate::WorkerError>((page,confirmed))
        };
        let page = tokio::select! {
            result = read_page(token) => result,
            result = &mut server => panic!("loopback stopped: {result:?}"),
        };
        let (page,confirmed) = match page {
            Err(error) if repair => {
                assert!(error.to_string().contains("triangle history changed or unproven"),"{error}");
                permit.confirmed_lease(&warmup.lease).unwrap();
                assert_eq!(restored.next_open_at(),*cursor);
                assert_eq!(restored.encode_checkpoint(source).unwrap(),bytes);
                assert_eq!(live::read_pending_triangle(pool,&lease,id).await.unwrap().as_ref(),Some(original));
                tokio::select! {
                    result = async {
                        let retry = VerifiedHistory::verify_fixture(&market,&instrument,source,None,*cursor,*cursor).await.unwrap();
                        assert_eq!(retry.revision,"2");
                        permit.check().unwrap();
                        read_page(retry).await.unwrap()
                    } => result,
                    result = &mut server => panic!("loopback stopped: {result:?}"),
                }
            }
            result => {
                assert!(!repair,"extended guard accepted a repaired minute");
                result.unwrap()
            }
        };
        let mut current = source.clone();
        current.snapshot = VerifiedHistory::snapshot(id,&confirmed).unwrap();
        if repair { assert_ne!(current.snapshot,source.snapshot); } else { assert_eq!(current.snapshot,source.snapshot); }
        let rows = if repair { corrected } else { rows };
        let candles:Vec<_> = page.candles.into_iter().map(|r| {
            let c = r.candle;
            SnapshotCandle { instrument_id:r.instrument_id,open_time_unix:c.open_time_unix,open:c.open,
                high:c.high,low:c.low,close:c.close,volume:c.volume,quote_turnover:c.quote_turnover }
        }).collect();
        let mut minutes = exact_minutes(id,*cursor,through,&candles).unwrap();
        let mut reference = TriangleDetector::new_directional::<B>(params,from).unwrap();
        for (i,row) in rows.iter().enumerate() {
            let at = from+i as i64*60;
            let expected = reference.step(at,Some(*row)).unwrap();
            if at >= *cursor {
                permit.check().unwrap();
                let (open,candle) = minutes.next().unwrap().unwrap();
                assert_eq!(open,at);
                let candle = candle.unwrap();
                assert_eq!(candle.close,row.close);
                assert_eq!(restored.step(open,Some(candle.into())).unwrap(),expected);
            }
        }
        assert!(minutes.next().is_none());
        assert_eq!(restored.next_open_at(),through);
        assert_eq!(restored.encode_checkpoint(&current).unwrap(),reference.encode_checkpoint(&current).unwrap());
        permit.confirmed_lease(&warmup.lease).unwrap();
        assert_eq!(live::read_pending_triangle(pool,&lease,id).await.unwrap().as_ref(),Some(original));
        return saved;
    }
    let (at,body,source,last) = tokio::select! {
        result = async {
            permit.confirmed_lease(&warmup.lease).unwrap();
            let cold = VerifiedHistory::capture_waiting_triangle::<B>(&market,&instrument,p,end,end).await.unwrap().unwrap();
            assert_eq!(cold.cursor,from);
            permit.check().unwrap();
            VerifiedHistory::catch_up_triangle::<B>(&market,&instrument,&cold,end).await.unwrap()
        } => result,
        result = async { axum::serve(listener,app).await } => panic!("loopback stopped: {result:?}"),
    };
    assert_eq!((at,last),(end,Some(end)));
    let lease = permit.confirmed_lease(&warmup.lease).unwrap();
    assert!(live::save_pending_triangle(pool,&lease,id,&source,&body).await.unwrap());
    permit.progress();
    permit.check().unwrap();
    let saved = live::read_pending_triangle(pool,&lease,id).await.unwrap().unwrap();
    let mut reference = TriangleDetector::new_directional::<B>(serde_json::from_value(p.params.clone()).unwrap(),from).unwrap();
    let mut recognized = Vec::new();
    for (i,row) in rows[..12].iter().enumerate() {
        recognized.extend(reference.step(from+i as i64*60,Some(*row)).unwrap());
    }
    assert_eq!(recognized.len(),1);
    assert_eq!(recognized[0].close_time_unix,end);
    let expected = live::triangle_body(reference.encode_checkpoint(&source).unwrap(),live::triangle_gap(&p.analytics).unwrap(),p.generation_id,Some(end));
    assert_eq!(saved,(source,end,expected));
    saved
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_mixed_rotor_pg() {
    directional_rotor(RotorCase::Claims).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_mixed_rotor_pages_pg() {
    directional_rotor(RotorCase::MixedPages).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_worker_warmup_pg() {
    directional_rotor(RotorCase::Directional).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_partial_scope_pg() {
    directional_scope(DirectionalScope::Legacy).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_partial_scope_v2_pg() {
    directional_scope(DirectionalScope::MixedGeometry).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_geometry_promotion_pg() {
    directional_scope(DirectionalScope::Geometry).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_geometry_upgrade_pg() {
    directional_scope(DirectionalScope::Upgrade).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_geometry_tick_pg() {
    directional_scope(DirectionalScope::Tick).await;
}

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_geometry_latency_pg() {
    directional_scope(DirectionalScope::Latency).await;
}

#[cfg(feature = "replay-test-support")]
#[path = "../native/pending/strong_tests/search_probe.rs"]
mod search_probe;

#[cfg(feature = "replay-test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_geometry_shared_search_pg() {
    directional_scope(DirectionalScope::SharedSearch).await;
}

#[cfg(feature = "replay-test-support")]
enum DirectionalScope { Legacy, MixedGeometry, Geometry, Saved, Upgrade, Tick, Latency, SharedSearch }

#[cfg(feature = "replay-test-support")]
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn directional_saved_frames_pg() {
    directional_scope(DirectionalScope::Saved).await;
}

#[cfg(feature = "replay-test-support")]
async fn directional_scope(scope: DirectionalScope) {
    let geometry = !matches!(scope, DirectionalScope::Legacy);
    let mixed = matches!(scope,DirectionalScope::MixedGeometry);
    let upgrade = matches!(scope, DirectionalScope::Upgrade);
    use axum::{Json,Router,extract::Query,routing::{get,post}};
    use futures::FutureExt;
    use setups_domain::triangles::DirectionalTrianglesParams;
    use sqlx::Connection;
    let (mut admin,name,pool)=claim_database().await;
    let mut runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
    let saved_frames=matches!(scope,DirectionalScope::Saved);
    let period=if saved_frames {120} else {60};
    let history_seconds=if mixed {100*60} else if geometry {34*period} else {1200};
    let base=(chrono::Utc::now().timestamp()-history_seconds).div_euclid(period)*period;
    let start=base-1004*60;
    let latest=base+if geometry {32*period} else {600};
    let through=if geometry {latest+60} else {latest};
    let late_start=through+32*60;
    let end=if mixed {late_start+32*60} else {through};
    let (late,late_catalog)=tokio::sync::watch::channel(false);
    let catalog_state=late_catalog.clone();
    let tail_state=late_catalog.clone();
    let candle_state=late_catalog.clone();
    let ws=matches!(scope,DirectionalScope::SharedSearch) && std::env::var_os("TRIANGLE_WS_TEST_URL").is_some();
    let ready_only=ws && std::env::var("TRIANGLE_WS_READY_ONLY").as_deref()==Ok("1");
    let (port,market_port)=tokio::sync::watch::channel(0u16);
    let app=Router::new().route("/v1/instruments",get(move || {
        let connected=*catalog_state.borrow();
        async move {Json(json!({"instruments":if connected {vec![
            json!({"id":42,"exchange":"test","category":"linear","symbol":"READY","status":"active"}),
            json!({"id":43,"exchange":"test","category":"linear","symbol":"LATE","status":"active"})]
        } else {vec![json!({"id":42,"exchange":"test","category":"linear","symbol":"READY","status":"active"})]}}))}
    })).route("/v1/candles/tail-batch",post(move |Json(body):Json<Value>| {
        let connected=*tail_state.borrow();
        async move {
            let guards=body["readGuards"].as_array().unwrap();
            let instruments:Vec<_>=guards.iter().map(|guard| {
                let id=guard["instrumentId"].as_i64().unwrap();
                assert!(id==42 || id==43 && connected);
                let token=json!({"epoch":format!("partial{id}"),"revision":"1"});
                if !guard["previous"].is_null() {
                    assert_eq!(guard["previous"],token);
                    if saved_frames { assert!(guard["fromUnix"].as_i64().unwrap()>=start); }
                    else { assert_eq!(guard["fromUnix"],start); }
                }
                json!({"instrumentId":id,"status":"known","earliestStoredOpenTimeUnix":start,
                    "latestStoredOpenTimeUnix":end,"candles":[],
                    "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":"valid","token":token}})
            }).collect();
            Json(json!({"checkedAt":"partial-scope","instruments":instruments}))
        }
    })).route("/v1/aggregates/candles",get(move |Query(q):Query<std::collections::HashMap<String,String>>| async move {
        assert!(saved_frames && q["timeframe"]=="2m");
        let from=q["fromUnix"].parse::<i64>().unwrap();
        let to=q["toUnix"].parse::<i64>().unwrap();
        let candles=(from..to).step_by(120).take_while(|at|at+120<=to).take(q["limit"].parse().unwrap()).map(|at| {
            let mut candle=json!({"open":"100","high":"100","low":"100","close":"100","volume":"2","quoteTurnover":"200"});
            if (base..latest).contains(&at) {
                let n=((at-base)/120) as usize;
                let c=if n<16 {directional_rows::<true>()[n]} else {directional_rows::<false>()[n-16]};
                candle["open"]=json!(c.open.unwrap().to_string());
                candle["high"]=json!(c.high.to_string());
                candle["low"]=json!(c.low.to_string());
                candle["close"]=json!(c.close.to_string());
            }
            json!({"instrumentId":42,"timeframe":"2m","openTimeUnix":at,"endTimeUnix":at+120,
                "highTimeUnix":at,"lowTimeUnix":at,"timeClosed":true,"realComplete":true,"current":false,"quality":{},"candle":candle})
        }).collect::<Vec<_>>();
        Json(json!({"candles":candles,"heads":[],"snapshot":{"epoch":"partial42","revision":"1"},"checkedAt":"fixture"}))
    })).route("/v1/candles",get(move |Query(q):Query<std::collections::HashMap<String,i64>>| {
        let connected=*candle_state.borrow();
        let port=*market_port.borrow();
        async move {
            use axum::response::{IntoResponse,Redirect};
            let id=q["instrumentId"];
            let from=q["fromUnix"];
            let count=if saved_frames {(q["toUnix"]-from)/60} else {q["limit"]};
            assert!(id==42 || id==43 && connected);
            assert!(from>=start && (1..=1000).contains(&count) && from+count*60<=end);
            assert_eq!(q["toUnix"],from+count*60);
            if ws && from<latest && q["toUnix"]>base {
                assert!(port!=0 && from>=base && q["toUnix"]<=latest);
                let query=q.iter().map(|(k,v)|format!("{k}={v}")).collect::<Vec<_>>().join("&");
                return Redirect::temporary(&format!("http://127.0.0.1:{port}/v1/candles?{query}")).into_response();
            }
            let candles:Vec<_>=(0..count).map(|i| {
                let at=from+i*60;
                let mut row=json!({"instrumentId":id,"source":"partial-scope",
                    "openTimeUnix":at,"open":"100","high":"100","low":"100","close":"100",
                    "volume":"1","quoteTurnover":"0"});
                let fresh=mixed && id==43 && (late_start..end).contains(&at);
                if fresh || (!saved_frames && geometry && at>=base && at<latest) {
                    let n=((at-if fresh {late_start} else {base})/60) as usize;
                    let c=if n<16 {directional_rows::<true>()[n]} else {directional_rows::<false>()[n-16]};
                    row["open"]=json!(c.open.unwrap().to_string());
                    row["high"]=json!(c.high.to_string());
                    row["low"]=json!(c.low.to_string());
                    row["close"]=json!(c.close.to_string());
                }
                row
            }).collect();
            Json(json!({"candles":candles,"nextCursorUnix":null})).into_response()
        }
    }));
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market=MarketDataClient::new(format!("http://{}",listener.local_addr().unwrap()),"partial-scope");
    let server=tokio::spawn(async move {axum::serve(listener,app).await.unwrap()});
    let result=std::panic::AssertUnwindSafe(async {
        migrate_claim_database(&pool).await;
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let owner=continuous::ADMIN_OWNER;
        let mut upgrades=Vec::new();
        for (identity,direction) in [(DirectionalTrianglesParams::<true>::IDENTITY,"long"),
            (DirectionalTrianglesParams::<false>::IDENTITY,"short")] {
            continuous::configure(&pool,owner,identity.algorithm_id,&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
            let slot:i64=sqlx::query_scalar("select id from continuous_slots where owner_id=$1 and algorithm_id=$2")
                .bind(owner).bind(identity.algorithm_id).fetch_one(&pool).await.unwrap();
            assert!(matches!(continuous::profiles::set_permission(&pool,owner,identity.algorithm_id,true).await.unwrap(),
                continuous::profiles::PermissionOutcome::Saved));
            let version=if geometry {"2"} else {identity.version};
            let mut spec=json!({"algorithmId":identity.algorithm_id,"algorithmVersion":version,"direction":direction,
                "fromUnix":0,"seed":7,"algorithmParams":{},"instruments":[
                    {"exchange":"test","category":"linear","symbol":"READY"},
                    {"exchange":"test","category":"linear","symbol":"LATE"}]});
            if ready_only {spec["instruments"].as_array_mut().unwrap().truncate(1);}
            if !geometry || mixed {
                spec["instruments"].as_array_mut().unwrap().push(json!({"exchange":"test","category":"linear","symbol":"ABSENT"}));
            }
            let mut winner=directional_winner();
            if geometry {
                winner["timeframes"]=if saved_frames {json!(["2m","1m"])} else {json!(["1m"])};
                winner.as_object_mut().unwrap().extend(json!({"multiScale":true,"useWicks":true,
                    "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0}).as_object().unwrap().clone());
                spec["algorithmParams"]=winner.clone();
            }
            if upgrade {
                upgrades.push(directional_outcome(spec.clone(),winner,setups_optimizer::TrendMode::Mean,false,Some(12)));
                spec["algorithmVersion"]=json!("1");
                winner=directional_winner();
                spec["algorithmParams"]=winner.clone();
            }
            let (spec,outcome)=directional_outcome(spec,winner,setups_optimizer::TrendMode::Mean,false,Some(12));
            let study:i64=sqlx::query_scalar("insert into optimization_studies(owner_id,algorithm_id,status,spec,progress,origin)
                values($1,$2,'completed',$3,'{}','continuous') returning id")
                .bind(owner).bind(identity.algorithm_id).bind(&spec).fetch_one(&pool).await.unwrap();
            let generation:i64=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,study_id,
                config_revision,lease_token,status,phase,spec,result,accepted,execution_started_at,observation_cutoff)
                values($1,$2,$3,$4,1,1,'completed','completed',$5,$6,true,now(),180) returning id")
                .bind(owner).bind(identity.algorithm_id).bind(slot).bind(study).bind(spec).bind(outcome).fetch_one(&pool).await.unwrap();
            sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,$2,$3)")
                .bind(generation).bind(owner).bind(slot).execute(&pool).await.unwrap();
            assert_eq!(continuous::profiles::accept_handoffs(&pool,owner).await.unwrap(),1);
        }
        runtime.state.limits.warmup_pages_per_turn=1;
        let stopped=AtomicBool::new(false);
        let profiles=async ||continuous::active_adaptive_slots(&pool,owner).await.unwrap();
        let shared=matches!(scope, DirectionalScope::SharedSearch);
        if shared {runtime.try_extra=Some(|n,bytes| setups_api::resources::ComputeBudget::process().try_live_extra(n,bytes));}
        if shared || matches!(scope, DirectionalScope::Tick | DirectionalScope::Latency) {
            for _ in 0..24 {
                Box::pin(runtime.tick_at(&pool,&market,&stopped,base)).await.unwrap();
                if profiles().await.len()==2 {break;}
            }
            let active=profiles().await;
            assert_eq!(active.len(),2);
            if ready_only {
                for p in &active {
                    assert_eq!(p.live_readiness.len(),1);
                    assert_eq!(p.live_readiness[0].instrument_key,"test/linear/READY");
                    assert_eq!(p.live_readiness[0].status,"ready");
                }
            }
            if shared || matches!(scope, DirectionalScope::Latency) {
                use setups_api::controls::{ControlsState,controls_router};
                let key="local-latency-fixture";
                let auth=std::sync::Arc::new(setups_api::SessionAuth::new(&[key.into()]));
                let api=controls_router(std::sync::Arc::new(ControlsState {
                    pool:pool.clone(),auth:auth.clone(),
                    market_url:String::new(),market_key:String::new(),
                })).merge(setups_api::batches::batches_router(std::sync::Arc::new(setups_api::replay::ReplayState {
                    pool:pool.clone(),auth,market_url:String::new(),market_key:String::new(),limits:Default::default(),
                })));
                let socket=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let feed=format!("http://{}/v1/setups?limit=25&offset=0",socket.local_addr().unwrap());
                let url=format!("http://{}/v1/algorithms",socket.local_addr().unwrap());
                let client=reqwest::Client::builder().no_proxy().timeout(std::time::Duration::from_secs(5)).build().unwrap();
                let probe=async || {
                    let start=Instant::now();
                    let body=client.get(&url).header("x-api-key",key).send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
                    assert!(body["algorithms"].as_array().unwrap().len()>=2);
                    start.elapsed().as_micros()
                };
                let read=async || {
                    let start=Instant::now();
                    let count:i64=sqlx::query_scalar("select count(*) from live_setups").fetch_one(&pool).await.unwrap();
                    (start.elapsed().as_micros(),count)
                };
                let measure=async {
                    let mut samples=[Vec::new(),Vec::new(),Vec::new()];
                    use std::io::{BufRead,Write};
                    let mut bridge=ws.then(|| {
                        let mut child=std::process::Command::new("node").args(["--import","tsx","test/ws-triangle-fixture.ts"])
                            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"),"/../../../market-data"))
                            .env("TEST_DATABASE_URL",std::env::var("TRIANGLE_WS_TEST_URL").unwrap())
                            .stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).spawn().unwrap();
                        let mut lines=std::io::BufReader::new(child.stdout.take().unwrap()).lines();
                        port.send(lines.next().unwrap().unwrap().parse().unwrap()).unwrap();
                        (child,lines)
                    });
                    let search=if shared {Some(search_probe::start().await)} else {None};
                    use std::sync::{Arc,atomic::{AtomicI64,Ordering}};
                    let clock=AtomicI64::new(base);
                    let starts=std::sync::Mutex::new(Vec::new());
                    let stop=Arc::new(AtomicBool::new(false));
                    let notify=Arc::new(tokio::sync::Notify::new());
                    let mut scan=ws.then(|| {
                        let owner=std::mem::replace(&mut runtime,AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default()));
                        Box::pin(super::super::scan_loop(owner,pool.clone(),pool.clone(),market.clone(),stop.clone(),notify.clone(),|| {
                            starts.lock().unwrap().push(chrono::Utc::now().timestamp_millis());
                            clock.load(Ordering::SeqCst)
                        }))
                    });
                    let started=Instant::now();
                    for target in (base+60..=latest).step_by(60) {
                        let receipt=bridge.as_mut().map(|(child,lines)| {
                            let n=((target-base)/60-1) as usize;
                            let c=if n<16 {directional_rows::<true>()[n]} else {directional_rows::<false>()[n-16]};
                            let bar=json!({"start":(target-60)*1000,"open":c.open.unwrap().to_string(),"high":c.high.to_string(),"low":c.low.to_string(),"close":c.close.to_string()});
                            writeln!(child.stdin.as_mut().unwrap(),"{bar}").unwrap();
                            let saved:Value=serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
                            assert_eq!(saved["start"],bar["start"]);
                            assert_eq!(saved["id"],42);
                            saved
                        });
                        let dispatched=Instant::now();
                        starts.lock().unwrap().clear();
                        let advance=async {
                            let start=Instant::now();
                            clock.store(target,Ordering::SeqCst);
                            for _ in 0..if ws {500} else {4} {
                                if let Some(task)=scan.as_mut() {
                                    tokio::select! {
                                        _=task.as_mut()=>panic!("scan stopped early"),
                                        _=tokio::time::sleep(std::time::Duration::from_millis(10))=>{}
                                    }
                                } else {
                                    Box::pin(runtime.tick_at(&pool,&market,&stopped,target)).await.unwrap();
                                }
                                let mut tx=pool.begin().await.unwrap();
                                let mut ready=true;
                                for p in &active {
                                    let head=live::read_active_triangle(&mut tx,p,42).await.unwrap().unwrap();
                                    assert!(head.cursor<=target);
                                    ready &= head.cursor==target;
                                }
                                tx.commit().await.unwrap();
                                if ready {return start.elapsed().as_micros();}
                            }
                            panic!("missing checkpoint at {target}");
                        };
                        let mut first=None;
                        let mut absent=receipt.as_ref().map(|r|r["received"].as_i64().unwrap()).unwrap_or_default();
                        let observe=async {
                            loop {
                                let sent=chrono::Utc::now().timestamp_millis();
                                let page=client.get(&feed).header("x-api-key",key).send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
                                if let Some(row)=page["setups"].as_array().unwrap().iter().find(|r|r["closeTimeUnix"]==target) {
                                    first=Some((row["id"].as_i64().unwrap(),chrono::Utc::now().timestamp_millis()));
                                    return;
                                }
                                absent=sent;
                                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                            }
                        };
                        let measured=async {
                            tokio::pin!(advance);
                            tokio::select! {
                                tick=&mut advance=>tick,
                                _=observe, if ws=>advance.await,
                            }
                        };
                        let (tick,http,(db,_))=tokio::join!(measured,probe(),read());
                        let body=client.get(&feed).header("x-api-key",key).send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
                        let elapsed=dispatched.elapsed().as_micros();
                        let observed=chrono::Utc::now().timestamp_millis();
                        let rows=body["setups"].as_array().unwrap();
                        let saved:Vec<(i64,String,i64,i64)>=sqlx::query_as("select id::bigint,algorithm_id,adaptive_generation_id,extract(epoch from close_time)::bigint from live_setups")
                            .fetch_all(&pool).await.unwrap();
                        assert_eq!(rows.len(),saved.len());
                        for (id,algorithm,generation,close) in saved {
                            let row=rows.iter().find(|r|r["id"]==id).unwrap();
                            assert_eq!(row["algorithmId"],algorithm);
                            assert_eq!(row["algorithmVersion"],"2");
                            assert_eq!(row["adaptiveGenerationId"],generation);
                            assert_eq!(row["symbol"],"READY");
                            assert_eq!(row["closeTimeUnix"],close);
                            assert!(close<=target);
                            if close==target {eprintln!("dispatch_to_feed_us {algorithm} {elapsed}");}
                            if ws && close==target {
                                let entry=receipt.as_ref().unwrap();
                                assert_eq!(row["openTimeUnix"],entry["start"].as_i64().unwrap()/1000);
                                let received=entry["received"].as_i64().unwrap();
                                let (seen_id,seen)=first.unwrap_or((id,observed));
                                assert_eq!(seen_id,id);
                                assert!(received<=absent && absent<=seen && seen<=observed);
                                let passes:Vec<_>=starts.lock().unwrap().iter().map(|t|t-received).collect();
                                eprintln!("visibility_ms {algorithm} id={id} absent={} first={} both={} scan_starts={passes:?}",absent-received,seen-received,observed-received);
                                let ack=entry["ack"].as_i64().unwrap();
                                assert!(received<=ack && ack<=observed);
                                eprintln!("ws_to_feed_ms {algorithm} id={id} ack={} total={}",ack-received,observed-received);
                            }
                        }
                        for (series,value) in samples.iter_mut().zip([tick,http,db]) {series.push(value);}
                    }
                    let finished=Instant::now();
                    if let Some(task)=scan {
                        stop.store(true,Ordering::SeqCst);
                        notify.notify_one();
                        task.await;
                    }
                    if let Some((mut child,_))=bridge {assert!(child.wait().unwrap().success());}
                    if let Some(search)=search {
                        let checkpoints=search.await.unwrap();
                        let overlap=checkpoints.iter().filter(|(_,at)| (started..=finished).contains(at)).count();
                        assert!(overlap>0,"no search progress during live processing");
                        eprintln!("search checkpoints during live: {overlap}/{}",checkpoints.len());
                    }
                    for p in &active {
                        let count:i64=sqlx::query_scalar("select count(*) from live_setups where adaptive_generation_id=$1")
                            .bind(p.generation_id).fetch_one(&pool).await.unwrap();
                        assert_eq!(count,1);
                    }
                    for (label,mut series) in ["tick_readback","catalog","sql"].into_iter().zip(samples) {
                        series.sort_unstable();
                        assert_eq!(series.len(),32);
                        eprintln!("latency_us {label} n=32 p50={} p95={} max={}",series[15],series[30],series[31]);
                    }
                };
                tokio::select! {
                    result=axum::serve(socket,api).into_future()=>panic!("API stopped: {result:?}"),
                    _=measure=>(),
                }
                return;
            }
            for target in [base,latest] {
                if target==latest {
                    for _ in 0..4 {
                        Box::pin(runtime.tick_at(&pool,&market,&stopped,target)).await.unwrap();
                    }
                }
                let mut tx=pool.begin().await.unwrap();
                for p in &active {
                    assert_eq!(p.spec["algorithmVersion"],"2");
                    let head=live::read_active_triangle(&mut tx,p,42).await.unwrap().unwrap();
                    assert_eq!((head.cursor,head.emit_from),(target,base+60));
                    assert_eq!(head.winner,p.params);
                    let count:i64=sqlx::query_scalar("select count(*) from live_setups where adaptive_generation_id=$1")
                        .bind(p.generation_id).fetch_one(&mut *tx).await.unwrap();
                    assert_eq!(count,i64::from(target==latest));
                }
                tx.commit().await.unwrap();
            }
            return;
        }
        if geometry && !mixed {
            // Both mirrored events must still be eligible for the outbox rollback test.
            setups_db::settings_set(&pool,"notifications",&json!({"maxAgeSeconds":3600})).await.unwrap();
            let item=setups_mdclient::CatalogInstrument {id:42,exchange:"test".into(),category:"linear".into(),symbol:"READY".into(),status:"active".into()};
            if upgrade {
                for _ in 0..24 {
                    runtime.tick_at(&pool,&market,&stopped,base-60).await.unwrap();
                    if profiles().await.len()==2 {break;}
                }
                let old=profiles().await;
                assert_eq!(old.len(),2);
                for (spec,outcome) in upgrades {
                    let p=old.iter().find(|p|spec["algorithmId"]==p.algorithm_id).unwrap();
                    assert_eq!(p.spec["algorithmVersion"],"1");
                    let mut candidate=p.clone();
                    candidate.spec=spec;
                    triangle_handoff(&pool,&candidate,outcome).await;
                    let cohort=[std::sync::Arc::new(p.clone())];
                    let mut tx=pool.begin().await.unwrap();
                    assert_eq!(live::read_active_triangle(&mut tx,p,42).await.unwrap().unwrap().cursor,base-60);
                    tx.commit().await.unwrap();
                    // The ready member alternates with the missing instrument.
                    for _ in 0..2 {
                        runtime.advance_directional(&pool,&market,std::slice::from_ref(&item),&cohort,base,&stopped).await;
                    }
                    let mut tx=pool.begin().await.unwrap();
                    let head=live::read_active_triangle(&mut tx,p,42).await.unwrap().unwrap();
                    assert_eq!((head.cursor,head.winner),(base,p.params.clone()));
                    tx.commit().await.unwrap();
                }
            }
            let candidates=live::pending_adaptive_slots(&pool,owner).await.unwrap();
            assert_eq!(candidates.len(),2);
            let promote=async |runtime:&mut AdaptiveLiveRuntime,mut pending:live::PendingAdaptiveSlot,
                active:&[std::sync::Arc<ActiveAdaptiveSlot>],target:i64| {
                let lease=live::claim_directional_warmup_at(&pool,&pending,"ordinary",base).await.unwrap().unwrap();
                pending.profile.live_initialization=Some(lease.initialization.clone());
                let supervisor=supervision::Supervisor::start(&pool,&lease).unwrap();
                let started=Instant::now();
                runtime.warmup=Some(Warmup {pending,native:None,directional:Some(Default::default()),lease,supervisor,
                    plans:vec![],candidate_key:String::new(),cohort:Default::default(),barrier_attempts:0,
                    waiting:Default::default(),retired:Default::default(),started,progress_reported_at:started});
                for _ in 0..12 {
                    runtime.directional_tick(&pool,&pool,&market,std::slice::from_ref(&item),&stopped,Instant::now(),false,active,target).await.unwrap();
                    if runtime.warmup.is_none() {break;}
                }
                assert!(runtime.warmup.is_none());
            };
            for pending in candidates {
                let old=profiles().await.into_iter().filter(|p|p.slot_id==pending.profile.slot_id)
                    .map(std::sync::Arc::new).collect::<Vec<_>>();
                assert_eq!(old.len(),usize::from(upgrade));
                let generation=pending.profile.generation_id;
                promote(&mut runtime,pending,&old,base).await;
                if let Some(p)=old.first() {
                    let mut tx=pool.begin().await.unwrap();
                    assert!(live::read_active_triangle(&mut tx,p,42).await.unwrap().is_none());
                    tx.commit().await.unwrap();
                    assert!(profiles().await.iter().any(|a|a.slot_id==p.slot_id && a.generation_id==generation));
                }
            }
            let active=profiles().await;
            assert_eq!(active.len(),2);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&pool).await.unwrap(),0);
            for p in active {
                assert_eq!(p.spec["algorithmVersion"],"2");
                let mut tx=pool.begin().await.unwrap();
                let head=live::read_active_triangle(&mut tx,&p,42).await.unwrap().unwrap();
                tx.commit().await.unwrap();
                assert_eq!((head.cursor,head.watermark,head.emit_from),(base,base,base+60));
                assert_eq!(head.winner,p.params);
                async fn verify<const B:bool>(market:&MarketDataClient,item:&setups_mdclient::CatalogInstrument,head:&live::ActiveTriangleCheckpoint) {
                    crate::live::VerifiedHistory::verify_pending_triangle::<B>(market,item,head,"2").await.unwrap();
                    assert!(crate::live::VerifiedHistory::verify_pending_triangle::<B>(market,item,head,"1").await.is_err());
                }
                use crate::live::VerifiedHistory;
                let (at,bytes,source,signals)=match p.direction.as_str() {
                    "long"=>{
                        verify::<true>(&market,&item,&head).await;
                        VerifiedHistory::publication_page::<true>(&market,&item,&head,latest,"2").await.unwrap()
                    },
                    "short"=>{
                        verify::<false>(&market,&item,&head).await;
                        VerifiedHistory::publication_page::<false>(&market,&item,&head,latest,"2").await.unwrap()
                    },
                    _=>panic!("unexpected direction"),
                };
                assert_eq!(at,latest);
                assert!(!signals.is_empty(),"{}",p.direction);
                let mut bad=signals.clone();
                bad[0].quality=None;
                assert!(live::publish_triangle_page(&pool,&p,&head,&source,at,&bytes,&bad).await.is_err());
                let publish=async ||live::publish_triangle_page(&pool,&p,&head,&source,at,&bytes,&signals).await;
                sqlx::query("alter table adaptive_notification_outbox add constraint reject_test_page check(false) not valid").execute(&pool).await.unwrap();
                let error=publish().await.unwrap_err();
                assert!(error.to_string().contains("reject_test_page"),"{error:?}");
                sqlx::query("alter table adaptive_notification_outbox drop constraint reject_test_page").execute(&pool).await.unwrap();
                let read=async || {
                    let mut tx=pool.begin().await.unwrap();
                    let saved=live::read_active_triangle(&mut tx,&p,42).await.unwrap().unwrap();
                    tx.commit().await.unwrap();
                    saved
                };
                assert_eq!(read().await,head);
                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where adaptive_generation_id=$1").bind(p.generation_id).fetch_one(&pool).await.unwrap(),0);
                let cohort=[std::sync::Arc::new(p.clone())];
                for _ in 0..2 {
                    runtime.advance_directional(&pool,&market,std::slice::from_ref(&item),&cohort,latest,&stopped).await;
                }
                let saved=read().await;
                assert_eq!((saved.cursor,&saved.body),(at,&bytes));
                assert!(!publish().await.unwrap());
                let rows:Vec<(String,Value,Value)>=sqlx::query_as("select l.algorithm_version,l.details,o.payload->'raw'
                    from live_setups l join adaptive_notification_outbox o on o.setup_id=l.id where l.adaptive_generation_id=$1 order by l.id")
                    .bind(p.generation_id).fetch_all(&pool).await.unwrap();
                assert_eq!(rows,[("2".into(),json!(signals[0]),json!(signals[0]))]);
                let issued: Value = sqlx::query_scalar("select recommendation from live_setups where algorithm_id=$1 and adaptive_generation_id=$2 and adaptive_slot_id=$3")
                    .bind(&p.algorithm_id).bind(p.generation_id).bind(p.slot_id).fetch_one(&pool).await.unwrap();
                assert_eq!(issued["direction"], p.direction);
                for key in ["tpPct", "slPct"] {
                    assert_eq!(issued[key].as_f64().unwrap(), p.selected_cell[key].as_f64().unwrap());
                }
                assert_eq!(issued["timeShiftMinutes"], 3);
                assert_eq!(issued["priceChangePct"], 0.25);

                // Replay the incumbent's signal window silently with a distinct winner.
                let mut winner=p.params.clone();
                winner["minQuality"]=json!(1);
                let (_,outcome)=directional_outcome(p.spec.clone(),winner.clone(),setups_optimizer::TrendMode::Mean,false,Some(12));
                let pending=triangle_handoff(&pool,&p,outcome).await;
                let generation=pending.profile.generation_id;
                promote(&mut runtime,pending,&cohort,latest).await;
                let next=profiles().await.into_iter().find(|a|a.slot_id==p.slot_id).unwrap();
                assert_eq!(next.generation_id,generation);
                let mut tx=pool.begin().await.unwrap();
                assert!(live::read_active_triangle(&mut tx,&p,42).await.unwrap().is_none());
                let adopted=live::read_active_triangle(&mut tx,&next,42).await.unwrap().unwrap();
                tx.commit().await.unwrap();
                assert_eq!((adopted.cursor,adopted.watermark,adopted.emit_from),(latest,latest,through));
                assert_eq!(adopted.winner,winner);
                let (old_detector,_)=live::triangle_parts(&saved.body,saved.gap_minutes,saved.generation_id,start,latest).unwrap();
                let (_,last)=live::triangle_parts(&adopted.body,adopted.gap_minutes,generation,start,latest).unwrap();
                let foreign=live::triangle_body(old_detector.to_vec(),adopted.gap_minutes,generation,last);
                async fn check_swap<const B:bool>(market:&MarketDataClient,item:&setups_mdclient::CatalogInstrument,
                    mut adopted:live::ActiveTriangleCheckpoint,foreign:Vec<u8>) {
                    VerifiedHistory::verify_pending_triangle::<B>(market,item,&adopted,"2").await.unwrap();
                    adopted.body=foreign;
                    assert!(VerifiedHistory::verify_pending_triangle::<B>(market,item,&adopted,"2").await.is_err());
                }
                if p.direction=="long" {check_swap::<true>(&market,&item,adopted,foreign).await;}
                else {check_swap::<false>(&market,&item,adopted,foreign).await;}
                let replacement=[std::sync::Arc::new(next)];
                for _ in 0..2 {
                    runtime.advance_directional(&pool,&market,std::slice::from_ref(&item),&replacement,through,&stopped).await;
                }
                let mut tx=pool.begin().await.unwrap();
                let advanced=live::read_active_triangle(&mut tx,&replacement[0],42).await.unwrap().unwrap();
                tx.commit().await.unwrap();
                assert_eq!((advanced.cursor,advanced.emit_from),(through,through));
                assert_eq!(sqlx::query_scalar::<_,i64>("select adaptive_generation_id from live_setups where adaptive_slot_id=$1")
                    .bind(p.slot_id).fetch_all(&pool).await.unwrap(),[p.generation_id]);
            }
            return;
        }
        for _ in 0..24 {
            runtime.tick_at(&pool,&market,&stopped,base).await.unwrap();
            if profiles().await.len()==2 {break;}
        }
        let active=profiles().await;
        assert_eq!(active.len(),2,"both directional profiles must activate with a partial scope");
        for p in &active {
            assert!(matches!((p.algorithm_id.as_str(),p.direction.as_str()),
                ("triangles_bullish","long") | ("triangles_bearish","short")));
            assert_eq!(p.live_readiness.len(),3);
            let ready=p.live_readiness.iter().find(|r|r.instrument_key=="test/linear/READY").unwrap();
            let waiting=p.live_readiness.iter().find(|r|r.instrument_key=="test/linear/LATE").unwrap();
            assert_eq!((ready.status.as_str(),ready.publication_floor_close_unix),("ready",base));
            assert_eq!(waiting.status,"waiting");
            assert_eq!(waiting.reason.as_deref(),Some("not_listed"));
            assert_eq!(waiting.publication_floor_close_unix,base);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_active_checkpoints where slot_id=$1 and instrument_id=42")
                .bind(p.slot_id).fetch_one(&pool).await.unwrap(),1);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_active_checkpoints where slot_id=$1 and instrument_id=43")
                .bind(p.slot_id).fetch_one(&pool).await.unwrap(),0);
        }
        let first_target=if mixed {latest} else {base+180};
        for expected in 1..=2 {
            runtime.tick_at(&pool,&market,&stopped,first_target).await.unwrap();
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_active_checkpoints where instrument_id=42 and cursor_at=$1")
                .bind(first_target).fetch_one(&pool).await.unwrap(),expected,"one ready member per turn while LATE is absent");
        }
        for p in profiles().await {
            let waiting=p.live_readiness.into_iter().find(|r|r.instrument_key=="test/linear/LATE").unwrap();
            assert_eq!((waiting.status.as_str(),waiting.reason.as_deref()),("waiting",Some("not_listed")));
        }
        let publications=async || sqlx::query_as::<_,(Vec<i64>,i64,i64)>("select array(select id::bigint from live_setups order by id),
            (select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
            .fetch_one(&pool).await.unwrap();
        let before=publications().await;
        if mixed {
            assert_eq!(before.0.len(),2);
            for p in &active {
                assert_eq!(p.spec["algorithmVersion"],"2");
                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where adaptive_generation_id=$1")
                    .bind(p.generation_id).fetch_one(&pool).await.unwrap(),1);
            }
        } else {assert_eq!(before,(vec![],0,0));}
        late.send(true).unwrap();
        let final_target=if mixed {through} else {base+360};
        for _ in 0..48 {
            runtime.tick_at(&pool,&market,&stopped,final_target).await.unwrap();
            let current=profiles().await;
            let checkpoints=sqlx::query_scalar::<_,i64>("select count(*) from triangle_active_checkpoints where cursor_at=$1")
                .bind(final_target).fetch_one(&pool).await.unwrap();
            if current.len()==2 && current.iter().all(|p|p.live_readiness.iter().filter(|r|r.status=="ready").count()==2)
                && checkpoints==4 {break;}
        }
        let joined=profiles().await;
        assert_eq!(joined.len(),2);
        for p in &joined {
            assert_eq!(p.live_readiness.len(),3);
            for entry in &p.live_readiness {
                if entry.instrument_key=="test/linear/ABSENT" {
                    assert_eq!((entry.status.as_str(),entry.reason.as_deref()),("waiting",Some("not_listed")));
                } else {
                    assert_eq!(entry.status,"ready");
                }
            }
        }
        for p in &joined {
            let late=p.live_readiness.iter().find(|r|r.instrument_key=="test/linear/LATE").unwrap();
            assert_eq!(late.publication_floor_close_unix,final_target);
            assert_eq!(sqlx::query_as::<_,(i64,i64)>("select count(*),count(distinct (instrument_id,generation_id))
                from triangle_active_checkpoints where slot_id=$1 and cursor_at=$2")
                .bind(p.slot_id).bind(final_target).fetch_one(&pool).await.unwrap(),(2,2));
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_live_checkpoints where slot_id=$1")
                .bind(p.slot_id).fetch_one(&pool).await.unwrap(),2);
            let snapshot:String=sqlx::query_scalar("select source->>'snapshot' from triangle_active_checkpoints
                where slot_id=$1 and instrument_id=43").bind(p.slot_id).fetch_one(&pool).await.unwrap();
            assert_eq!(snapshot,"ft:43:partial43:1");
        }
        assert_eq!(publications().await,before);
        if mixed {
            for _ in 0..4 {runtime.tick_at(&pool,&market,&stopped,end).await.unwrap();}
            let after=publications().await;
            assert_eq!(after.0.len(),6);
            assert!(before.0.iter().all(|id|after.0.contains(id)));
            for p in &joined {
                let saved:Vec<(i64,Value)>=sqlx::query_as("select extract(epoch from close_time)::bigint,details->'figure' from live_setups
                    where adaptive_generation_id=$1 and symbol='LATE' order by close_time")
                    .bind(p.generation_id).fetch_all(&pool).await.unwrap();
                fn replay<const B:bool>(params:Value,gap:i64,start:i64,base:i64,latest:i64,final_target:i64,late_start:i64,end:i64)->Vec<(i64,Value)> {
                    let mut cluster=setups_analytics::CausalCluster::new(gap*60,None).unwrap();
                    use setups_detector::triangles::GeometryDetector;
                    let mut detector=GeometryDetector::<B>::new(&serde_json::from_value(params).unwrap(),start).unwrap();
                    let mut events=Vec::new();
                    let pattern:Vec<_>=directional_rows::<true>().into_iter().chain(directional_rows::<false>()).collect();
                    let mut flat=pattern[1];
                    flat.high=flat.close;
                    flat.low=flat.close;
                    for at in (start..end).step_by(60) {
                        let row=if at<base {flat} else if at<latest {pattern[((at-base)/60) as usize]}
                            else if at<late_start {flat} else {pattern[((at-late_start)/60) as usize]};
                        for signal in detector.step(at,Some(row)).unwrap() {
                            let first=cluster.observe_raw(signal.close_time_unix).unwrap();
                            if signal.close_time_unix>final_target {
                                eprintln!("late bullish={B} gap={gap} offset={} first={first} id={}",(signal.close_time_unix-late_start)/60,signal.figure.id);
                                if first {events.push((signal.close_time_unix,json!(signal.figure)));}
                            }
                        }
                    }
                    events
                }
                let run=if p.direction=="long" {replay::<true>} else {replay::<false>};
                assert_eq!(saved,run(p.params.clone(),live::triangle_gap(&p.analytics).unwrap().unwrap(),start,base,latest,final_target,late_start,end));
                assert_eq!(saved.len(),2);
                assert!(late_start<saved[0].0 && saved[0].0<saved[1].0);
                assert_eq!(saved[1].0,late_start+27*60);
            }
            for _ in 0..4 {runtime.tick_at(&pool,&market,&stopped,end).await.unwrap();}
            assert_eq!(publications().await,after);
        }
    }).catch_unwind().await;
    if runtime.shutdown_warmup(&pool).await.is_err() {let _=runtime.discard_warmup("partial_scope_cleanup").await;}
    server.abort();let _=server.await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&mut admin).await.unwrap();
    admin.close().await.unwrap();
    if let Err(panic)=result {std::panic::resume_unwind(panic);}
}

#[cfg(feature = "replay-test-support")]
enum RotorCase { Claims, Directional, MixedPages }

#[cfg(feature = "replay-test-support")]
async fn directional_rotor(case: RotorCase) {
    let worker_only = matches!(case, RotorCase::Directional);
    use futures::FutureExt;
    use setups_domain::{parameter_metadata::*, triangles::DirectionalTrianglesParams};
    use sqlx::Connection;
    let (mut admin, name, pool) = claim_database().await;
    let mut runtime = AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
    let result = std::panic::AssertUnwindSafe(async {
        migrate_claim_database(&pool).await;
        let owner = continuous::ADMIN_OWNER;
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let base = (chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;
        let order = [DirectionalTrianglesParams::<true>::IDENTITY, SPIKE_IDENTITY,
            DirectionalTrianglesParams::<false>::IDENTITY, RESISTANCE_SHORT_IDENTITY, SPIKE_DROP_IDENTITY];
        let mut generations = Vec::new();
        for (index,identity) in order.iter().enumerate() {
            if worker_only && !matches!(index,0|2) {continue;}
            let id = identity.algorithm_id;
            continuous::configure(&pool,owner,id,&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
            let slot:i64 = sqlx::query_scalar("select id from continuous_slots where owner_id=$1 and algorithm_id=$2")
                .bind(owner).bind(id).fetch_one(&pool).await.unwrap();
            let permission = continuous::profiles::set_permission(&pool,owner,id,true).await.unwrap();
            if id == "resistance_short" {
                assert!(matches!(permission, continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
                // Model a previously admitted native neighbour only in this disposable DB.
                assert_eq!(sqlx::query("update adaptive_live_permissions set enabled=true where owner_id=$1 and algorithm_id=$2 and not enabled")
                    .bind(owner).bind(id).execute(&pool).await.unwrap().rows_affected(),1);
                generations.push(crate::adaptive::resistance::tests::accepted(&pool,slot,"OTHER",false,base).await.generation_id);
                continue;
            }
            let mut spec = json!({"algorithmId":id,"algorithmVersion":identity.version,
                "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}]});
            let (spec,outcome) = if let Some(numeric) = numeric_parameters(id) {
                let (envelope,_,_,_,slot) = super::super::enrichment::tests::fixture();
                let mut rec = envelope.snapshot;
                rec.provenance.algorithm_id = id.into();
                rec.provenance.algorithm_version = identity.version.into();
                let params = (numeric.defaults)();
                spec["algorithmParams"] = json!(params);
                spec["analyticsParams"] = slot.analytics.clone();
                spec["analyticsParams"].as_object_mut().unwrap().remove("horizonMinutes");
                spec["direction"] = json!(rec.direction);
                spec["fromUnix"] = json!(rec.provenance.from_unix);
                spec["toUnix"] = json!(rec.provenance.to_unix);
                spec["seed"] = json!(rec.provenance.seed);
                spec["forecast"] = json!(rec.forecast);
                (spec,json!({"best":{"params":params,"analytics":slot.analytics},"selectedCell":slot.selected_cell,
                    "meanExpectancy":rec.mean_r,"recommendation":rec}))
            } else {
                spec["direction"] = json!(if id=="triangles_bullish" {"long"} else {"short"});
                spec["fromUnix"] = json!(0);
                spec["seed"] = json!(7);
                spec["algorithmParams"] = json!({});
                directional_outcome(spec,directional_winner(),setups_optimizer::TrendMode::Mean,false,Some(12))
            };
            let study:i64 = sqlx::query_scalar("insert into optimization_studies(owner_id,algorithm_id,status,spec,progress,origin) values($1,$2,'completed',$3,'{}','continuous') returning id")
                .bind(owner).bind(id).bind(&spec).fetch_one(&pool).await.unwrap();
            let generation:i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,study_id,config_revision,lease_token,status,phase,spec,result,accepted,execution_started_at,observation_cutoff) values($1,$2,$3,$4,1,1,'completed','completed',$5,$6,true,now(),180) returning id")
                .bind(owner).bind(id).bind(slot).bind(study).bind(spec).bind(outcome).fetch_one(&pool).await.unwrap();
            sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,$2,$3)")
                .bind(generation).bind(owner).bind(slot).execute(&pool).await.unwrap();
            assert_eq!(continuous::profiles::accept_handoffs(&pool,owner).await.unwrap(),1);
            generations.push(generation);
        }
        if worker_only {
            worker_warmup(&mut runtime,&pool,&generations,base).await;
            return;
        }
        if matches!(case, RotorCase::MixedPages) {
            mixed_pages(&mut runtime, &pool, &generations, base + 3600).await;
            return;
        }
        let roster = pending_candidates(live::pending_adaptive_slots(&pool,owner).await.unwrap(),
            AdaptiveLiveRuntime::native_pending_candidates(&pool).await.unwrap()).unwrap();
        assert_eq!(roster.len(),order.len());
        for (i,direction) in [(0,"long"),(2,"short")] {
            let p = roster[i].claim_metadata().profile;
            assert_eq!((p.algorithm_id.as_str(),p.direction.as_str(),p.generation_id),(order[i].algorithm_id,direction,generations[i]));
            assert_eq!(p.spec["algorithmVersion"],order[i].version);
            assert_eq!(p.params,p.result["best"]["params"]);
            assert!(p.live_initialization.is_none());
        }
        for i in [0,2] {
            assert!(matches!(continuous::profiles::set_permission(&pool,owner,order[i].algorithm_id,false).await.unwrap(),continuous::profiles::PermissionOutcome::Saved));
        }
        // Only three eligible profiles remain in the shared rotor.
        for (i,next) in [(1,1),(3,2),(4,0),(1,1),(3,2)] {
            let pending = live::pending_adaptive_slots(&pool,owner).await.unwrap();
            assert_eq!(pending.len(),2);
            runtime.refresh_warmup(&pool,&pool,pending,None,&[],&[],&[],base+3600,&AtomicBool::new(false)).await.unwrap();
            let warmup = runtime.warmup.as_ref().unwrap();
            assert_eq!(runtime.next_pending,next);
            assert_eq!((warmup.lease.algorithm_id.as_str(),warmup.lease.generation_id),(order[i].algorithm_id,generations[i]));
            assert_eq!(warmup.native.is_some(),i==3);
            assert_eq!(warmup.lease.attempt,1);
            for j in [0,2] {
                let state = snapshot(&pool,generations[j]).await;
                assert_eq!(state["generation"],generations[i]);
                assert_eq!(state["attempt"],0);
                assert!(state["deadline"].is_null() && state["initializer"].is_null());
            }
            assert!(runtime.shutdown_warmup(&pool).await.unwrap());
        }
        for i in [0,2] {
            assert!(matches!(continuous::profiles::set_permission(&pool,owner,order[i].algorithm_id,true).await.unwrap(),continuous::profiles::PermissionOutcome::Saved));
        }
        // Continue from the same rotor cursor in the expanded eligible set.
        let mut previous = BTreeMap::new();
        for target in [base+3600,base+7200] {
        for (i,next) in [(2,3),(3,4),(4,0),(0,1),(1,2)] {
            let pending = live::pending_adaptive_slots(&pool,owner).await.unwrap();
            runtime.refresh_warmup(&pool,&pool,pending,None,&[],&[],&[],target,
                &AtomicBool::new(false)).await.unwrap();
            assert_eq!(runtime.next_pending,next);
            let warmup = runtime.warmup.as_ref().unwrap();
            let lease = warmup.lease.clone();
            let permit = warmup.supervisor.permit().clone();
            assert_eq!(warmup.native.is_some(),i==3);
            let directional = warmup.native.is_none() && warmup.plans.is_empty();
            assert_eq!(directional,matches!(i,0|2));
            if directional {
                let p = &warmup.pending.profile;
                assert_eq!((&p.algorithm_id,p.slot_id,p.generation_id),(&lease.algorithm_id,lease.slot_id,lease.generation_id));
                assert_eq!(p.params,roster[i].profile().params);
                assert_eq!(p.live_initialization.as_ref(),Some(&lease.initialization));
                assert_eq!(lease.initialization,live::LiveInitialization {version:1,anchor_close_unix:base+3600,
                    detector_from_open_unix:0,emit_from_close_unix:base+3660});
            }
            assert_eq!((lease.algorithm_id.as_str(),lease.generation_id,lease.attempt),(order[i].algorithm_id,generations[i],1));
            let held = snapshot(&pool,generations[i]).await;
            assert_eq!(held["generation"],generations[i]);
            assert_eq!(held["attempt"],1);
            assert_eq!(held["owner"],runtime.worker);
            assert_eq!(held["token"],lease.token);
            if directional {
                permit.confirmed_lease(&lease).unwrap();
                let pending = live::pending_adaptive_slots(&pool,owner).await.unwrap();
                runtime.refresh_warmup(&pool,&pool,pending,None,&[],&[],&[],target+60,
                    &AtomicBool::new(false)).await.unwrap();
                let same = runtime.warmup.as_ref().unwrap();
                assert!(same.supervisor.permit().fixture_same_owner(&permit));
                assert_eq!(runtime.next_pending,next);
                assert_eq!((same.lease.attempt,same.lease.token,same.lease.attempt_deadline_unix,&same.lease.initialization),
                    (lease.attempt,lease.token,lease.attempt_deadline_unix,&lease.initialization));
                assert_eq!(same.pending.profile.live_initialization.as_ref(),Some(&lease.initialization));
                let old = previous.remove(&i);
                assert_eq!(old.is_some(),target>base+3600);
                let resume = old.as_ref().map(|(prior,prior_permit,page): &(live::WarmupLease,supervision::Permit,PendingPage)| {
                    assert!(lease.token>prior.token);
                    assert_eq!(lease.worker,prior.worker);
                    assert_eq!(lease.initialization,prior.initialization);
                    assert!(!permit.fixture_same_owner(prior_permit));
                    assert!(prior_permit.check().is_err());
                    (prior,page)
                });
                let read_page = async |repair| match same.pending.profile.direction.as_str() {
                    "long" => supervised_first_page::<true>(&pool,same,resume,repair).await,
                    "short" => supervised_first_page::<false>(&pool,same,resume,repair).await,
                    other => panic!("unexpected direction: {other}"),
                };
                let page = read_page(false).await;
                if resume.is_some() { assert_eq!(read_page(true).await,page); }
                if old.is_none() { previous.insert(i,(lease.clone(),permit.clone(),page)); }
                assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from live_setups),(select count(*) from adaptive_notification_outbox)")
                    .fetch_one(&pool).await.unwrap(),(0,0));
                let peer = roster[2-i].claim_metadata();
                assert!(live::claim_directional_fixture(&pool,&peer,"contender",base+3600).await.unwrap().is_none());
                assert_eq!(snapshot(&pool,peer.profile.generation_id).await["attempt"],0);
                assert_eq!(snapshot(&pool,generations[i]).await,held);
            }
            if i==0 {
                runtime.refresh_warmup(&pool,&pool,vec![],None,&[],&[],&[],base+3660,
                    &AtomicBool::new(true)).await.unwrap();
            } else {
                assert!(runtime.shutdown_warmup(&pool).await.unwrap());
            }
            assert!(runtime.warmup.is_none());
            assert!(permit.check().is_err());
            let released = snapshot(&pool,generations[i]).await;
            assert_eq!(released["attempt"],0);
            assert!(released["deadline"].is_null() && released["owner"].is_null() && released["generation"].is_null());
        }
        }
        assert!(previous.is_empty());
    }).catch_unwind().await;
    if runtime.shutdown_warmup(&pool).await.is_err() {
        let _ = runtime.discard_warmup("mixed_fixture_cleanup").await;
    }
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&mut admin).await.unwrap();
    admin.close().await.unwrap();
    if let Err(panic) = result { std::panic::resume_unwind(panic); }
}

#[cfg(feature = "replay-test-support")]
async fn mixed_pages(runtime: &mut AdaptiveLiveRuntime, pool: &PgPool, generations: &[i64], target: i64) {
    use axum::{Json, Router, extract::Query, routing::{get, post}};
    let start = move |id| target - if id == 42 { 2004 * 60 } else { 20_000 * 60 };
    let (reads, observed) = tokio::sync::watch::channel((0usize, 0i64, 0i64, 0i64));
    let app = Router::new()
        .route("/v1/instruments", get(|| async { Json(json!({"instruments":[
            {"id":42,"exchange":"test","category":"linear","symbol":"ABC","status":"active"},
            {"id":1,"exchange":"bybit","category":"linear","symbol":"TEST","status":"active"},
            {"id":2,"exchange":"bybit","category":"linear","symbol":"OTHER","status":"active"}]})) }))
        .route("/v1/candles/tail-batch", post(move |Json(body): Json<Value>| async move {
            let id = body["instrumentIds"][0].as_i64().unwrap();
            Json(json!({"checkedAt":"fixture","instruments":[{"instrumentId":id,"status":"known",
                "earliestStoredOpenTimeUnix":start(id),"latestStoredOpenTimeUnix":target-60,"candles":[],
                "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
        }))
        .route("/v1/candles", get(move |Query(q): Query<std::collections::HashMap<String,i64>>| {
            let id = q["instrumentId"];
            let from = q["fromUnix"].max(start(id));
            let end = q["toUnix"].min(from + q["limit"].min(1000) * 60);
            reads.send_modify(|state| *state = (state.0 + 1, id, from, end));
            async move {
                assert!(from < end && end <= target && end - from <= 5000 * 60);
                let candles: Vec<_> = (from..end).step_by(60).map(|t| json!({"instrumentId":q["instrumentId"],
                    "source":"fixture","openTimeUnix":t,"open":"100","high":"102","low":"98","close":"100",
                    "volume":"1","quoteTurnover":"1"})).collect();
                Json(json!({"candles":candles,"nextCursorUnix":(end < q["toUnix"]).then_some(end-60)}))
            }
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture");
    runtime.state.limits.warmup_pages_per_turn = 1;
    let run = async {
        assert_eq!(generations.len(), 5);
        // Round one exercises cancellation. In round two both triangles exhaust their own prefix.
        let mut native_cursors = BTreeMap::new();
        for round in 1..=2 {
            for (index, &generation) in generations.iter().enumerate() {
                let mut token = None;
                let mut previous = start(42);
                for tick in 1..=if index == 3 { 4 } else { 2 } {
                    let before = observed.borrow().0;
                    runtime.tick_at(pool, &market, &AtomicBool::new(false), target).await.unwrap();
                    let owner = runtime.warmup.as_ref().unwrap();
                    assert_eq!(owner.lease.generation_id, generation);
                    assert_eq!(runtime.next_pending, (index + 1) % generations.len());
                    assert_eq!(*token.get_or_insert(owner.lease.token), owner.lease.token);
                    let (count, id, from, end) = *observed.borrow();
                    let cursor = if let Some(native) = &owner.native {
                        let fields = native.fields();
                        assert_eq!(fields["confirmed_progress_pages"], tick);
                        let key = match id { 1 => "bybit/linear/TEST", 2 => "bybit/linear/OTHER", _ => unreachable!() };
                        previous = *native_cursors.entry(id).or_insert(start(id));
                        let next = live::resistance::load_progress(pool, generation, key).await.unwrap().unwrap().head.next_open_unix;
                        native_cursors.insert(id, next);
                        next
                    } else if let Some(progress) = &owner.directional {
                        progress.head.as_ref().unwrap().cursor
                    } else {
                        runtime.candidate_cursor(&owner.plans[0]).unwrap()
                    };
                    eprintln!("mixed round={round} id={} instrument={id} tick={tick} reads={} from={from} end={end} cursor={cursor}", owner.lease.algorithm_id, count-before);
                    assert_eq!(count-before, 1);
                    assert_eq!((from, cursor), (previous, end));
                    assert!(cursor > previous);
                    previous = cursor;
                    let held = snapshot(pool, generation).await;
                    assert_eq!(held["generation"], generation);
                    assert_eq!(held["owner"], runtime.worker);
                }
                let permit = runtime.warmup.as_ref().unwrap().supervisor.permit().clone();
                if round == 2 && matches!(index, 0 | 2) {
                    let before = observed.borrow().0;
                    runtime.tick_at(pool, &market, &AtomicBool::new(false), target).await.unwrap();
                    assert_eq!(*observed.borrow(), (before + 1, 42, previous, target));
                    let cursor: i64 = sqlx::query_scalar("select c.cursor_at from triangle_pending_checkpoints c
                        join continuous_slots s on s.pending_generation_id=c.generation_id where c.instrument_id=42 and c.generation_id=$1
                        and s.pending_status='ready' and s.readiness_frontier=c.cursor_at and s.active_generation_id is null")
                        .bind(generation).fetch_one(pool).await.unwrap();
                    assert!(cursor > previous);
                    assert_eq!(cursor, target);
                    // The single-page budget ends before promotion. The same
                    // supervised lease must remain valid until interrupted.
                    let lease=&runtime.warmup.as_ref().unwrap().lease;
                    assert_eq!(lease.generation_id,generation);
                    permit.confirmed_lease(lease).unwrap();
                }
                assert!(runtime.shutdown_warmup(pool).await.unwrap());
                assert!(runtime.warmup.is_none() && permit.check().is_err());
                assert_eq!((runtime.retained_history_epochs(),runtime.retained_profile_bytes()), (0,0));
                let released = snapshot(pool, generation).await;
                assert!(released["owner"].is_null() && released["generation"].is_null() && released["deadline"].is_null());
                assert_eq!(released["attempt"], 0);
            }
        }
        assert_eq!(native_cursors.len(), 2);
        assert_eq!(observed.borrow().0, 26);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from live_setups),(select count(*) from adaptive_notification_outbox)")
            .fetch_one(pool).await.unwrap(), (0,0));
    };
    tokio::select! {
        () = run => (),
        result = async { axum::serve(listener, app).await } => panic!("loopback stopped: {result:?}"),
    }
}

#[cfg(feature = "replay-test-support")]
async fn worker_warmup(runtime:&mut AdaptiveLiveRuntime,pool:&PgPool,generations:&[i64],base:i64) {
    // Avoid a large tick future temporary at every await site in this debug fixture.
    fn tick<'a>(runtime: &'a mut AdaptiveLiveRuntime, pool: &'a PgPool, market: &'a MarketDataClient,
        stopped: &'a AtomicBool, target: i64) -> impl std::future::Future<Output=Result<(),WorkerError>> + 'a {
        Box::pin(runtime.tick_at(pool,market,stopped,target))
    }
    use axum::{Json,Router,extract::Query,routing::{get,post}};
    use setups_detector::triangles::TriangleDetector;
    let start=base-1004*60;
    let replacement_step=1005*60;
    let replacement_limit=base+2040+2*replacement_step;
    setups_db::settings_set(pool,"notifications",&json!({"maxAgeSeconds":60})).await.unwrap();
    let (reads,observed)=tokio::sync::watch::channel(0usize);
    let (page_requests,requested)=tokio::sync::watch::channel((0i64,0i64));
    let (fault,reject)=tokio::sync::watch::channel(-1i64);
    let app=Router::new().route("/v1/instruments",get(||async {Json(json!({"instruments":[{
        "id":42,"exchange":"test","category":"linear","symbol":"ABC","status":"active"}]}))}))
        .route("/v1/candles/tail-batch",post(move |Json(body):Json<Value>| {
            let invalid=*reject.borrow();
            async move {
            let guard=&body["readGuards"][0];
            let token=json!({"epoch":"fixture","revision":"1"});
            assert_eq!(guard["instrumentId"],42);
            if !guard["previous"].is_null() {
                assert_eq!(guard["previous"],token);
                assert_eq!(guard["fromUnix"],start);
            }
            Json(json!({"checkedAt":"fixture","instruments":[{"instrumentId":42,"status":"known",
                "earliestStoredOpenTimeUnix":start,"latestStoredOpenTimeUnix":replacement_limit,"candles":[],
                "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                "readGuard":{"status":if guard["toUnix"]==invalid {"invalid"} else {"valid"},"token":token}}]}))
            }
        })).route("/v1/candles",get(move |Query(q):Query<std::collections::HashMap<String,i64>>| {
            reads.send_modify(|n|*n+=1);
            page_requests.send_replace((q["fromUnix"],q["limit"]));
            async move {
            let from=q["fromUnix"];
            let n=q["limit"];
            assert_eq!(q["instrumentId"],42);
            if from==base+360 || from==base+1080 {
                // Finish tracking the bullish figure before the mirrored recognition.
                let first=directional_rows::<true>();
                let second=directional_rows::<false>();
                let offset=(from-base-360) as usize/60;
                assert_eq!(n,if offset==0 {12} else {16});
                assert_eq!(q["toUnix"],from+n*60);
                let candles:Vec<_>=first.iter().chain(&second[..12]).skip(offset).take(n as usize).enumerate().map(|(i,c)|json!({"instrumentId":42,
                    "source":"fixture","openTimeUnix":from+i as i64*60,"open":c.open.unwrap().to_string(),"high":c.high.to_string(),
                    "low":c.low.to_string(),"close":c.close.to_string(),"volume":"1","quoteTurnover":"0"})).collect();
                return Json(json!({"candles":candles,"nextCursorUnix":null}));
            }
            assert!(from>=start && (1..=1000).contains(&n) && from+n*60<=replacement_limit);
            assert_eq!(q["toUnix"],from+n*60);
            let candles:Vec<_>=(0..n).map(|i|json!({"instrumentId":42,"source":"fixture","openTimeUnix":from+i*60,
                "open":"100","high":"102","low":"98","close":"100","volume":"1","quoteTurnover":"0"})).collect();
            Json(json!({"candles":candles,"nextCursorUnix":null}))
            }
        }));
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market=MarketDataClient::new(format!("http://{}",listener.local_addr().unwrap()),"fixture");
    let stopped=AtomicBool::new(false);
    runtime.state.limits.warmup_pages_per_turn=1;
    let run=async {
        assert_eq!(generations.len(),2);
        let permission=async |enabled:bool| {
            for identity in setups_domain::parameter_metadata::DIRECTIONAL_ALGORITHMS {
                assert!(matches!(continuous::profiles::set_permission(pool,continuous::ADMIN_OWNER,identity.algorithm_id,enabled).await.unwrap(),continuous::profiles::PermissionOutcome::Saved));
            }
        };
        for (index,&generation) in generations.iter().enumerate() {
            tick(runtime,pool,&market,&stopped,base).await.unwrap();
            let owner=runtime.warmup.as_ref().unwrap();
            assert_eq!(owner.lease.generation_id,generation);
            assert!(owner.native.is_none() && owner.plans.is_empty());
            let head=owner.directional.as_ref().unwrap().head.as_ref().unwrap();
            assert_eq!(head.cursor,start+60000);
            assert_eq!(head.winner,directional_winner());
            let permit=owner.supervisor.permit().clone();
            permit.confirmed_lease(&owner.lease).unwrap();
            assert!(live::read_pending_triangle(pool,&owner.lease,42).await.unwrap().is_none());
            let mut reference=if index==0 {
                TriangleDetector::new_directional::<true>(serde_json::from_value(head.winner.clone()).unwrap(),start)
            } else {
                TriangleDetector::new_directional::<false>(serde_json::from_value(head.winner.clone()).unwrap(),start)
            }.unwrap();
            let minute=directional_rows::<true>()[1];
            for i in 0..1004 {assert!(reference.step(start+i*60,Some(minute)).unwrap().is_empty());}
            let expected=live::triangle_body(reference.encode_checkpoint(&head.source).unwrap(),Some(12),generation,None);
            tick(runtime,pool,&market,&stopped,base+60).await.unwrap();
            // Interrupt after the last page, before the next turn can promote.
            assert!(runtime.shutdown_warmup(pool).await.unwrap());
            assert!(runtime.warmup.is_none() && permit.check().is_err());
            let row=sqlx::query_as::<_,(i64,Vec<u8>)>("select c.cursor_at,c.body from triangle_pending_checkpoints c
                join continuous_slots s on s.pending_generation_id=c.generation_id where c.instrument_id=42 and c.generation_id=$1
                and s.pending_status='ready' and s.readiness_frontier=c.cursor_at and s.active_generation_id is null")
                .bind(generation).fetch_one(pool).await.unwrap();
            assert_eq!(row,(base,expected));
            let released=snapshot(pool,generation).await;
            assert!(released["owner"].is_null() && released["generation"].is_null());
            assert_eq!(released["attempt"],0);
        }
        permission(false).await;
        let before=snapshot(pool,generations[0]).await;
        *runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
        tick(runtime,pool,&market,&stopped,base+120).await.unwrap();
        assert!(runtime.warmup.is_none());
        assert_eq!(snapshot(pool,generations[0]).await,before);
        permission(true).await;
        let profiles=async || continuous::active_adaptive_slots(pool,continuous::ADMIN_OWNER).await.unwrap();
        for count in 1..=2 {
            tick(runtime,pool,&market,&stopped,base+120).await.unwrap();
            assert_eq!(profiles().await.len(),count);
            assert!(runtime.warmup.is_none());
        }
        let position=async |p:&ActiveAdaptiveSlot| {
            let mut tx=pool.begin().await.unwrap();
            let old=live::read_active_triangle(&mut tx,p,42).await.unwrap().unwrap();
            tx.commit().await.unwrap();
            old
        };
        for _ in 0..2 {tick(runtime,pool,&market,&stopped,base+120).await.unwrap();}
        let initial=profiles().await;
        for (p,generation) in initial.iter().zip(generations) {
            assert_eq!(p.generation_id,*generation);
            let old=position(p).await;
            assert_eq!((old.watermark,old.cursor,old.emit_from),(base,base+120,base+60));
            assert_eq!(old.winner,directional_winner());
        }
        *runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
        permission(false).await;
        tick(runtime,pool,&market,&stopped,base+180).await.unwrap();
        assert_eq!(runtime.retained_history_epochs(),0);
        assert!(profiles().await.is_empty());
        permission(true).await;
        let mut winner=directional_winner();
        winner["timeframes"]=json!(["1m"]);
        for (i,p) in initial.iter().enumerate() {
            let target=base+180+i as i64*120;
            let old=position(p).await;
            let (_,outcome)=directional_outcome(p.spec.clone(),winner.clone(),setups_optimizer::TrendMode::Mean,false,Some(12));
            let pending=triangle_handoff(pool,p,outcome).await;
            // Hold the incumbent at its last proven minute. The candidate may
            // warm up, but a failed incumbent guard must never switch ownership.
            fault.send(old.cursor).unwrap();
            runtime.directional_cursor=i;
            tick(runtime,pool,&market,&stopped,target).await.unwrap();
            assert!(runtime.warmup.is_none());
            assert_eq!(position(p).await,old);
            let ready=live::pending_adaptive_slots(pool,continuous::ADMIN_OWNER).await.unwrap();
            assert_eq!(ready[0].warmup_status,"ready");
            assert_eq!(ready[0].readiness_frontier,Some(target));
            fault.send(-1).unwrap();
            for _ in 0..3 {
                tick(runtime,pool,&market,&stopped,target+60).await.unwrap();
                if profiles().await.iter().any(|a|a.generation_id==pending.profile.generation_id) {break;}
            }
            let next=profiles().await.into_iter().find(|a|a.slot_id==p.slot_id).unwrap();
            assert_eq!(next.generation_id,pending.profile.generation_id);
            let adopted=position(&next).await;
            assert_eq!(adopted.winner,winner);
            assert_eq!((adopted.cursor,adopted.watermark,adopted.emit_from),(target+60,target+60,target+120));
            assert!(runtime.warmup.is_none());
        }
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_pending_checkpoints").fetch_one(pool).await.unwrap(),0);
        for _ in 0..2 {tick(runtime,pool,&market,&stopped,base+360).await.unwrap();}
        // Fresh, aligned winners switch on the same tick as the final warmup page.
        winner["minCompressionPct"]=json!(25);
        for p in profiles().await {
            let (_,outcome)=directional_outcome(p.spec.clone(),winner.clone(),setups_optimizer::TrendMode::Mean,false,Some(12));
            let pending=triangle_handoff(pool,&p,outcome).await;
            tick(runtime,pool,&market,&stopped,base+360).await.unwrap();
            let next=profiles().await.into_iter().find(|a|a.slot_id==p.slot_id).unwrap();
            assert_eq!(next.generation_id,pending.profile.generation_id);
            assert_eq!(position(&next).await.winner,winner);
            assert!(runtime.warmup.is_none());
        }
        let long=profiles().await.remove(0);
        let before=position(&long).await;
        assert_eq!(before.cursor,base+360);
        let instrument=market.instruments().await.unwrap().remove(0);
        let signal=crate::live::VerifiedHistory::prepare_active_page::<true>(&market,&instrument,&before,base+1080).await.unwrap_err();
        assert!(signal.to_string().contains("requires atomic publication"),"{signal}");
        permission(false).await;
        runtime.directional_cursor=0;
        tick(runtime,pool,&market,&stopped,base+1080).await.unwrap();
        permission(true).await;
        assert_eq!(position(&long).await,before);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from live_setups),(select count(*) from adaptive_notification_outbox)")
            .fetch_one(pool).await.unwrap(),(0,0));
        let active=profiles().await;
        let start_reads=*observed.borrow();
        for target in [base+1080,base+2040] {
            for _ in 0..2 {tick(runtime,pool,&market,&stopped,target).await.unwrap();}
            for p in &active {assert_eq!(position(p).await.cursor,target);}
        }
        assert_eq!(*observed.borrow(),start_reads+4,"one scan per profile and page");
        let setups=async || sqlx::query_scalar::<_,Value>("select to_jsonb(l) from live_setups l order by adaptive_slot_id")
            .fetch_all(pool).await.unwrap();
        let published=setups().await;
        assert_eq!(published.len(),2);
        for (i,(row,p)) in published.iter().zip(&active).enumerate() {
            let close=base+1080+i as i64*960;
            assert_eq!(row["algorithm_id"],p.algorithm_id);
            assert_eq!(row["adaptive_slot_id"],p.slot_id);
            assert_eq!(row["adaptive_generation_id"],p.generation_id);
            assert_eq!(row["params"],p.params);
            assert_eq!(row["details"]["direction"],p.direction);
            assert_eq!(row["notification_delivery_status"],"expired");
            let rec=&row["recommendation"];
            assert_eq!(rec["slotId"],p.slot_id);
            assert_eq!(rec["generationId"],p.generation_id);
            assert_eq!(rec["studyId"],p.study_id);
            assert_eq!(rec["direction"],p.direction);
            assert_eq!(rec["params"],p.params);
            assert_eq!(rec["rawSignalAt"],close);
            assert_eq!(rec["recommendedEntryAt"],close+180);
            for (key,value) in p.result["recommendation"].as_object().unwrap() {assert_eq!(&rec[key],value,"{key}");}
        }
        for restart in [false,true] {
            if restart {
                *runtime=AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default());
            }
            for _ in 0..2 {tick(runtime,pool,&market,&stopped,base+2040).await.unwrap();}
            assert_eq!(setups().await,published);
            assert_eq!(*observed.borrow(),start_reads+4);
        }
        // A lease anchor is the frontier of its first tick. Make each candidate
        // ready at that frontier, then move the incumbent 1005 minutes ahead.
        // Promotion must keep the incumbent until the candidate reads 1000+5.
        let slots:Vec<_>=profiles().await.into_iter().map(|p|p.slot_id).collect();
        let mut frontier=base+2040;
        runtime.state.limits.warmup_pages_per_turn=1;
        let catalog=market.instruments().await.unwrap();
        for (i,slot) in slots.into_iter().enumerate() {
            // The second side starts only after it has reached the new frontier,
            // so its durable anchor is not backdated to the first side's lease.
            for _ in 0..2 {
                let p=profiles().await.into_iter().find(|p|p.slot_id==slot).unwrap();
                if position(&p).await.cursor==frontier {break;}
                runtime.directional_cursor=i;
                tick(runtime,pool,&market,&stopped,frontier).await.unwrap();
            }
            let p=profiles().await.into_iter().find(|p|p.slot_id==slot).unwrap();
            let old=position(&p).await;
            assert_eq!(old.cursor,frontier);
            let mut replacement=p.params.clone();
            replacement["minCompressionPct"]=json!(31+i as i64);
            let (_,outcome)=directional_outcome(p.spec.clone(),replacement.clone(),setups_optimizer::TrendMode::Mean,false,Some(12));
            let pending=triangle_handoff(pool,&p,outcome).await;
            let mut ready=false;
            for _ in 0..4 {
                runtime.directional_cursor=i;
                tick(runtime,pool,&market,&stopped,frontier).await.unwrap();
                let current=profiles().await.into_iter().find(|active|active.slot_id==slot).unwrap();
                assert_eq!(current.generation_id,p.generation_id);
                assert_eq!(position(&current).await,old,"warmup must preserve the incumbent");
                let state=live::pending_adaptive_slots(pool,continuous::ADMIN_OWNER).await.unwrap().into_iter()
                    .find(|candidate|candidate.profile.generation_id==pending.profile.generation_id).unwrap();
                if state.warmup_status=="ready" {ready=true;break;}
            }
            assert!(ready,"candidate did not reach its durable anchor");
            assert_eq!(sqlx::query_scalar::<_,i64>("select cursor_at from triangle_pending_checkpoints where generation_id=$1 and instrument_id=42")
                .bind(pending.profile.generation_id).fetch_one(pool).await.unwrap(),frontier);
            let target=frontier+replacement_step;
            let cohort:Vec<_>=profiles().await.into_iter().map(std::sync::Arc::new).collect();
            for expected in [frontier+1000*60,target] {
                runtime.directional_cursor=i;
                runtime.advance_directional(pool,&market,&catalog,&cohort,target,&stopped).await;
                let current=profiles().await.into_iter().find(|active|active.slot_id==slot).unwrap();
                assert_eq!(current.generation_id,p.generation_id);
                assert_eq!(position(&current).await.cursor,expected,"incumbent page must commit before candidate catch-up");
            }
            let incumbent=profiles().await.into_iter().find(|active|active.slot_id==slot).unwrap();
            let old=position(&incumbent).await;
            let reads_before=*observed.borrow();
            runtime.directional_cursor=i;
            tick(runtime,pool,&market,&stopped,target).await.unwrap();
            let still_old=profiles().await.into_iter().find(|active|active.slot_id==slot).unwrap();
            assert_eq!(still_old.generation_id,p.generation_id);
            assert_eq!(position(&still_old).await,old,"first candidate page must preserve the incumbent");
            assert_eq!(*observed.borrow(),reads_before+1,"first candidate page must be read once");
            assert_eq!(*requested.borrow(),(frontier,1000));
            runtime.directional_cursor=i;
            tick(runtime,pool,&market,&stopped,target).await.unwrap();
            assert!(runtime.warmup.is_none());
            assert_eq!(*observed.borrow(),reads_before+2,"second candidate page must be read once");
            assert_eq!(*requested.borrow(),(frontier+1000*60,5));
            let adopted=profiles().await.into_iter().find(|active|active.slot_id==slot).unwrap();
            assert_eq!(adopted.generation_id,pending.profile.generation_id);
            assert_eq!(adopted.params,replacement);
            assert_eq!(position(&adopted).await.cursor,target);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_active_checkpoints where slot_id=$1")
                .bind(slot).fetch_one(pool).await.unwrap(),1);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_live_checkpoints where slot_id=$1")
                .bind(slot).fetch_one(pool).await.unwrap(),1);
            assert_eq!(setups().await,published,"replacement catch-up must not duplicate signals");
            frontier=target;
        }
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_pending_checkpoints")
            .fetch_one(pool).await.unwrap(),0);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
            .fetch_one(pool).await.unwrap(),(0,0));
        setups_api::verify_directional_setups(pool).await;
    };
    tokio::select! { ()=run=>{}, result=async {axum::serve(listener,app).await}=>panic!("loopback stopped: {result:?}") }
}

#[cfg(feature = "replay-test-support")]
#[test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
fn directional_claim_shared_lane_pg() {
    // The debug scenario driver alone reserves 768 KiB before polling nested fixtures.
    std::thread::Builder::new().stack_size(4 << 20).spawn(|| {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(directional_claim_scenarios());
    }).unwrap().join().unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

#[cfg(feature = "replay-test-support")]
async fn directional_claim_scenarios() {
    use setups_optimizer::TrendMode::*;
    // None keeps the original rollback-only lane; the races differ only in who commits.
    for rollback_first in [None,Some(false),Some(true)] {
        for fresh in [false,true] {
            directional_lane(fresh,rollback_first,false,Mean,None,false).await;
            if rollback_first.is_some() { directional_lane(fresh,rollback_first,true,Mean,None,false).await; }
            if let Some(rollback) = rollback_first {
                for mode in [Forecast,Blend] { directional_lane(fresh,Some(rollback),rollback,mode,None,false).await; }
            }
        }
    }
    use live::TriangleExpiry::{Queued,BeforeCleanup,AfterCleanup};
    directional_case(true,Some(false),false,Mean,Some(16),false,None,Some(Queued)).await;
    for expiry in [Queued,BeforeCleanup,AfterCleanup] {
        directional_case(true,Some(false),false,Mean,Some(13),false,None,Some(expiry)).await;
    }
    directional_case(true,Some(false),false,Mean,Some(12),false,None,Some(Queued)).await;
    for rollback_first in [false,true] {
        directional_case(true,Some(rollback_first),true,Mean,Some(16),false,None,Some(Queued)).await;
    }
    directional_case(true,Some(false),false,Mean,Some(16),true,None,Some(Queued)).await;
    directional_case(true,Some(true),false,Mean,Some(16),true,None,Some(Queued)).await;
    for gap in [13,14,16] { directional_lane(true,Some(false),false,Mean,Some(gap),false).await; }
    for gap in [None,Some(14),Some(16)] { directional_lane(true,Some(false),false,Mean,gap,true).await; }
    for frames in [["5m","1m"],["1m","5m"]] {
        for gap in [None,Some(14)] { directional_case(true,Some(false),false,Mean,gap,true,Some(frames),None).await; }
    }
}

#[cfg(feature = "replay-test-support")]
async fn triangle_handoff(pool:&PgPool,p:&ActiveAdaptiveSlot,outcome:Value) -> live::PendingAdaptiveSlot {
    let study: i64 = sqlx::query_scalar("insert into optimization_studies(owner_id,algorithm_id,status,spec,progress,origin)
        values($1,$2,'completed',$3,'{}','continuous') returning id")
        .bind(&p.owner_id).bind(&p.algorithm_id).bind(&p.spec).fetch_one(pool).await.unwrap();
    let generation: i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,study_id,
        config_revision,lease_token,status,phase,spec,result,accepted,execution_started_at,observation_cutoff)
        values($1,$2,$3,$4,1,2,'completed','completed',$5,$6,true,now(),180) returning id")
        .bind(&p.owner_id).bind(&p.algorithm_id).bind(p.slot_id).bind(study).bind(&p.spec).bind(&outcome)
        .fetch_one(pool).await.unwrap();
    sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,$2,$3)")
        .bind(generation).bind(&p.owner_id).bind(p.slot_id).execute(pool).await.unwrap();
    assert_eq!(continuous::profiles::accept_handoffs(pool,&p.owner_id).await.unwrap(),1);
    let pending = live::pending_adaptive_slots(pool,&p.owner_id).await.unwrap().into_iter()
        .find(|c| c.profile.generation_id==generation).unwrap();
    assert_eq!(pending.expected_active_generation_id,Some(p.generation_id));
    pending
}

#[cfg(feature = "replay-test-support")]
fn directional_outcome(mut spec: Value, params: Value, mode: setups_optimizer::TrendMode, explicit: bool, gap: Option<i64>) -> (Value,Value) {
    use setups_optimizer::{self as core,TrendMode};
    use setups_domain::{forecast::ForecastRecipe,trend::TrendBendDays};
    let gate = spec["analyticsParams"]["priceChangePct"].as_f64().unwrap_or(0.25);
    spec["analyticsParams"] = json!({"clusterEnabled":gap.is_some(),"clusterGapMinutes":gap.unwrap_or(480),"timeShiftMinutes":3,"priceChangePct":gate});
    spec["toUnix"] = json!(180);
    spec["tpLevels"] = json!([2,3]);
    spec["slLevels"] = json!([1]);
    spec["minSetupsPerDay"] = json!(0);
    spec["minClosedPerCell"] = json!(1);
    let mut spec: core::StudyRequest = serde_json::from_value(spec).unwrap();
    spec.trend_mode = mode;
    spec.trend_bend_days = TrendBendDays::Seven;
    if explicit {
        spec.forecast = Some(if mode==TrendMode::Blend {
            ForecastRecipe::Trend { version:1,bend_days:TrendBendDays::Fourteen }
        } else { ForecastRecipe::engineering_baseline() });
        if mode==TrendMode::Blend { spec.trend_blend_lambda = 0.6.try_into().unwrap(); }
    }
    let matrix: Vec<_> = [(2,0.75,1.0),(3,0.25,0.5)].into_iter().map(|(tp,m,f)| {
        let score = match mode { TrendMode::Mean=>m, TrendMode::Forecast=>f, TrendMode::Blend=>spec.trend_blend_lambda.combine(m,f) };
        json!({"tpPct":tp,"slPct":1,"riskExpectancy":score,"meanRiskExpectancy":(!mode.is_mean()).then_some(m),
            "forecastRiskExpectancy":(mode==TrendMode::Blend || (explicit && !mode.is_mean())).then_some(f),
            "closedCount":48,"tpCount":28,"slCount":20,"unclosedCount":0,"noDataCount":0,"priceChangeFilteredCount":0})
    }).collect();
    let score = matrix.iter().map(|v|v["riskExpectancy"].as_f64().unwrap()).sum::<f64>()/2.0;
    let evaluation: core::ContinuousEvaluation = serde_json::from_value(json!({"evaluation":{"matrix":matrix,
        "summary":{"score":score,"setupCount":48,"selectedSetupCount":48,"evaluatedMinutes":3,"warmupMinutes":0}},"diagnostics":[]})).unwrap();
    let selected = core::select_robust_cell_for_mode(&evaluation.evaluation.matrix,&spec.tp_levels,&spec.sl_levels,1,mode).unwrap().unwrap();
    let bend = match spec.forecast {
        _ if mode.is_mean()=>TrendBendDays::Linear, None=>spec.trend_bend_days,
        Some(ForecastRecipe::Trend {bend_days,..})=>bend_days,_=>TrendBendDays::Linear,
    };
    let best: core::StudyBest = serde_json::from_value(json!({"params":params,"analytics":{"clusterEnabled":gap.is_some(),
        "clusterGapMinutes":gap,"setupMaturity":gap.map(|_|0.0),
        "timeShiftMinutes":3,"priceChangePct":gate,"horizonMinutes":spec.horizon_minutes},"support":evaluation.evaluation.summary,
        "score":score,"meanScore":(!mode.is_mean()).then_some(selected.mean_r),"matrix":matrix,"partial":false,
        "trendMode":mode,"trendBendDays":bend,"trendBlendLambda":spec.trend_blend_lambda,"forecast":spec.forecast,
        "observationCutoff":explicit.then_some(180),"conclusions":[],"trialIndex":0,"provenance":{
            "optimizerVersion":core::CONTINUOUS_OPTIMIZER_VERSION,"seed":7,"snapshotHash":"fixture-input","capturedAt":"1970-01-01T00:03:00Z"}})).unwrap();
    let recommendation = core::recommend_directional(&spec,core::ContinuousContext { observation_cutoff:180 },
        &best,&evaluation,selected,true,0.0).unwrap().unwrap();
    assert_eq!(recommendation.search_forecast.is_some(),!mode.is_mean());
    assert_eq!(recommendation.forecast.is_some(),explicit);
    (json!(spec),json!({"best":best,"analytics":evaluation,"selectedCell":selected,"meanExpectancy":selected.mean_r,
        "recommendation":recommendation,"setupSetId":"batch-1"}))
}

#[cfg(feature = "replay-test-support")]
async fn directional_lane(fresh: bool, rollback_first: Option<bool>, revise_signal: bool, mode: setups_optimizer::TrendMode, gap: Option<i64>, batch: bool) {
    directional_case(fresh,rollback_first,revise_signal,mode,gap,batch,None,None).await;
}

#[cfg(feature = "replay-test-support")]
async fn directional_case(fresh: bool, rollback_first: Option<bool>, revise_signal: bool, mode: setups_optimizer::TrendMode,
    gap: Option<i64>, batch: bool, frames: Option<[&str;2]>, pair:Option<live::TriangleExpiry>) {
    let multi = pair.is_some();
    use futures::FutureExt;
    use setups_domain::triangles::DirectionalTrianglesParams;
    use sqlx::Connection;
    let (mut admin, name, pool) = claim_database().await;
    let result = std::panic::AssertUnwindSafe(async {
        migrate_claim_database(&pool).await;
        let both = multi && gap==Some(12);
        setups_db::settings_set(&pool,"notifications",&json!({"maxAgeSeconds":if batch || both {1500} else {600}})).await.unwrap();
        let shift = if fresh {
            sqlx::query_scalar::<_,i64>("select floor(extract(epoch from clock_timestamp())/120)::bigint*120-4560")
                .fetch_one(&pool).await.unwrap()
        } else { 0 } - if both {16*60} else if multi && batch {2000*60} else if !multi && (batch || gap==Some(16)) { 1920 } else { 0 };
        let anchor = if frames.is_some() {
            sqlx::query_scalar::<_,i64>("select floor(extract(epoch from clock_timestamp())/300)::bigint*300-60")
                .fetch_one(&pool).await.unwrap()
        } else { shift+3600 };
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
            let mut spec = json!({"algorithmId":id,"algorithmVersion":identity.version,"direction":direction,"algorithmParams":params,
                "fromUnix":0,"toUnix":120,"seed":7,
                "instruments":[{"exchange":"test","category":"linear","symbol":if direction=="long" {"ABC"} else {"DEF"}}]});
            if multi {
                for symbol in ["ZZZ","WAIT"] { spec["instruments"].as_array_mut().unwrap().push(json!({"exchange":"test","category":"linear","symbol":symbol})); }
            }
            let mut params = directional_winner();
            if let Some(frames) = frames {
                params["signalMode"] = json!("retest");
                params["timeframes"] = json!(frames);
                params["gapLeftMinutes"] = json!(0);
                params["gapRightMinutes"] = json!(0);
                params["touchAtr"] = json!(0.01);
            }
            // Multi-instrument races vary writer order, not the forecast recipe.
            if !multi && !batch && gap == Some(13) {
                spec["analyticsParams"] = json!({"priceChangePct":-0.25});
            }
            let (spec,outcome) = directional_outcome(spec,params,mode,revise_signal && !multi,gap);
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
        let init = live::LiveInitialization { version:1, anchor_close_unix:anchor, detector_from_open_unix:0, emit_from_close_unix:anchor+60 };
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
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        for i in 0..2 {
            let p = &candidates[i].profile;
            let peer = &candidates[1-i];
            let lease = live::claim_directional_fixture(&pool,&candidates[i],"holder",anchor).await.unwrap().unwrap();
            assert_eq!((lease.slot_id,lease.generation_id,lease.config_revision),(p.slot_id,p.generation_id,p.config_revision));
            assert_eq!(lease.algorithm_id,p.algorithm_id);
            assert_eq!(lease.initialization,init);
            assert_eq!(lease.attempt,1);
            let before = snapshot(&pool,peer.profile.generation_id).await;
            // A committed first activation consumes its attempt; neutral release refunds it.
            assert_eq!(before["attempt"],if rollback_first.is_some() && i == 1 { 1 } else { 0 });
            assert_eq!(before["generation"],p.generation_id);
            assert!(live::claim_directional_fixture(&pool,peer,"contender",anchor).await.unwrap().is_none());
            assert_eq!(snapshot(&pool,peer.profile.generation_id).await,before);
            let race = rollback_first.map(|rollback| (name.as_str(),rollback));
            let retry = match p.direction.as_str() {
                "long" => check_directional_prefix::<true>(&pool,&candidates[i],&lease,race,revise_signal,batch,pair.unwrap_or(live::TriangleExpiry::Queued)).await,
                "short" => check_directional_prefix::<false>(&pool,&candidates[i],&lease,race,revise_signal,batch,pair.unwrap_or(live::TriangleExpiry::Queued)).await,
                other => panic!("unexpected direction: {other}"),
            };
            if race.is_none() {
                assert!(live::release_pending_warmup(&pool,&retry).await.unwrap());
                let released = snapshot(&pool,p.generation_id).await;
                assert_eq!(released["attempt"],0);
                assert!(released["deadline"].is_null() && released["owner"].is_null() && released["generation"].is_null());
            }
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
