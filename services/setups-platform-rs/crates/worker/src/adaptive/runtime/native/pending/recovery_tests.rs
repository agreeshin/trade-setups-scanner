use super::super::frontier_schedule::FixedFrontier;
use super::*;

#[path = "referenced_tests.rs"]
pub(super) mod referenced_tests;

#[path = "stopped_tests.rs"]
mod stopped_tests;

enum FixtureCase {
    Commands,
    Observation,
    Stopped,
    Scheduling,
    EpochMuted,
    Custody(bool),
    StoppedBinding(bool),
}

pub(super) fn rss() -> Value {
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
pub(super) fn no_credit(owner: &AdaptiveLiveRuntime, stamp: u64) {
    let warmup = owner.warmup.as_ref().unwrap();
    let native = warmup.native.as_ref().unwrap();
    assert!(native.credited.is_empty());
    assert!(native.confirmed_dispositions.is_empty());
    assert_eq!(native.credited_pages, 0);
    assert!(native.fixture.last_ack.is_none());
    assert_eq!(warmup.supervisor.permit().fixture_progress_stamp(), stamp);
}
async fn unchanged_bodies(
    pool: &PgPool,
    generation: i64,
    bodies: [(&native_store::Progress, &state::StoredState); 2],
) {
    for (progress, saved) in bodies {
        assert_eq!(
            native_store::load_progress(pool, generation, &saved.identity.instrument_key)
                .await
                .unwrap()
                .as_ref(),
            Some(progress)
        );
        let current = state::load_head(pool, &progress.head).await.unwrap();
        assert_eq!(current.identity, saved.identity);
        assert_eq!(current.head, saved.head);
        assert_eq!(current.payload, saved.payload);
    }
}
async fn references(pool: &PgPool, slot: i64) -> Value {
    sqlx::query_scalar("select coalesce(jsonb_agg(jsonb_build_object('key',instrument_key,'role',role,'state',state_id) order by instrument_key,role),'[]'::jsonb) from resistance_live_references where owner_id='admin' and lane_key=$1")
        .bind(format!("adaptive:{slot}")).fetch_one(pool).await.unwrap()
}

async fn authority_snapshot(pool: &PgPool, slot: i64, generation: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('profile',(select to_jsonb(p) from adaptive_profiles p where id=$1),'generation',(select to_jsonb(g) from continuous_generations g where id=$2),'slot',(select to_jsonb(s) from continuous_slots s where id=$1),'lane',(select to_jsonb(w) from adaptive_live_warmup_lane w where id=1),'checkpoints',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_live_checkpoints c where slot_id=$1),'archive',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_profile_stopped_checkpoints c where profile_id=$1),'commands',(select count(*) from adaptive_profile_commands where profile_id=$1))")
        .bind(slot).bind(generation).fetch_one(pool).await.unwrap()
}
async fn dormant_commands(pool: &PgPool, slot: i64, generation: i64, frontier: i64) {
    use continuous::profiles::{self, CommandOutcome, ProfileCommand};
    assert!(!profiles::native_activation::AUTHORITY_CUT_READY);
    let listed = profiles::list(pool, "admin", Some("resistance_short"), 0, 50)
        .await
        .unwrap();
    let active = &listed["profiles"][0];
    assert_eq!(active["activeStatus"], "active");
    assert_eq!(active["status"], "active");
    assert!(active["liveReadinessSummary"].is_object());
    assert!(active.get("nativeActivationEpoch").is_none());
    assert!(active.get("_nativeActivation").is_none());
    assert_eq!(
        profiles::detail(pool, "admin", slot)
            .await
            .unwrap()
            .unwrap()["status"],
        "active"
    );
    let request = ProfileCommand {
        expected_revision: 1,
        expected_generation_id: generation,
        request_id: "native-cut-closed-0001".into(),
    };
    for exhausted in [false, true] {
        if exhausted {
            sqlx::query("update continuous_generations set live_init_attempts=3,live_init_attempt_limit=3,live_init_status='exhausted' where id=$1").bind(generation).execute(pool).await.unwrap();
        }
        let before = authority_snapshot(pool, slot, generation).await;
        assert!(matches!(
            profiles::command(pool, "admin", slot, true, &request)
                .await
                .unwrap(),
            CommandOutcome::Conflict("native_activation_authority_cut_closed")
        ));
        assert_eq!(
            authority_snapshot(pool, slot, generation).await,
            before,
            "closed Play must not grant, archive, claim, change control or backfill epoch"
        );
    }
    let old = ProfileCommand {
        request_id: "native-old-play-receipt-01".into(),
        ..request.clone()
    };
    let prior = json!({"version":0,"immutable":"original-native-receipt","grantedAttempts":3,"controlRevision":1});
    sqlx::query("insert into adaptive_profile_commands(owner_id,request_id,profile_id,action,expected_revision,expected_generation_id,receipt) values('admin',$1,$2,'play',1,$3,$4)")
        .bind(&old.request_id).bind(slot).bind(generation).bind(&prior).execute(pool).await.unwrap();
    let stored:String=sqlx::query_scalar("select receipt::text from adaptive_profile_commands where owner_id='admin' and request_id=$1").bind(&old.request_id).fetch_one(pool).await.unwrap();
    assert_eq!(
        match profiles::command(pool, "admin", slot, true, &old)
            .await
            .unwrap()
        {
            CommandOutcome::Applied(receipt) => receipt,
            _ => panic!("old receipt must replay before closed-cut check"),
        },
        prior
    );
    assert!(matches!(
        profiles::command(pool, "admin", slot, false, &old)
            .await
            .unwrap(),
        CommandOutcome::Conflict("profile_command_key_conflict")
    ));
    let stop = ProfileCommand {
        request_id: "native-stop-receipt-0001".into(),
        ..request.clone()
    };
    let receipt = match profiles::command(pool, "admin", slot, false, &stop)
        .await
        .unwrap()
    {
        CommandOutcome::Applied(value) => value,
        _ => panic!("native Stop remains available"),
    };
    assert_eq!(receipt["nativeActivation"]["kind"], "stop");
    assert!(receipt["nativeActivation"]["epochAfter"].is_null());
    assert_eq!(receipt["controlRevision"], json!(2));
    assert_eq!(receipt["grantedAttempts"], json!(0));
    profiles::acknowledge_stops(pool, "admin").await.unwrap();
    let stopped = ProfileCommand {
        expected_revision: 2,
        request_id: "native-stopped-play-0001".into(),
        ..request
    };
    let before = authority_snapshot(pool, slot, generation).await;
    assert!(matches!(
        profiles::command(pool, "admin", slot, true, &stopped)
            .await
            .unwrap(),
        CommandOutcome::Conflict("native_activation_authority_cut_closed")
    ));
    assert_eq!(authority_snapshot(pool, slot, generation).await, before);
    // Schema record fixture only, not a Play/admission. A subsequent Stop/noop
    // retains it and never upgrades immutable earlier receipts.
    let epoch = json!({"version":1,"epochRevision":1,"admissionCloseUnix":frontier,"publicationFloorCloseUnix":frontier});
    sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1")
        .bind(slot)
        .bind(&epoch)
        .execute(pool)
        .await
        .unwrap();
    let noop = ProfileCommand {
        request_id: "native-noop-stop-00001".into(),
        ..stopped
    };
    let same = match profiles::command(pool, "admin", slot, false, &noop)
        .await
        .unwrap()
    {
        CommandOutcome::Applied(value) => value,
        _ => panic!("Stop noop must remain available"),
    };
    assert_eq!(same["nativeActivation"]["epochBefore"], epoch);
    assert_eq!(same["nativeActivation"]["epochAfter"], epoch);
    assert_eq!(same["nativeActivation"]["kind"], "noop");
    assert_eq!(
        match profiles::command(pool, "admin", slot, false, &stop)
            .await
            .unwrap()
        {
            CommandOutcome::Applied(value) => value,
            _ => panic!(),
        },
        receipt
    );
    assert_eq!(
        match profiles::command(pool, "admin", slot, true, &old)
            .await
            .unwrap()
        {
            CommandOutcome::Applied(value) => value,
            _ => panic!(),
        },
        prior
    );
    assert_eq!(sqlx::query_scalar::<_,String>("select receipt::text from adaptive_profile_commands where owner_id='admin' and request_id=$1").bind(&old.request_id).fetch_one(pool).await.unwrap(),stored);
    println!(
        "NATIVE_AUTHORITY_CLOSED_COMMANDS {}",
        json!({"active_projection_preserved":true,"healthy_exhausted_stopped_play_closed":true,"stop_available":true,"original_receipt_bytes_preserved":true,"key_conflict":true,"epoch_record_fixture_only":true,"cut_ready":profiles::native_activation::AUTHORITY_CUT_READY})
    );
}

#[tokio::test]
async fn native_readiness_recovery_empty_ram_real_md_pg_waiting_and_zero_credit() {
    Box::pin(readiness_fixture(FixtureCase::Commands)).await;
}
#[tokio::test]
async fn native_referenced_observation_actual_roles_source_and_fences() {
    Box::pin(readiness_fixture(FixtureCase::Observation)).await;
}
#[tokio::test]
async fn native_stopped_predecessor_dormant_schema_and_closed_handoff() {
    Box::pin(readiness_fixture(FixtureCase::Stopped)).await;
}
#[tokio::test]
async fn fixed_frontier_actual_paid_retry_and_neutral_reclaim() {
    Box::pin(readiness_fixture(FixtureCase::Scheduling)).await;
}
#[tokio::test]
async fn epoch_muted_actual_waiting_pending_source_codec_and_reconciliation() {
    Box::pin(readiness_fixture(FixtureCase::EpochMuted)).await;
}
#[tokio::test]
async fn stopped_custody_same_g_actual_paid_md_codec_and_role_transfer() {Box::pin(readiness_fixture(FixtureCase::Custody(true))).await;}
#[tokio::test]
async fn stopped_custody_new_g_actual_paid_md_codec_and_role_transfer() {Box::pin(readiness_fixture(FixtureCase::Custody(false))).await;}
#[tokio::test]
async fn stopped_binding_same_g_first_actual_muted_successor() {Box::pin(readiness_fixture(FixtureCase::StoppedBinding(false))).await;}
#[tokio::test]
async fn stopped_binding_retained_g_first_actual_muted_successor() {Box::pin(readiness_fixture(FixtureCase::StoppedBinding(true))).await;}
async fn readiness_fixture(case: FixtureCase) {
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
        let permission = continuous::profiles::set_permission(&pool,"admin","resistance_short",true).await.unwrap();
        assert!(matches!(permission, continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
        // Model a previously admitted profile in the disposable database only.
        let changed = sqlx::query("update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id='resistance_short' and not enabled")
            .execute(&pool).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        let slot:i64=sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();
        let base=(chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;let frontier=base+3600;
        let accepted=accepted(&pool,slot,"OTHER",false,base).await;
        md=Some(MdFixture::with_waiting(base,true).await);let md=md.as_ref().unwrap();let catalog=md.client.instruments().await.unwrap();let stopped=AtomicBool::new(false);
        if matches!(case,FixtureCase::Observation) {md.source.append(61);}
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier,&stopped).await.unwrap();
        let lease=owner.warmup.as_ref().unwrap().lease.clone();let permit=owner.warmup.as_ref().unwrap().supervisor.permit().clone();let stamp=permit.fixture_progress_stamp();
        let fixed=matches!(case,FixtureCase::Scheduling).then(||FixedFrontier::from_paid_claim(&lease).unwrap());
        let original=claim_snapshot(&pool,lease.generation_id).await;
        let fixture=&mut owner.warmup.as_mut().unwrap().native.as_mut().unwrap().fixture;
        fixture.discard_next_commit_reply=true;fixture.discard_owner_acks=true;
        round(&mut owner,&pool,md,&catalog,frontier).await;
        let native=owner.warmup.as_ref().unwrap().native.as_ref().unwrap();
        assert_eq!(native.fixture.discarded_owner_acks,2);assert_eq!(native.fixture.discarded_commit_replies,1);
        no_credit(&owner,stamp);
        let ready=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/TEST").await.unwrap().unwrap();
        let waiting=native_store::load_progress(&pool,lease.generation_id,"bybit/linear/OTHER").await.unwrap().unwrap();
        let ready_before=state::load_head(&pool,&ready.head).await.unwrap();let waiting_before=state::load_head(&pool,&waiting.head).await.unwrap();
        let page_calls=md.pages.load(Ordering::SeqCst);assert_eq!(page_calls,2);
        let refs=references(&pool,slot).await;assert_eq!(refs.as_array().unwrap().len(),2);
        let attempt_limit:i32=sqlx::query_scalar("select live_init_attempt_limit from continuous_generations where id=$1").bind(lease.generation_id).fetch_one(&pool).await.unwrap();
        let old_lease=lease;let old_permit=permit;let old_stamp=stamp;
        assert_eq!(old_lease.attempt,1);
        assert!(owner.shutdown_warmup(&pool).await.unwrap());assert!(owner.warmup.is_none());
        assert!(!old_permit.current());assert!(old_permit.check().is_err());assert_eq!(old_permit.fixture_progress_stamp(),old_stamp);
        let released=claim_snapshot(&pool,old_lease.generation_id).await;
        assert_eq!(released["attempt"],json!(0));assert_eq!(released["deadline"],Value::Null);
        assert_eq!(released["initializer"],original["initializer"]);assert_eq!(released["token"],json!(old_lease.token+1));
        for field in ["slot","generation","worker"] {assert_eq!(released[field],Value::Null);}
        let refundable:bool=sqlx::query_scalar("select live_init_status='retry' and live_init_attempt_limit=$2 and live_init_next_attempt_at<=clock_timestamp() from continuous_generations where id=$1")
            .bind(old_lease.generation_id).bind(attempt_limit).fetch_one(&pool).await.unwrap();assert!(refundable);
        unchanged_bodies(&pool,old_lease.generation_id,[(&ready,&ready_before),(&waiting,&waiting_before)]).await;
        assert_eq!(references(&pool,slot).await,refs);
        // The old runtime and supervisor are actually gone. A new runtime must
        // enter through the normal projection/paid selector, never direct adopt.
        drop(std::mem::replace(&mut owner,AdaptiveLiveRuntime::new(AdaptiveRuntimeLimits::default())));
        owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier,&stopped).await.unwrap();
        let lease=owner.warmup.as_ref().unwrap().lease.clone();let permit=owner.warmup.as_ref().unwrap().supervisor.permit().clone();let stamp=permit.fixture_progress_stamp();
        assert_ne!(lease.worker,old_lease.worker);assert_eq!(lease.token,old_lease.token+2);
        assert_eq!((lease.slot_id,lease.generation_id,lease.config_revision,lease.attempt),
            (old_lease.slot_id,old_lease.generation_id,old_lease.config_revision,old_lease.attempt));
        assert_eq!(lease.initialization,old_lease.initialization);assert_eq!(stamp,0);no_credit(&owner,stamp);
        assert!(native_store::pending_lease_current(&pool,&lease).await.unwrap());
        let reclaimed=claim_snapshot(&pool,lease.generation_id).await;
        assert_eq!(reclaimed["attempt"],json!(1));assert_eq!(reclaimed["initializer"],original["initializer"]);
        let deadline=|value:&Value|chrono::DateTime::parse_from_rfc3339(value["deadline"].as_str().unwrap()).unwrap();
        assert!(deadline(&reclaimed)>deadline(&original),"actual new claim grants its own deadline, not the old deadline or a fixture rewrite");
        assert_eq!(reclaimed["token"],json!(lease.token));assert_eq!(reclaimed["worker"],json!(lease.worker));
        if let Some(fixed)=&fixed {
            fixed.check_original(&lease).unwrap();assert_eq!(fixed.target(),old_lease.initialization.anchor_close_unix);
            assert_eq!(ready.head.next_open_unix,fixed.target());assert_eq!(waiting.head.next_open_unix,fixed.target());
            assert_eq!(claim_snapshot(&pool,lease.generation_id).await,reclaimed,"fixed-F check has no DB effects");
        }
        assert!(!native_store::pending_lease_current(&pool,&old_lease).await.unwrap());
        assert_eq!(live::renew_pending_warmup(&pool,&old_lease).await.unwrap(),live::WarmupRenewal::Rejected);
        assert!(!live::report_warmup(&pool,&old_lease,"ready",Some(frontier),None).await.unwrap());
        assert!(!live::release_pending_warmup(&pool,&old_lease).await.unwrap(),"stale shutdown cannot refund the new grant");
        {
            // Exercise the real DB write and strong-ACK fences with the exact
            // native body, not fabricated bytes, progress, or witness state.
            let detector=setups_detector::ResistanceShortDetector::from_checkpoint(&ready_before.payload,&ready_before.identity.detector,
                ready_before.identity.params.clone(),ready_before.identity.bootstrap,serde_json::from_value(ready_before.identity.codec_limits.clone()).unwrap()).unwrap();
            let body=state::PreparedState::capture(ready_before.identity.owner_id.clone(),ready_before.identity.instrument_key.clone(),ready_before.identity.scope.clone(),&detector).unwrap();
            assert_eq!(body.bytes(),ready_before.payload.as_slice());
            let mut tx=pool.begin().await.unwrap();
            assert!(native_store::save_pending_in(&mut tx,&old_lease,&body,Some(&ready.head),Some(&ready),ready.instrument_id,ready.read_token.clone(),state::Limits::default()).await.unwrap().is_none());
            assert_eq!(native_store::reconcile_pending_in(&mut tx,&old_lease,&body,Some(&ready),ready.instrument_id,&ready.read_token,ready.head.next_open_unix).await.unwrap(),state::Reconciliation::Changed);
            tx.commit().await.unwrap();
        }
        assert_eq!(claim_snapshot(&pool,lease.generation_id).await,reclaimed,"all stale-owner probes are side-effect free");
        unchanged_bodies(&pool,lease.generation_id,[(&ready,&ready_before),(&waiting,&waiting_before)]).await;
        assert_eq!(references(&pool,slot).await,refs);
        round(&mut owner,&pool,md,&catalog,frontier).await;
        no_credit(&owner,stamp);assert_eq!(md.pages.load(Ordering::SeqCst),page_calls,"new actual owner skips already caught-up durable bodies");
        println!("NATIVE_SAME_REVISION_RESTART {}",json!({"original_claim":original,"released_claim":released,"reclaimed_claim":reclaimed,"attempt_limit":attempt_limit,
            "same_revision":lease.config_revision,"ready_head":ready.head,"waiting_head":waiting.head,"page_calls":page_calls,"old_permit_current":old_permit.current(),"new_progress_stamp":stamp,
            "stale_write_rejected":true,"stale_ack_changed":true,"durable_identities_payloads_tokens_refs_unchanged":true}));
        md.invalid_guard.store(true,Ordering::SeqCst);
        assert!(owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,frontier,&stopped).await.is_err());
        md.invalid_guard.store(false,Ordering::SeqCst);no_credit(&owner,stamp);
        let rss_before=rss();let begun=Instant::now();
        for _ in 0..3 {
            assert_eq!(super::super::super::promotion::fixture_barrier_counts(owner.warmup.as_ref().unwrap(),&pool,&md.client,&catalog,frontier,&stopped).await,
                (2,2,1,1,0),"restore must distinguish real Ready TEST from real Waiting OTHER at equal cursor");
            no_credit(&owner,stamp);assert_eq!(claim_snapshot(&pool,lease.generation_id).await,reclaimed);
        }
        println!("READINESS_RECOVERY_RESOURCE {}",json!({"case":"two_real_bodies_three_complete_barriers_debug","iterations":3,"body_bytes":[ready_before.payload.len(),waiting_before.payload.len()],"elapsed_ms":begun.elapsed().as_millis(),"before":rss_before,"after":rss(),"note":"representative process RSS observation, not retained heap or large-scope capacity proof"}));
        assert_eq!(md.pages.load(Ordering::SeqCst),page_calls,"recovery performs no page/replay input reads");
        assert_eq!(state::load_head(&pool,&ready.head).await.unwrap().payload,ready_before.payload);
        assert_eq!(state::load_head(&pool,&waiting.head).await.unwrap().payload,waiting_before.payload);
        if matches!(case,FixtureCase::EpochMuted) {
            // Fixture-only membership, not production epoch mint or Ready write.
            sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1").bind(slot).bind(json!({"version":1,"epochRevision":1,"admissionCloseUnix":frontier,"publicationFloorCloseUnix":frontier})).execute(&pool).await.unwrap();
            let mut entries:Value=sqlx::query_scalar("select live_readiness from continuous_generations where id=$1").bind(lease.generation_id).fetch_one(&pool).await.unwrap();
            for entry in entries.as_array_mut().unwrap() {entry["nativeProgressEpochRevision"]=json!(if entry["instrumentKey"]=="bybit/linear/TEST" {1}else{2});if entry["instrumentKey"]=="bybit/linear/TEST" {entry["nativeActivationEpochRevision"]=json!(1);}}
            sqlx::query("update continuous_generations set live_readiness=$2 where id=$1").bind(lease.generation_id).bind(entries).execute(&pool).await.unwrap();
        }
        owner.native_promotion_tick(&pool,&pool,&md.client,&catalog,frontier,&stopped).await.unwrap();
        assert!(owner.warmup.is_none());assert!(!permit.current());assert_eq!(permit.fixture_progress_stamp(),stamp);
        let active=native_store::slot_projections(&pool,"admin").await.unwrap().active.remove(0);
        assert_eq!(active.slot.generation_id,accepted.generation_id);
        assert_eq!(active.slot.live_readiness.iter().find(|r|r.instrument_key=="bybit/linear/TEST").unwrap().status,"ready");
        let other=active.slot.live_readiness.iter().find(|r|r.instrument_key=="bybit/linear/OTHER").unwrap();
        assert_eq!(other.status,"waiting");assert_eq!(other.reason.as_deref(),Some("native_quality_not_ready"));
        assert_eq!(state::load_head(&pool,&ready.head).await.unwrap().payload,ready_before.payload);
        assert_eq!(state::load_head(&pool,&waiting.head).await.unwrap().payload,waiting_before.payload);
        unchanged_bodies(&pool,lease.generation_id,[(&ready,&ready_before),(&waiting,&waiting_before)]).await;
        let final_paid=paid_generation(&pool,lease.generation_id).await;
        assert_eq!(final_paid["attempt"],json!(1));assert_eq!(final_paid["deadline"],Value::Null);assert_eq!(final_paid["initializer"],original["initializer"]);
        assert_eq!(sqlx::query_scalar::<_,i32>("select live_init_attempt_limit from continuous_generations where id=$1").bind(lease.generation_id).fetch_one(&pool).await.unwrap(),attempt_limit);
        assert_eq!(md.pages.load(Ordering::SeqCst),page_calls);
        match case {
            FixtureCase::StoppedBinding(retained)=>Box::pin(super::stopped_binding_tests::exercise(retained,&mut owner,&pool,md,&catalog,base,&active.slot,&ready,&waiting)).await,
            FixtureCase::Custody(same)=>super::custody_tests::exercise(same,&mut owner,&pool,md,&catalog,base,&active.slot,&ready,&waiting).await,
            FixtureCase::Observation=>referenced_tests::exercise(&mut owner,&pool,md,&catalog,base,&active.slot,&ready,&waiting).await,
            FixtureCase::Stopped=>stopped_tests::exercise(&pool,base,&active.slot,&ready,&waiting).await,
            FixtureCase::Commands=>dormant_commands(&pool,slot,lease.generation_id,frontier).await,
            FixtureCase::EpochMuted=>{
                use engine::referenced::{MutedAuthority,ReferencedRun};
                use native_store::ReferenceAuthority;
                use setups_db::continuous::outbox::resistance::Instrument;
                let entries:Value=sqlx::query_scalar("select live_readiness from continuous_generations where id=$1").bind(lease.generation_id).fetch_one(&pool).await.unwrap();
                assert_eq!(entries.as_array().unwrap().iter().find(|e|e["instrumentKey"]=="bybit/linear/TEST").unwrap()["nativeProgressEpochRevision"],json!(1));
                assert_eq!(entries.as_array().unwrap().iter().find(|e|e["instrumentKey"]=="bybit/linear/OTHER").unwrap()["nativeProgressEpochRevision"],json!(2),"real merge must preserve old E, not upgrade it");
                assert!(native_store::observe_referenced_resume(&pool,ReferenceAuthority::Waiting(&active.slot),1,"bybit/linear/OTHER",&waiting).await.unwrap().is_none());
                referenced_tests::fixture_markers(&pool,lease.generation_id).await;
                let active_observation=native_store::observe_referenced_resume(&pool,ReferenceAuthority::Active(&active.slot),1,"bybit/linear/TEST",&ready).await.unwrap().unwrap();
                assert!(ReferencedRun::restore_muted(engine::Profile::parse(active.slot.clone()).unwrap(),Instrument{exchange:"bybit".into(),category:"linear".into(),symbol:"TEST".into()},&MutedAuthority::IncumbentWaiting(&active.slot),active_observation,state::load_head(&pool,&ready.head).await.unwrap()).is_err());
                // Closed Play cannot grant: this authority transition is
                // disposable same-E fixture setup only, preserving birth bytes.
                sqlx::query("update adaptive_profiles set control_revision=2 where id=$1").bind(slot).execute(&pool).await.unwrap();
                let mut current=active.slot.clone();current.config_revision=2;
                let source=engine::MarketSource{client:&md.client,instrument_id:2};
                let next_waiting=engine::referenced::tests::exercise(&pool,&current,&active.slot,&MutedAuthority::IncumbentWaiting(&current),&waiting,"OTHER",&source,&md.invalid_guard).await;
                assert_eq!(next_waiting.head.id,waiting.head.id);
                let mut candidate=crate::adaptive::resistance::tests::accepted(&pool,slot,"OTHER",false,base).await;
                owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier,&stopped).await.unwrap();let paid_lease=owner.warmup.as_ref().unwrap().lease.clone();candidate.config_revision=paid_lease.config_revision;candidate.live_initialization=Some(paid_lease.initialization.clone());
                let source=engine::MarketSource{client:&md.client,instrument_id:1};
                let born=engine::Run::new(engine::Profile::parse(candidate.clone()).unwrap(),Instrument{exchange:"bybit".into(),category:"linear".into(),symbol:"TEST".into()},1,&source,frontier,None).await.unwrap().prepare(&source,frontier,None).await.unwrap();
                let proof=born.revalidate(&source,None).await.unwrap();let stage=born.stage_pending(&paid_lease,&proof,None).unwrap();let mut tx=pool.begin().await.unwrap();let pending=native_store::save_pending_in(&mut tx,&paid_lease,stage.state,None,None,stage.instrument_id,stage.read_token,state::Limits::default()).await.unwrap().unwrap();tx.commit().await.unwrap();
                referenced_tests::fixture_markers(&pool,paid_lease.generation_id).await;md.source.append(92);
                let paid_before=claim_snapshot(&pool,paid_lease.generation_id).await;let stamp=owner.warmup.as_ref().unwrap().supervisor.permit().fixture_progress_stamp();
                let next=engine::referenced::tests::exercise(&pool,&candidate,&candidate,&MutedAuthority::PaidPending(&paid_lease),&pending,"TEST",&source,&md.invalid_guard).await;
                assert_eq!(next.head.id,pending.head.id);assert_eq!(claim_snapshot(&pool,paid_lease.generation_id).await,paid_before);no_credit(&owner,stamp);
                assert_eq!(state::load_head(&pool,&ready.head).await.unwrap().payload,ready_before.payload);
                assert!(!continuous::profiles::native_activation::AUTHORITY_CUT_READY);
                println!("EPOCH_MUTED_ACTUAL_ROLES {}",json!({"waiting_without_paid_lease":true,"paid_pending_real_claim":true,"fixture_only_epoch_and_control":true,"old_E_merge_preserved":true,"strict_birth_restore_unchanged":true,"no_credit":true,"no_publication":true,"stopped_restore_or_first_epoch_mint":false,"authority_cut_ready":false}));
            },
            FixtureCase::Scheduling=>{
                // Only test-local F derivation/checks. The unchanged native
                // owner above produced both bodies; no scheduler proof/ACK
                // adapter, reached hint, unit runner or promotion target is wired.
                let first_f=fixed.as_ref().unwrap().target();
                let next=crate::adaptive::resistance::tests::accepted(&pool,slot,"OTHER",false,base).await;
                owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier+600,&stopped).await.unwrap();
                let first=owner.warmup.as_ref().unwrap().lease.clone();assert_eq!(first.generation_id,next.generation_id);
                assert!(native_store::pending_lease_current(&pool,&first).await.unwrap());assert_eq!(first.attempt,1);
                let fixed=FixedFrontier::from_paid_claim(&first).unwrap();let claimed=claim_snapshot(&pool,first.generation_id).await;
                // Drain the actual owner before a fixture-injected candidate
                // failure. Existing DB API charges the attempt and retry delay.
                owner.discard_warmup("fixed_frontier_fixture_retry_drained").await.unwrap();
                assert!(live::report_warmup_failure(&pool,&first,&json!({"code":"fixed_frontier_fixture_retry"}),true).await.unwrap());
                let failed=claim_snapshot(&pool,first.generation_id).await;
                assert_eq!(failed["attempt"],json!(1));assert_eq!(failed["deadline"],Value::Null);assert_eq!(failed["initializer"],claimed["initializer"]);
                owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier+1200,&stopped).await.unwrap();assert!(owner.warmup.is_none(),"real retry delay cannot be bypassed");
                tokio::time::sleep(Duration::from_millis(5100)).await;
                owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier+1200,&stopped).await.unwrap();
                let retry=owner.warmup.as_ref().unwrap().lease.clone();assert_eq!(retry.generation_id,first.generation_id);assert_eq!(retry.attempt,2);assert_eq!(retry.token,first.token+2);
                assert_eq!(retry.initialization,first.initialization);assert!(native_store::pending_lease_current(&pool,&retry).await.unwrap());assert!(!native_store::pending_lease_current(&pool,&first).await.unwrap());
                let retried=claim_snapshot(&pool,retry.generation_id).await;fixed.check_original(&retry).unwrap();assert_eq!(fixed.target(),first.initialization.anchor_close_unix);
                assert_eq!(claim_snapshot(&pool,retry.generation_id).await,retried);assert!(deadline(&retried)>deadline(&claimed));
                no_credit(&owner,0);assert!(owner.shutdown_warmup(&pool).await.unwrap());
                let yielded=claim_snapshot(&pool,retry.generation_id).await;assert_eq!(yielded["attempt"],json!(1));assert_eq!(yielded["deadline"],Value::Null);assert_eq!(yielded["initializer"],claimed["initializer"]);
                owner.refresh_warmup(&pool,&pool,vec![],None,&catalog,&[],&[],frontier+1800,&stopped).await.unwrap();
                let final_lease=owner.warmup.as_ref().unwrap().lease.clone();assert_eq!(final_lease.generation_id,first.generation_id);assert_eq!(final_lease.attempt,2);assert_eq!(final_lease.token,retry.token+2);assert_eq!(final_lease.initialization,first.initialization);
                assert!(native_store::pending_lease_current(&pool,&final_lease).await.unwrap());assert!(!native_store::pending_lease_current(&pool,&retry).await.unwrap());
                let final_claim=claim_snapshot(&pool,final_lease.generation_id).await;fixed.check_original(&final_lease).unwrap();assert_eq!(fixed.target(),first.initialization.anchor_close_unix);assert_eq!(claim_snapshot(&pool,final_lease.generation_id).await,final_claim);no_credit(&owner,0);
                for key in ["bybit/linear/TEST","bybit/linear/OTHER"] {assert!(native_store::load_progress(&pool,final_lease.generation_id,key).await.unwrap().is_none());}
                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profiles where native_activation is not null").fetch_one(&pool).await.unwrap(),0);
                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_generations g cross join lateral jsonb_array_elements(g.live_readiness) e where e ? 'nativeProgressEpochRevision' or e ? 'nativeActivationEpochRevision'").fetch_one(&pool).await.unwrap(),0);
                assert!(!continuous::profiles::native_activation::AUTHORITY_CUT_READY);
                println!("FIXED_FRONTIER_ACTUAL_PAID {}",json!({"original_generation":lease.generation_id,"restarted_generation_F":first_f,"original_actual_body_heads_at_F":2,
                    "retry_generation":first.generation_id,"fixed_F":fixed.target(),"claimed":claimed,"failed":failed,"retried":retried,"yielded":yielded,"reclaimed":final_claim,
                    "retry_delay_obeyed":true,"initializer_exact_unchanged":true,"later_caller_frontiers_ignored_for_F":true,"charged_attempts_preserved":true,"neutral_yield_refund_only_existing_semantics":true,"stale_claims_fenced":true,
                    "source_codec_native_prefix_regression_only":true,"scheduler_runtime_source_codec_adapter":false,"verified_cursor_adapter_calls":0,"scheduler_units_executed":0,"scheduler_progress_credit":0,"runtime_epochs_or_tags":false,"authority_cut_ready":false}));
            },
        }
        if !matches!(case,FixtureCase::EpochMuted|FixtureCase::StoppedBinding(_)) {unchanged_bodies(&pool,lease.generation_id,[(&ready,&ready_before),(&waiting,&waiting_before)]).await;}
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
