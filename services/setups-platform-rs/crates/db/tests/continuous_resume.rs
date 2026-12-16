//! Isolated contracts for private state, same-generation ownership, and maintenance.
use serde_json::{Value, json};
use setups_db::continuous::{self as db, maintenance, recovery, scheduler};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{future::Future, str::FromStr};
const OWNER: &str = "admin";
const ALGORITHM: &str = "price_volume_spike";

async fn queued_manual(pool:&PgPool,owner:&str,key:Option<&str>)->i64 {
    match setups_db::optimization::manual::create(pool,owner,ALGORITHM,&json!({"maxSeconds":30}),&json!({}),key,&Default::default()).await.unwrap() {
        setups_db::optimization::Admission::Created(study)=>study.id,
        _=>panic!("manual admission rejected"),
    }
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn manual_restart_charges_open_segments_and_does_not_fabricate_paused_state() {
    use setups_db::optimization::{self as studies,manual};
    isolated(|pool|async move {
        for stage in 0..3 {
            let owner=format!("owner-{stage}");let id=queued_manual(&pool,&owner,None).await;
            let job=manual::claim(&pool,None).await.unwrap().unwrap();assert_eq!(job.study.id,id);
            manual::control(&pool,&owner,id,1,false).await.unwrap();
            sqlx::query("update optimization_studies set manual_spent_ms=2000,manual_segment_started_at=clock_timestamp()-interval '3 seconds' where id=$1").bind(id).execute(&pool).await.unwrap();
            if stage>0 {
                let limits=manual::Limits::default();let bytes=b"snapshot";
                manual::reserve(&pool,&job,&json!({"test":true}),1024,&limits).await.unwrap();manual::write_chunk(&pool,&job,0,bytes,&limits).await.unwrap();
                let manifest=setups_db::continuous::frozen::SnapshotManifest{version:1,codec:"framed-cbor-1".into(),chunks:1,encoded_bytes:8,sha256:setups_db::continuous::frozen::checksum(bytes),snapshot_hash:"frozen".into(),captured_at:"now".into()};
                manual::seal(&pool,&job,&manifest,0,&limits).await.unwrap();
                if stage==2 {manual::checkpoint(&pool,&job,0,b"acknowledged",&limits).await.unwrap();}
            }
            studies::interrupt(&pool).await.unwrap();
            let row=studies::get(&pool,id).await.unwrap().unwrap();
            assert_eq!(row.status,if stage==2{"paused"}else{"failed"});
            if stage<2 {assert_eq!(row.error.unwrap()["code"],"manual_pause_checkpoint_incomplete");}
            let (spent,open):(i64,bool)=sqlx::query_as("select manual_spent_ms,manual_segment_started_at is not null from optimization_studies where id=$1").bind(id).fetch_one(&pool).await.unwrap();assert!(spent>=5000);assert!(!open);
            assert!(manual::claim(&pool,None).await.unwrap().is_none(),"user pause must not auto-Play");
        }
    }).await;
}

async fn isolated<F, Fut>(body: F)
where
    F: FnOnce(PgPool) -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
{
    let options = PgConnectOptions::from_str(
        &std::env::var("TEST_DATABASE_URL").expect("isolated *_test URL required"),
    )
    .unwrap();
    assert!(options.get_database().unwrap().ends_with("_test"));
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    // Clock resolution may produce equal nanosecond timestamps in parallel cases.
    let backend: i32 = sqlx::query_scalar("select pg_backend_pid()").fetch_one(&admin).await.unwrap();
    let name = format!("continuous_resume_{}_{}_test", std::process::id(), backend);
    sqlx::query(&format!("create database {name}"))
        .execute(&admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let child = pool.clone();
    let result=tokio::task::LocalSet::new().run_until(async move {tokio::task::spawn_local(async move {
        let baseline=include_str!("../migrations/0010_baseline.sql").lines().filter(|line|!line.starts_with('\\')&&!line.starts_with("SET transaction_timeout")&&!line.contains("set_config('search_path'")).collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&baseline).execute(&child).await.unwrap();
        sqlx::raw_sql("set search_path to public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0009_legacy','legacy')").execute(&child).await.unwrap();
        setups_db::migrate::ensure_migrations(&child).await.unwrap();
        body(child).await;
    }).await}).await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with(force)"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}
async fn job(pool: &PgPool) -> scheduler::ChainJob {
    let config = json!({"adaptiveEnabled":true,"lookbackDays":1,"minSetupsPerDay":[0],"minMeanExpectancy":0.15,"study":{"algorithmId":ALGORITHM,"algorithmVersion":"1.1.1","maxSeconds":3600,"maxTrials":8,"seed":42}});
    assert!(
        db::configure(pool, OWNER, ALGORITHM, &config, &[0.0])
            .await
            .unwrap()
    );
    assert!(db::start(pool, OWNER, ALGORITHM).await.unwrap());
    let lease = scheduler::claim_owner(pool, "first-executor")
        .await
        .unwrap()
        .unwrap();
    scheduler::prepare_next(pool, &lease)
        .await
        .unwrap()
        .unwrap()
}
fn identity() -> Value {
    json!({"version":1,"requestHash":"fixture"})
}
async fn snapshot(pool: &PgPool, job: &scheduler::ChainJob) {
    sqlx::query("insert into continuous_runtime_artifacts(generation_id,identity,reserved_bytes,snapshot_manifest,snapshot_bytes) values($1,$2,1048576,'{}',1)").bind(job.generation_id).bind(identity()).execute(pool).await.unwrap();
    sqlx::query(
        "insert into continuous_frozen_chunks values($1,0,decode('01','hex'),repeat('0',64))",
    )
    .bind(job.generation_id)
    .execute(pool)
    .await
    .unwrap();
}
async fn expire(pool: &PgPool) {
    sqlx::query("update continuous_owner_lanes set lease_until=now()-interval '1 second'")
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn user_pause_finishes_full_chain_and_recovers_same_head_before_becoming_paused() {
    isolated(|pool| async move {
        let old = job(&pool).await;
        snapshot(&pool, &old).await;
        recovery::save_checkpoint(&pool, &old, &identity(), b"pause-boundary", 2 * 1024 * 1024).await.unwrap();
        let before: Value = sqlx::query_scalar("select to_jsonb(p) from continuous_processes p").fetch_one(&pool).await.unwrap();
        assert!(db::pause(&pool, OWNER, ALGORITHM).await.unwrap());
        assert!(db::pause(&pool, OWNER, ALGORITHM).await.unwrap());
        let after: Value = sqlx::query_scalar("select to_jsonb(p) from continuous_processes p").fetch_one(&pool).await.unwrap();
        let mut expected = before;
        expected["pause_requested"] = json!(true);
        expected["updated_at"] = after["updated_at"].clone();
        assert_eq!(after, expected, "Pause only changes admission intent");
        let process = db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap();
        assert_eq!(process.pause_state, Some("pausing"));
        assert_eq!(process.status, "running");
        assert!(process.desired_running && process.pause_requested);
        assert!(scheduler::current(&pool, &old).await.unwrap());
        assert!(scheduler::phase(&pool, &old, "searching", None).await.unwrap());
        assert!(scheduler::prepare_next(&pool, &old.lease).await.unwrap().is_none());

        expire(&pool).await;
        let lease = scheduler::claim_owner(&pool, "paused-replacement").await.unwrap().expect("already admitted recovery ignores user pause");
        scheduler::recover_owner(&pool, &lease).await.unwrap();
        let same = recovery::active_job(&pool, &lease).await.unwrap().unwrap();
        assert_eq!((same.study_id, same.generation_id, same.config_revision), (old.study_id, old.generation_id, old.config_revision));
        assert_eq!(same.execution_started_at, old.execution_started_at);
        assert_eq!(same.research_deadline, old.research_deadline);
        assert_eq!(same.observation_cutoff, old.observation_cutoff);
        assert_eq!(recovery::load(&pool, &same, &identity()).await.unwrap().checkpoint.unwrap(), b"pause-boundary");
        scheduler::finish_search(&pool, &same, &json!({"progress":{},"best":{"score":0.2}}), true).await.unwrap();
        assert_eq!(db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap().pause_state, Some("pausing"), "completed search is not full-chain completion");
        let batch = scheduler::persist_replay(&pool, &same, &json!({}), json!({"instruments":[{}]}), &[scheduler::ServiceReplayRun {
            exchange: "bybit".into(), category: "linear".into(), symbol: "BTCUSDT".into(), setups: json!([]), warmup_minutes: 0, evaluated_minutes: 1,
        }]).await.unwrap().unwrap();
        assert_eq!(db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap().pause_state, Some("pausing"), "committed replay still requires analytics/gate/finalize");
        let gate = recovery::Gate { result: json!({"recommendation":{},"analytics":{},"selectedCell":{"tpPct":1,"slPct":1},"meanExpectancy":0.2}), accepted: true, mean: Some(0.2), selected: Some(json!({"tpPct":1,"slPct":1})) };
        assert!(recovery::save_gate(&pool, &same, &identity(), &gate).await.unwrap());
        assert!(scheduler::finalize(&pool, &same, &gate.result, true, gate.mean, gate.selected.as_ref()).await.unwrap());
        assert!(scheduler::finalize(&pool, &same, &gate.result, true, gate.mean, gate.selected.as_ref()).await.unwrap());
        let paused = db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap();
        assert_eq!(paused.pause_state, Some("paused"));
        assert!(paused.pause_requested && paused.desired_running);
        assert!(paused.active_study_id.is_none());
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from adaptive_profile_handoffs where generation_id=$1").bind(same.generation_id).fetch_one(&pool).await.unwrap(), 1);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from replay_runs where batch_id=$1 and status='done'").bind(batch as i32).fetch_one(&pool).await.unwrap(), 1);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(), 0);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from continuous_frozen_chunks").fetch_one(&pool).await.unwrap(), 0);
        scheduler::release(&pool, &lease).await.unwrap();
        assert!(scheduler::claim_owner(&pool, "paused-no-next").await.unwrap().is_none());
        let mut edited = old.config.clone();
        edited["minSetupsPerDay"] = json!([7]);
        assert!(db::configure(&pool, OWNER, ALGORITHM, &edited, &[7.0]).await.unwrap());
        assert!(db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap().pending_config.is_some());
        assert!(db::start(&pool, OWNER, ALGORITHM).await.unwrap());
        sqlx::query("update continuous_processes set next_attempt_at=now()").execute(&pool).await.unwrap();
        let lease = scheduler::claim_owner(&pool, "paused-edit-next").await.unwrap().unwrap();
        let edited_job = scheduler::prepare_next(&pool, &lease).await.unwrap().unwrap();
        assert_eq!(edited_job.spec["minSetupsPerDay"], 7.0);
        assert_eq!(edited_job.config_revision, old.config_revision + 1);
        assert_ne!(edited_job.study_id, old.study_id);
        assert!(db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap().pending_config.is_none());
        scheduler::release(&pool, &lease).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn user_pause_skips_only_its_algorithm_preserves_failure_and_is_independent_of_maintenance() {
    isolated(|pool| async move {
        let old = job(&pool).await;
        assert!(db::pause(&pool, OWNER, ALGORITHM).await.unwrap());
        let failure = json!({"code":"evaluation_failed","message":"visible technical failure"});
        scheduler::fail(&pool, &old, &failure).await.unwrap();
        // A stale pointer to a terminal generation must not project an endless pausing spinner.
        sqlx::query("update continuous_processes set active_generation_id=$1,active_study_id=$2,next_attempt_at=to_timestamp(123),next_slot=7").bind(old.generation_id).bind(old.study_id).execute(&pool).await.unwrap();
        let paused = db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap();
        assert_eq!(paused.pause_state, Some("paused"));
        assert_eq!(paused.status, "error");
        assert_eq!(paused.error, Some(failure));
        assert!(db::pause(&pool, "another-owner", ALGORITHM).await.unwrap() == false);
        let other = "price_drop_volume_spike";
        let mut config = old.config.clone();
        config["study"]["algorithmId"] = json!(other);
        assert!(db::configure(&pool, OWNER, other, &config, &[0.0]).await.unwrap());
        assert!(!db::pause(&pool, OWNER, other).await.unwrap(), "stopped process is not started by Pause");
        assert!(db::start(&pool, OWNER, other).await.unwrap());
        let next = scheduler::prepare_next(&pool, &old.lease).await.unwrap().expect("paused A must not block B");
        assert_eq!(next.algorithm_id, other);
        scheduler::fail(&pool, &next, &json!({"code":"fixture_done","message":"done"})).await.unwrap();
        assert!(db::pause(&pool, OWNER, other).await.unwrap());
        scheduler::release(&pool, &old.lease).await.unwrap();
        assert!(scheduler::claim_owner(&pool, "both-paused").await.unwrap().is_none());
        maintenance::set_paused(&pool, OWNER, true).await.unwrap();
        let before: Value = sqlx::query_scalar("select to_jsonb(p) from continuous_processes p where algorithm_id=$1").bind(ALGORITHM).fetch_one(&pool).await.unwrap();
        assert!(db::start(&pool, OWNER, ALGORITHM).await.unwrap());
        let after: Value = sqlx::query_scalar("select to_jsonb(p) from continuous_processes p where algorithm_id=$1").bind(ALGORITHM).fetch_one(&pool).await.unwrap();
        let mut expected = before;
        expected["pause_requested"] = json!(false);
        expected["updated_at"] = after["updated_at"].clone();
        assert_eq!(after, expected, "Play preserves errors/retries/rotation/IDs/config/backoff");
        assert!(maintenance::status(&pool, OWNER).await.unwrap().admission_paused);
        assert!(scheduler::claim_owner(&pool, "maintenance-still-closed").await.unwrap().is_none());
        maintenance::set_paused(&pool, OWNER, false).await.unwrap();
        assert!(db::get(&pool, OWNER, other).await.unwrap().unwrap().pause_requested);
        let lease = scheduler::claim_owner(&pool, "only-A-resumed").await.unwrap().unwrap();
        assert_eq!(scheduler::prepare_next(&pool, &lease).await.unwrap().unwrap().algorithm_id, ALGORITHM);
        scheduler::release(&pool, &lease).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn user_pause_exhausted_head_remains_visible_and_play_does_not_grant_recovery() {
    isolated(|pool| async move {
        let old = job(&pool).await;
        snapshot(&pool, &old).await;
        let failure = json!({"code":"durable_resume_retry_exhausted","message":"explicit technical recovery required"});
        sqlx::query("update continuous_processes set status='error',retry_count=3,error=$1,next_attempt_at=to_timestamp(123)").bind(&failure).execute(&pool).await.unwrap();
        scheduler::release(&pool, &old.lease).await.unwrap();
        assert!(db::pause(&pool, OWNER, ALGORITHM).await.unwrap());
        let paused = db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap();
        assert_eq!(paused.status, "error");
        assert_eq!(paused.pause_state, Some("pausing"));
        assert_eq!(paused.error, Some(failure.clone()));
        assert_eq!(paused.active_study_id, Some(old.study_id));
        assert!(db::start(&pool, OWNER, ALGORITHM).await.unwrap(), "Play removes only user pause even on a blocked head");
        let resumed = db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap();
        assert_eq!(resumed.status, "error");
        assert_eq!(resumed.pause_state, None);
        assert!(!resumed.pause_requested);
        assert_eq!(resumed.error, Some(failure));
        assert_eq!(resumed.active_study_id, Some(old.study_id));
        assert_eq!(sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes").fetch_one(&pool).await.unwrap(), 3);
        assert!(scheduler::claim_owner(&pool, "no-budget-from-play").await.unwrap().is_none());
        assert!(!db::start(&pool, OWNER, ALGORITHM).await.unwrap(), "ordinary Start remains distinct from explicit recovery");
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(), 1, "Pause/Play never discard the admitted durable head");
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn user_pause_races_with_admission_and_stop_without_cancelling_or_reusing_heads() {
    isolated(|pool| async move {
        let first = job(&pool).await;
        scheduler::finish_search(&pool, &first, &json!({"progress":{},"best":null}), true).await.unwrap();
        assert!(scheduler::finalize(&pool, &first, &json!({"reason":"no_winner"}), false, None, None).await.unwrap());
        let mut previous_study = first.study_id;
        for _ in 0..6 {
            sqlx::query("update continuous_processes set next_attempt_at=now() where owner_id=$1").bind(OWNER).execute(&pool).await.unwrap();
            let (paused, admitted) = tokio::join!(db::pause(&pool, OWNER, ALGORITHM), scheduler::prepare_next(&pool, &first.lease));
            assert!(paused.unwrap());
            if let Some(admitted) = admitted.unwrap() {
                assert_ne!(admitted.study_id, previous_study);
                previous_study = admitted.study_id;
                assert!(scheduler::current(&pool, &admitted).await.unwrap(), "Pause must not cancel the admission that won the lock");
            }
            assert!(scheduler::prepare_next(&pool, &first.lease).await.unwrap().is_none(), "no new head after committed Pause");
            let (started, stopped) = tokio::join!(db::start(&pool, OWNER, ALGORITHM), db::stop(&pool, OWNER, ALGORITHM));
            let _ = started.unwrap();
            assert!(stopped.unwrap());
            let stopping = db::get(&pool, OWNER, ALGORITHM).await.unwrap().unwrap();
            assert_eq!(stopping.status, "stopping");
            assert!(!stopping.pause_requested);
            assert_eq!(stopping.pause_state, None);
            assert!(!db::pause(&pool, OWNER, ALGORITHM).await.unwrap());
            assert!(!db::start(&pool, OWNER, ALGORITHM).await.unwrap());
            scheduler::drain_stops(&pool, &first.lease).await.unwrap();
            assert!(db::start(&pool, OWNER, ALGORITHM).await.unwrap());
        }
        scheduler::release(&pool, &first.lease).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn maintenance_drain_recovers_same_generation_then_finishes_without_start_or_retry_reset() {
    isolated(|pool| async move {
        assert_eq!(
            maintenance::status(&pool, OWNER).await.unwrap().state,
            "running"
        );
        let old = job(&pool).await;
        snapshot(&pool, &old).await;
        recovery::save_checkpoint(&pool, &old, &identity(), b"first-boundary", 2 * 1024 * 1024)
            .await
            .unwrap();
        sqlx::query("update continuous_processes set retry_count=2")
            .execute(&pool)
            .await
            .unwrap();
        let drained = maintenance::set_paused(&pool, OWNER, true).await.unwrap();
        assert_eq!(drained.state, "draining");
        assert_eq!(drained.active_chains, 1);
        assert_eq!(drained.resumable_chains, 1);
        assert_eq!(
            maintenance::set_paused(&pool, OWNER, true)
                .await
                .unwrap()
                .updated_at,
            drained.updated_at
        );
        assert!(
            scheduler::prepare_next(&pool, &old.lease)
                .await
                .unwrap()
                .is_none()
        );
        expire(&pool).await;
        let lease = scheduler::claim_owner(&pool, "replacement")
            .await
            .unwrap()
            .expect("active recovery must be admitted under drain");
        scheduler::recover_owner(&pool, &lease).await.unwrap();
        let same = recovery::active_job(&pool, &lease).await.unwrap().unwrap();
        assert_eq!(
            (same.generation_id, same.study_id, same.observation_cutoff),
            (old.generation_id, old.study_id, old.observation_cutoff)
        );
        assert_eq!(
            same.research_deadline.unwrap().timestamp_micros(),
            old.research_deadline.unwrap().timestamp_micros()
        );
        assert_eq!(
            same.execution_started_at.timestamp_micros(),
            old.execution_started_at.timestamp_micros()
        );
        assert_eq!(same.spec, old.spec);
        assert_eq!(
            sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes")
                .fetch_one(&pool)
                .await
                .unwrap(),
            3,
            "abandoned executor charges the third recovery at claim, which must still run"
        );
        assert!(
            recovery::save_checkpoint(&pool, &old, &identity(), b"stale", 2 * 1024 * 1024)
                .await
                .is_err()
        );
        let restored = recovery::load(&pool, &same, &identity()).await.unwrap();
        assert_eq!(restored.checkpoint.unwrap(), b"first-boundary");
        scheduler::finish_search(&pool, &same, &json!({"progress":{},"best":null}), true)
            .await
            .unwrap();
        let gate = recovery::Gate {
            result: json!({"best":null,"reason":"no_winner"}),
            accepted: false,
            mean: None,
            selected: None,
        };
        assert!(
            recovery::save_gate(&pool, &same, &identity(), &gate)
                .await
                .unwrap()
        );
        assert!(
            scheduler::finalize(&pool, &same, &gate.result, false, None, None)
                .await
                .unwrap()
        );
        assert!(
            scheduler::finalize(&pool, &same, &gate.result, false, None, None)
                .await
                .unwrap(),
            "exact lost-response retry is idempotent"
        );
        assert_eq!(
            maintenance::status(&pool, OWNER).await.unwrap().state,
            "drained"
        );
        assert!(
            scheduler::claim_owner(&pool, "drained")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_frozen_chunks")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            setups_db::optimization::get(&pool, same.study_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "completed"
        );
        assert_eq!(
            maintenance::set_paused(&pool, OWNER, false)
                .await
                .unwrap()
                .state,
            "running"
        );
        assert!(
            sqlx::query_scalar::<_, bool>("select desired_running from continuous_processes")
                .fetch_one(&pool)
                .await
                .unwrap()
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn checkpoint_replacement_is_bounded_detects_corruption_and_stop_reclaims_only_private_data()
{
    isolated(|pool| async move {
        let job = job(&pool).await;
        snapshot(&pool, &job).await;
        let first = recovery::save_checkpoint(&pool, &job, &identity(), b"first", 2 * 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(
            recovery::save_checkpoint(&pool, &job, &identity(), b"first", 2 * 1024 * 1024)
                .await
                .unwrap(),
            first
        );
        assert_eq!(
            recovery::save_checkpoint(&pool, &job, &identity(), b"second", 2 * 1024 * 1024)
                .await
                .unwrap(),
            first + 1
        );
        assert!(
            recovery::save_checkpoint(
                &pool,
                &job,
                &identity(),
                &vec![0; recovery::MAX_CHECKPOINT_BYTES + 1],
                2 * 1024 * 1024
            )
            .await
            .is_err()
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts")
                .fetch_one(&pool)
                .await
                .unwrap(),
            1
        );
        assert!(
            recovery::load(&pool, &job, &json!({"version":2}))
                .await
                .is_err()
        );
        sqlx::query("update continuous_runtime_artifacts set checkpoint=decode('00','hex')")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            recovery::load(&pool, &job, &identity())
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("corrupt")
        );
        scheduler::finish_search(&pool, &job, &json!({"progress":{},"best":null}), true)
            .await
            .unwrap();
        db::stop(&pool, OWNER, ALGORITHM).await.unwrap();
        assert!(
            recovery::save_checkpoint(&pool, &job, &identity(), b"after-stop", 2 * 1024 * 1024)
                .await
                .is_err()
        );
        db::cleanup_stopped(&pool, OWNER, ALGORITHM, &job.lease)
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_frozen_chunks")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            setups_db::optimization::get(&pool, job.study_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "completed"
        );
        assert_eq!(recovery::reclaim_orphans(&pool).await.unwrap(), 0);
    })
    .await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn repeated_same_generation_storage_reservation_replaces_itself_under_tight_quota() {
    isolated(|pool| async move {
        let job = job(&pool).await;
        let bytes: i64 = sqlx::query_scalar("select pg_database_size(current_database())::bigint")
            .fetch_one(&pool)
            .await
            .unwrap();
        let estimate = 1024 * 1024;
        let limit = bytes + estimate + 256 * 1024;
        for _ in 0..8 {
            let admission =
                scheduler::reserve_storage(&pool, &job, estimate, limit, &Default::default())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(
                admission.admitted,
                "same reservation double-counted: requested={} limit={}",
                admission.requested, limit
            );
            assert!(
                sqlx::query_scalar::<_, i64>("select reserved_bytes from continuous_generations")
                    .fetch_one(&pool)
                    .await
                    .unwrap()
                    <= estimate
            );
        }
        scheduler::finish_search(
            &pool,
            &job,
            &json!({"progress":{},"best":null,"fixture":"x".repeat(65536)}),
            true,
        )
        .await
        .unwrap();
        assert!(
            scheduler::reserve_storage(&pool, &job, estimate, limit, &Default::default())
                .await
                .unwrap()
                .unwrap()
                .admitted
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn uncommitted_acquisition_recovers_same_window_and_original_expired_deadline_without_reset()
{
    isolated(|pool|async move {
        let old=job(&pool).await;
        sqlx::query("update continuous_generations set research_deadline=execution_started_at-interval '1 second'").execute(&pool).await.unwrap();
        expire(&pool).await;
        let lease=scheduler::claim_owner(&pool,"after-acquisition-crash").await.unwrap().unwrap();
        scheduler::recover_owner(&pool,&lease).await.unwrap();
        let same=recovery::active_job(&pool,&lease).await.unwrap().unwrap();
        assert_eq!((same.generation_id,same.study_id,&same.spec),(old.generation_id,old.study_id,&old.spec));
        assert!(same.research_deadline.unwrap()<chrono::Utc::now());
        assert!(!recovery::load(&pool,&same,&identity()).await.unwrap().snapshot_committed);
        assert_eq!(sqlx::query_scalar::<_,i32>("select retry_count from continuous_processes").fetch_one(&pool).await.unwrap(),1,"crashed acquisition is charged once at takeover, not a new generation");
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn incompatible_generation_fails_visibly_preserves_completed_child_and_reclaims_runtime_orphans()
 {
    isolated(|pool| async move {
        let old = job(&pool).await;
        snapshot(&pool, &old).await;
        let result = json!({"progress":{},"best":null,"historicalSentinel":1.2345678901234567});
        scheduler::finish_search(&pool, &old, &result, true)
            .await
            .unwrap();
        sqlx::query("update continuous_generations set resume_version=999")
            .execute(&pool)
            .await
            .unwrap();
        maintenance::set_paused(&pool, OWNER, true).await.unwrap();
        expire(&pool).await;
        let lease = scheduler::claim_owner(&pool, "unsupported")
            .await
            .unwrap()
            .unwrap();
        scheduler::recover_owner(&pool, &lease).await.unwrap();
        assert!(recovery::active_job(&pool, &lease).await.unwrap().is_none());
        let error: Value = sqlx::query_scalar("select error from continuous_generations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(error["code"], "resume_version_incompatible");
        let completed = setups_db::optimization::get(&pool, old.study_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completed.status, "completed");
        assert_eq!(completed.result, Some(result));
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes")
                .fetch_one(&pool)
                .await
                .unwrap(),
            1
        );
        maintenance::set_paused(&pool, OWNER, false).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes")
                .fetch_one(&pool)
                .await
                .unwrap(),
            1
        );
        // Emulate an orphan left after a committed terminal transition; only the
        // private generation-owned row/chunks may be reclaimed by startup GC.
        sqlx::query(
            "insert into continuous_runtime_artifacts(generation_id,identity) values($1,'{}')",
        )
        .bind(old.generation_id)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(recovery::reclaim_orphans(&pool).await.unwrap(), 1);
        assert_eq!(
            setups_db::optimization::get(&pool, old.study_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "completed"
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn uncertain_recovery_claims_are_bounded_keep_head_and_explicit_recovery_retries_same_ids() {
    isolated(|pool| async move {
        let mut current = job(&pool).await;
        snapshot(&pool, &current).await;
        recovery::save_checkpoint(&pool, &current, &identity(), b"committed", 2 * 1024 * 1024)
            .await
            .unwrap();
        let original = current.clone();
        let error =
            json!({"code":"persistence_unconfirmed","message":"lost durable acknowledgement"});
        for attempts in 0..=3 {
            assert!(recovery::defer(&pool, &current, &error).await.unwrap());
            assert!(
                recovery::defer(&pool, &current, &error).await.unwrap(),
                "lost defer ACK must be idempotent"
            );
            assert_eq!(
                sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                attempts
            );
            assert!(
                recovery::active_job(&pool, &current.lease)
                    .await
                    .unwrap()
                    .is_none(),
                "backoff applies even with active IDs"
            );
            scheduler::release(&pool, &current.lease).await.unwrap();
            assert!(
                scheduler::claim_owner(&pool, "too-early")
                    .await
                    .unwrap()
                    .is_none()
            );
            sqlx::query(
                "update continuous_processes set next_attempt_at=now()-interval '1 second'",
            )
            .execute(&pool)
            .await
            .unwrap();
            if attempts == 3 {
                break;
            }
            let lease = scheduler::claim_owner(&pool, "bounded-recovery")
                .await
                .unwrap()
                .unwrap();
            scheduler::recover_owner(&pool, &lease).await.unwrap();
            current = recovery::active_job(&pool, &lease)
                .await
                .unwrap()
                .expect("third charged claim must actually run");
            assert_eq!(
                (
                    current.generation_id,
                    current.study_id,
                    current.research_deadline
                ),
                (
                    original.generation_id,
                    original.study_id,
                    original.research_deadline
                )
            );
            // Retrying an identical checkpoint or writing phase/progress is not
            // evidence of a new frontier and must not reset failed recoveries.
            recovery::save_checkpoint(&pool, &current, &identity(), b"committed", 2 * 1024 * 1024)
                .await
                .unwrap();
            scheduler::phase(
                &pool,
                &current,
                "searching",
                Some(&json!({"evaluatedCandidates":1})),
            )
            .await
            .unwrap();
            assert_eq!(
                sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                attempts + 1
            );
        }
        assert!(
            scheduler::claim_owner(&pool, "no-fourth")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            db::get(&pool, OWNER, ALGORITHM)
                .await
                .unwrap()
                .unwrap()
                .error
                .unwrap()["code"],
            "durable_resume_retry_exhausted"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("select status from continuous_generations")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "running"
        );
        assert_eq!(
            sqlx::query_scalar::<_, Vec<u8>>("select checkpoint from continuous_runtime_artifacts")
                .fetch_one(&pool)
                .await
                .unwrap(),
            b"committed"
        );
        maintenance::set_paused(&pool, OWNER, true).await.unwrap();
        maintenance::set_paused(&pool, OWNER, false).await.unwrap();
        assert!(
            scheduler::claim_owner(&pool, "maintenance-is-not-start")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !db::start(&pool, OWNER, ALGORITHM).await.unwrap(),
            "new Start cannot silently retry an exhausted head"
        );
        assert!(db::retry_recovery(&pool, OWNER, ALGORITHM).await.unwrap());
        assert_eq!(sqlx::query_scalar::<_,i32>("select retry_count from continuous_processes").fetch_one(&pool).await.unwrap(),3);
        assert!(!db::retry_recovery(&pool, OWNER, ALGORITHM).await.unwrap());
        let lease = scheduler::claim_owner(&pool, "explicit-same-head-retry")
            .await
            .unwrap()
            .unwrap();
        scheduler::recover_owner(&pool, &lease).await.unwrap();
        let same = recovery::active_job(&pool, &lease).await.unwrap().unwrap();
        assert_eq!(
            (same.generation_id, same.study_id, same.research_deadline),
            (
                original.generation_id,
                original.study_id,
                original.research_deadline
            )
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_generations")
                .fetch_one(&pool)
                .await
                .unwrap(),
            1
        );
        assert!(recovery::defer(&pool,&same,&json!({"code":"persistence_unconfirmed"})).await.unwrap());
        assert_eq!(db::get(&pool,OWNER,ALGORITHM).await.unwrap().unwrap().error.unwrap()["code"],"durable_resume_retry_exhausted");
        db::stop(&pool, OWNER, ALGORITHM).await.unwrap();
        scheduler::drain_stops(&pool, &lease).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn queued_or_stopping_other_algorithm_cannot_bypass_active_backoff_or_exhaustion() {
    isolated(|pool|async move {
        const OTHER:&str="price_drop_volume_spike";
        let original=job(&pool).await;snapshot(&pool,&original).await;
        recovery::save_checkpoint(&pool,&original,&identity(),b"retained-head",2*1024*1024).await.unwrap();
        let mut other=original.config.clone();other["study"]["algorithmId"]=OTHER.into();
        db::configure(&pool,OWNER,OTHER,&other,&[0.0]).await.unwrap();db::start(&pool,OWNER,OTHER).await.unwrap();
        recovery::defer(&pool,&original,&json!({"code":"persistence_unconfirmed"})).await.unwrap();
        scheduler::release(&pool,&original.lease).await.unwrap();
        assert!(scheduler::claim_owner(&pool,"queued-b-cannot-skip-a-backoff").await.unwrap().is_none());
        sqlx::query("update continuous_processes set retry_count=3,error='{\"code\":\"durable_resume_retry_exhausted\"}',next_attempt_at=now()-interval '1 second' where algorithm_id=$1").bind(ALGORITHM).execute(&pool).await.unwrap();
        assert!(scheduler::claim_owner(&pool,"queued-b-cannot-authorize-fourth-a").await.unwrap().is_none());
        db::stop(&pool,OWNER,OTHER).await.unwrap();
        let housekeeping=scheduler::claim_owner(&pool,"stop-b-only").await.unwrap().expect("Stop B must remain drainable");
        scheduler::recover_owner(&pool,&housekeeping).await.unwrap();
        assert!(recovery::active_job(&pool,&housekeeping).await.unwrap().is_none(),"housekeeping lease must not resume latched A");
        assert!(scheduler::prepare_next(&pool,&housekeeping).await.unwrap().is_none());
        assert_eq!(db::get(&pool,OWNER,OTHER).await.unwrap().unwrap().status,"stopped");
        assert_eq!(db::get(&pool,OWNER,ALGORITHM).await.unwrap().unwrap().error.unwrap()["code"],"durable_resume_retry_exhausted");
        assert_eq!(sqlx::query_scalar::<_,String>("select status from continuous_generations").fetch_one(&pool).await.unwrap(),"running");
        assert_eq!(sqlx::query_scalar::<_,Vec<u8>>("select checkpoint from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(),b"retained-head");
        scheduler::release(&pool,&housekeeping).await.unwrap();db::start(&pool,OWNER,OTHER).await.unwrap();
        assert!(scheduler::claim_owner(&pool,"restarted-b-still-cannot-bypass-a").await.unwrap().is_none());
        assert!(!db::start(&pool,OWNER,ALGORITHM).await.unwrap());
        assert!(db::retry_recovery(&pool,OWNER,ALGORITHM).await.unwrap());
        let lease=scheduler::claim_owner(&pool,"explicitly-retry-a").await.unwrap().unwrap();scheduler::recover_owner(&pool,&lease).await.unwrap();
        let same=recovery::active_job(&pool,&lease).await.unwrap().unwrap();
        assert_eq!((same.generation_id,same.study_id,same.research_deadline),(original.generation_id,original.study_id,original.research_deadline));
    }).await;
}

async fn third_charged_attempt(pool: &PgPool) -> scheduler::ChainJob {
    let mut current = job(pool).await;
    snapshot(pool, &current).await;
    recovery::save_checkpoint(
        pool,
        &current,
        &identity(),
        b"third-attempt-head",
        2 * 1024 * 1024,
    )
    .await
    .unwrap();
    for count in 1..=3 {
        recovery::defer(pool, &current, &json!({"code":"persistence_unconfirmed"}))
            .await
            .unwrap();
        scheduler::release(pool, &current.lease).await.unwrap();
        sqlx::query("update continuous_processes set next_attempt_at=now()-interval '1 second'")
            .execute(pool)
            .await
            .unwrap();
        let lease = scheduler::claim_owner(pool, "charged-attempt")
            .await
            .unwrap()
            .unwrap();
        scheduler::recover_owner(pool, &lease).await.unwrap();
        current = recovery::active_job(pool, &lease)
            .await
            .unwrap()
            .expect("each of the three authorized attempts must execute");
        assert_eq!(
            sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes")
                .fetch_one(pool)
                .await
                .unwrap(),
            count
        );
    }
    current
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn third_recovery_crash_before_defer_gets_metadata_only_latch_not_a_fourth_attempt() {
    for stop_other in [true, false] {
        isolated(move |pool| async move {
            const OTHER: &str = "price_drop_volume_spike";
            let old = third_charged_attempt(&pool).await;
            if stop_other {
                let mut config = old.config.clone();
                config["study"]["algorithmId"] = OTHER.into();
                db::configure(&pool, OWNER, OTHER, &config, &[0.0])
                    .await
                    .unwrap();
                db::start(&pool, OWNER, OTHER).await.unwrap();
                db::stop(&pool, OWNER, OTHER).await.unwrap();
            }
            expire(&pool).await; // Crash: no defer/error write and no clean release.
            let latch = scheduler::claim_owner(&pool, "metadata-only-exhaustion")
                .await
                .unwrap()
                .expect("third crash must become visible even without Stop B");
            scheduler::recover_owner(&pool, &latch).await.unwrap();
            assert!(
                recovery::active_job(&pool, &latch).await.unwrap().is_none(),
                "housekeeping/refencing cannot authorize a fourth execution"
            );
            assert_eq!(
                db::get(&pool, OWNER, ALGORITHM)
                    .await
                    .unwrap()
                    .unwrap()
                    .error
                    .unwrap()["code"],
                "durable_resume_retry_exhausted"
            );
            if stop_other {
                assert_eq!(
                    db::get(&pool, OWNER, OTHER).await.unwrap().unwrap().status,
                    "stopped"
                );
            }
            assert_eq!(
                sqlx::query_scalar::<_, Vec<u8>>(
                    "select checkpoint from continuous_runtime_artifacts"
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                b"third-attempt-head"
            );
            if !stop_other {
                scheduler::release(&pool, &latch).await.unwrap();
                assert!(scheduler::claim_owner(&pool, "no-metadata-spin").await.unwrap().is_none());
            }
            assert!(!db::start(&pool, OWNER, ALGORITHM).await.unwrap());
            assert!(db::retry_recovery(&pool, OWNER, ALGORITHM).await.unwrap());
            if stop_other {
                assert!(recovery::active_job(&pool,&latch).await.unwrap().is_none());
                expire(&pool).await; // Unconsumed request survives abandonment of housekeeping.
            }
            let retry = scheduler::claim_owner(&pool, "explicit-after-crash")
                .await
                .unwrap()
                .unwrap();
            scheduler::recover_owner(&pool, &retry).await.unwrap();
            let same = recovery::active_job(&pool, &retry).await.unwrap().unwrap();
            assert_eq!(
                (same.generation_id, same.study_id, same.research_deadline),
                (old.generation_id, old.study_id, old.research_deadline)
            );
            assert_eq!(sqlx::query_scalar::<_,Vec<u8>>("select checkpoint from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(),b"third-attempt-head");
            expire(&pool).await; // Once claimed, a crash must not give another execution.
            let metadata = scheduler::claim_owner(&pool,"explicit-crash").await.unwrap().unwrap();
            scheduler::recover_owner(&pool,&metadata).await.unwrap();
            assert!(recovery::active_job(&pool,&metadata).await.unwrap().is_none());
            assert_eq!(db::get(&pool,OWNER,ALGORITHM).await.unwrap().unwrap().error.unwrap()["code"],"durable_resume_retry_exhausted");
            scheduler::release(&pool,&metadata).await.unwrap();
            assert!(scheduler::claim_owner(&pool,"no-extra-execution").await.unwrap().is_none());
        })
        .await;
    }
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn clean_suspension_of_charged_third_attempt_continues_without_recharge_or_new_head() {
    isolated(|pool| async move {
        let mut current = third_charged_attempt(&pool).await;
        let original = current.clone();
        for _ in 0..3 {
            scheduler::release(&pool, &current.lease).await.unwrap(); // joined graceful pause, no durable advancement
            let lease = scheduler::claim_owner(&pool, "clean-third-continuation")
                .await
                .unwrap()
                .expect("clean suspension must not exhaust its already charged attempt");
            scheduler::recover_owner(&pool, &lease).await.unwrap();
            current = recovery::active_job(&pool, &lease).await.unwrap().unwrap();
            assert_eq!(
                (
                    current.generation_id,
                    current.study_id,
                    current.research_deadline
                ),
                (
                    original.generation_id,
                    original.study_id,
                    original.research_deadline
                )
            );
            scheduler::phase(
                &pool,
                &current,
                "searching",
                Some(&json!({"evaluatedCandidates":1})),
            )
            .await
            .unwrap();
            scheduler::heartbeat(&pool, &lease).await.unwrap();
            recovery::save_checkpoint(
                &pool,
                &current,
                &identity(),
                b"third-attempt-head",
                2 * 1024 * 1024,
            )
            .await
            .unwrap();
            assert_eq!(
                sqlx::query_scalar::<_, i32>("select retry_count from continuous_processes")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                3,
                "phase/heartbeat/exact checkpoint do not reset or recharge"
            );
        }
        recovery::defer(&pool, &current, &json!({"code":"persistence_unconfirmed"}))
            .await
            .unwrap();
        scheduler::release(&pool, &current.lease).await.unwrap();
        assert_eq!(
            db::get(&pool, OWNER, ALGORITHM)
                .await
                .unwrap()
                .unwrap()
                .error
                .unwrap()["code"],
            "durable_resume_retry_exhausted"
        );
        assert!(
            scheduler::claim_owner(&pool, "failed-third-is-not-clean-pause")
                .await
                .unwrap()
                .is_none()
        );
    })
    .await;
}
