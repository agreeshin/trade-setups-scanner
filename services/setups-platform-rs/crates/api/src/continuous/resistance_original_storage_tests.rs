//! Authored against the real native fixture. NOT executed in the storage draft.
use super::*;

fn configured(job:&ChainJob)->Admitted {
    let mut value=admitted(job);
    value.spec.objective.min_mean_expectancy=job.config["minMeanExpectancy"].as_f64().unwrap();
    value
}
async fn archived(pool:&PgPool,job:&ChainJob)->Value {
    sqlx::query_scalar("select jsonb_build_object('result',coalesce(g.result,(select r.gate_result from continuous_runtime_artifacts r where r.generation_id=g.id)),'status',g.status,'reference',g.replay_manifest->'nativeOriginal','artifact',a.id,'key',a.artifact_key,'identity',a.identity,'numerical',a.numerical_snapshot,'kernel',o.kernel,'hash',o.payload_sha256,'minutes',o.minutes,'utc',o.utc_daily,'private',exists(select 1 from continuous_runtime_artifacts r where r.generation_id=g.id),'study',s.result) from continuous_generations g join optimization_studies s on s.id=g.study_id left join study_expectancy_artifacts a on a.id=g.expectancy_artifact_id left join study_original_outcomes o on o.artifact_id=a.id where g.id=$1")
        .bind(job.generation_id).fetch_one(pool).await.unwrap()
}
async fn pending(pool:&PgPool,job:&ChainJob,config:&ContinuousRuntimeConfig)->Value {
    let (fault,calls)=lost_ack("native_gate");
    let error=run_with_handoff_policy(pool,job,configured(job),"http://127.0.0.1:1","unused",config,
        &CancellationToken::new(),&CancellationToken::new(),&fault,storage::HandoffPolicy::Blocked).await.unwrap_err();
    assert_eq!(error.code,"persistence_unconfirmed","{}",error.message);
    assert_eq!(calls.load(Ordering::SeqCst),3);
    let saved=archived(pool,job).await;
    assert_eq!(saved["status"],"running");assert_eq!(saved["private"],true);
    assert!(saved["artifact"].is_number());
    assert_eq!(saved["kernel"],setups_db::expectancy::resistance::KERNEL);
    assert_eq!(saved["reference"]["artifactKey"],saved["key"]);
    assert_eq!(saved["reference"]["minutesSha256"],saved["hash"]);
    assert!(setups_db::study_presentation::next_initial(pool).await.unwrap().is_none(),"a private committed gate is not yet a completed PNG source");
    saved
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL; draft not executed"]
async fn original_gate_ack_restart_cleanup_preserves_exact_source_and_nonpass() {
    for threshold in [-2.0,2.0] {
        super::super::super::persistence_tests::isolated(move|pool|async move {
            let (job,config,identity)=fixture_with_threshold(&pool,120,configured,threshold).await;
            let before=pending(&pool,&job,&config).await;
            assert_eq!(before["result"]["analytics"]["winner"],before["study"]["best"]);
            assert_eq!(before["result"]["analytics"]["gatePassed"],threshold<0.0);
            if threshold>0.0 {assert!(before["result"]["analytics"]["winner"]["recommendation"].is_null());}
            let old_id=before["artifact"].as_i64().unwrap();
            let owner=job.lease.owner_id.clone();
            let saved=setups_db::expectancy::get(&pool,&owner,old_id).await.unwrap().unwrap();
            let proof=setups_db::expectancy::resistance::decode_proof(&saved.identity).unwrap().unwrap();
            let source=setups_db::expectancy::saved_source(&pool,&owner,job.generation_id).await.unwrap();
            assert!(source.is_none(),"running generation is not a completed GET source");
            let search:Value=sqlx::query_scalar("select result from optimization_studies where id=$1").bind(job.study_id).fetch_one(&pool).await.unwrap();
            let replay:Value=sqlx::query_scalar("select replay_manifest from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
            setups_db::expectancy::resistance::validate_source(&saved.identity,&saved.numerical_snapshot,&job.spec,&search,&replay,&proof.study_identity,job.observation_cutoff).unwrap();
            let mut changed=saved.identity.clone();changed.slot_id+=1;
            assert!(setups_db::expectancy::resistance::validate_source(&changed,&saved.numerical_snapshot,&job.spec,&search,&replay,&proof.study_identity,job.observation_cutoff).is_err());
            let mut changed=saved.numerical_snapshot.clone();
            changed["daily"]["value"][0]["rowCount"]=json!(changed["daily"]["value"][0]["rowCount"].as_u64().unwrap()+1);
            assert!(setups_db::expectancy::resistance::validate_source(&saved.identity,&changed,&job.spec,&search,&replay,&proof.study_identity,job.observation_cutoff).is_err(),"exact scientific weights are hash-bound, not inferred from closed support");
            let resumed=recover(&pool,&job).await;
            let gate=recovery::load(&pool,&resumed,&identity).await.unwrap().gate.unwrap();
            let points:Vec<setups_db::study_display::OriginalMinute>=serde_json::from_value(before["minutes"].clone()).unwrap();
            assert!(!recovery::save_gate_with_expectancy_minutes(&pool,&job,&identity,&gate,Some((&saved.identity,&saved.numerical_snapshot)),Some(&points)).await.unwrap(),"stale writer cannot mutate the gate/archive");
            run_with_handoff_policy(&pool,&resumed,configured(&resumed),"http://127.0.0.1:1","unused",&config,
                &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),storage::HandoffPolicy::Blocked).await.unwrap();
            let after=archived(&pool,&resumed).await;
            assert_eq!(after["status"],"completed");assert_eq!(after["private"],false);
            for key in ["result","reference","artifact","key","identity","numerical","kernel","hash","minutes","utc","study"] {assert_eq!(before[key],after[key],"{key}");}
            assert!(storage::finalize(&pool,&resumed,&identity,&gate).await.unwrap(),"completed ACK verifies durable original without private input");
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_expectancy_artifacts where source_generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap(),1);
        }).await;
    }
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL; draft not executed"]
async fn original_late_gate_abort_rolls_back_archive_reference_but_retains_intent_and_input() {
    super::super::super::persistence_tests::isolated(|pool|async move {
        let (job,config,identity)=fixture(&pool,120,admitted).await;
        sqlx::raw_sql("create function abort_original_gate() returns trigger language plpgsql as $$ begin if new.gate_result is not null then raise exception 'test_original_gate_abort' using errcode='23514';end if;return new;end $$;create trigger abort_original_gate before update on continuous_runtime_artifacts for each row execute function abort_original_gate();").execute(&pool).await.unwrap();
        let error=run_with_handoff_policy(&pool,&job,admitted(&job),"http://127.0.0.1:1","unused",&config,
            &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),storage::HandoffPolicy::Blocked).await.unwrap_err();
        assert_eq!(error.code,"database_error");
        let state=archived(&pool,&job).await;
        assert_eq!(state["private"],true);assert!(state["artifact"].is_null());assert!(state["reference"].is_null());
        assert!(recovery::load(&pool,&job,&identity).await.unwrap().gate.is_none());
        // Same error classification, different narrow native retention policy.
        db::fail(&pool,&job,&json!({"code":error.code,"message":error.message})).await.unwrap();
        let state=archived(&pool,&job).await;assert_eq!(state["status"],"running");assert_eq!(state["private"],true);
        assert_eq!(sqlx::query_scalar::<_,i64>("select active_generation_id from continuous_processes where owner_id=$1 and algorithm_id=$2").bind(&job.lease.owner_id).bind(&job.algorithm_id).fetch_one(&pool).await.unwrap(),job.generation_id);
        recovery::reclaim_orphans(&pool).await.unwrap();assert_eq!(archived(&pool,&job).await["private"],true);
        sqlx::raw_sql("drop trigger abort_original_gate on continuous_runtime_artifacts;drop function abort_original_gate();").execute(&pool).await.unwrap();
        assert!(setups_db::continuous::stop(&pool,&job.lease.owner_id,&job.algorithm_id).await.unwrap());
        db::drain_stops(&pool,&job.lease).await.unwrap();
        recovery::reclaim_orphans(&pool).await.unwrap();
        assert_eq!(archived(&pool,&job).await["private"],true,"Stop stops work but is not permission to discard a required original's frozen source");
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL; draft not executed"]
async fn original_missing_durable_archive_blocks_finalize_without_cleanup_or_unavailable_fallback() {
    super::super::super::persistence_tests::isolated(|pool|async move {
        let (job,config,identity)=fixture(&pool,120,admitted).await;
        let saved=pending(&pool,&job,&config).await;
        let gate=recovery::load(&pool,&job,&identity).await.unwrap().gate.unwrap();
        // Isolated corruption injection, not any production repair/deletion.
        sqlx::query("delete from study_original_outcomes where artifact_id=$1").bind(saved["artifact"].as_i64().unwrap()).execute(&pool).await.unwrap();
        assert!(recovery::load(&pool,&job,&identity).await.is_err());
        assert!(storage::finalize(&pool,&job,&identity,&gate).await.is_err());
        let after=archived(&pool,&job).await;assert_eq!(after["private"],true);assert_eq!(after["status"],"running");
        assert_eq!(after["study"],saved["study"]);assert_eq!(after["reference"],saved["reference"]);
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL; draft not executed"]
async fn original_pre_extension_committed_gate_stays_unavailable_without_reconstruction() {
    super::super::super::persistence_tests::isolated(|pool|async move {
        let (job,config,identity)=fixture(&pool,120,admitted).await;
        let saved=pending(&pool,&job,&config).await;
        // Model ONLY pre-extension storage metadata on genuine native science.
        // No legacy best is synthesized; no numerical inputs/results change.
        sqlx::query("update continuous_generations set expectancy_artifact_id=null,replay_manifest=replay_manifest-'nativeOriginal' where id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
        sqlx::query("update replay_batches set expectancy_artifact_id=null where continuous_generation_id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
        sqlx::query("update continuous_runtime_artifacts set gate_expectancy_required=false where generation_id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
        sqlx::query("delete from study_expectancy_artifacts where id=$1").bind(saved["artifact"].as_i64().unwrap()).execute(&pool).await.unwrap();
        let gate=recovery::load(&pool,&job,&identity).await.unwrap().gate.unwrap();
        run_with_handoff_policy(&pool,&job,admitted(&job),"http://127.0.0.1:1","unused",&config,
            &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),storage::HandoffPolicy::Blocked).await.unwrap();
        let after=archived(&pool,&job).await;
        assert_eq!(after["status"],"completed");assert_eq!(after["result"],gate.result);
        assert_eq!(after["study"],saved["study"]);assert!(after["reference"].is_null());assert!(after["artifact"].is_null());
        assert_eq!(after["private"],false,"old gates keep their original allowed cleanup contract");
    }).await;
}

async fn completed_original(pool:&PgPool,threshold:f64)->(ChainJob,Value) {
    let (job,config,_)=fixture_with_threshold(pool,120,configured,threshold).await;
    run_with_handoff_policy(pool,&job,configured(&job),"http://127.0.0.1:1","unused",&config,
        &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),storage::HandoffPolicy::Blocked).await.unwrap();
    let saved=archived(pool,&job).await;
    assert_eq!(saved["status"],"completed");
    assert_eq!(saved["private"],false);
    (job,saved)
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL and loopback HTTP"]
async fn original_genuine_saved_reader_authenticated_http_and_png_accepted_and_nonpass() {
    use setups_db::native_original_reader::{self as reader,Read};
    use std::sync::atomic::AtomicBool;
    for threshold in [-2.0,2.0] {
        super::super::super::persistence_tests::isolated(move|pool|async move {
            let (job,saved)=completed_original(&pool,threshold).await;
            let owner=&job.lease.owner_id;
            let reader::Read::Available{source:utc,..}=reader::load(&pool,owner,job.study_id,"UTC").await.unwrap() else {panic!("genuine original must be available")};
            assert_eq!(utc.gate_passed,threshold<0.0);
            assert!(!utc.daily.is_empty());
            assert_eq!(utc.observation_cutoff,job.observation_cutoff);
            assert_eq!(utc.proof.origin["options"]["run_id"],format!("continuous/{}/{}",job.generation_id,job.study_id));
            let counts=|days:&[setups_db::study_display::DisplayDay]|(days.iter().map(|d|d.tp_count).sum::<u64>(),days.iter().map(|d|d.sl_count).sum::<u64>());
            let expected=counts(&utc.daily);
            assert!(expected.0+expected.1>0);
            for zone in ["Europe/Berlin","America/New_York","Asia/Kathmandu"] {
                let Read::Available{source,..}=reader::load(&pool,owner,job.study_id,zone).await.unwrap() else {panic!("IANA original must be available")};
                assert_eq!(counts(&source.daily),expected);
                assert_eq!(source.proof,utc.proof);
                assert_eq!(source.artifact,utc.artifact);
            }
            assert!(matches!(reader::load(&pool,"foreign-owner",job.study_id,"UTC").await.unwrap(),Read::Unavailable{reason:reader::Reason::StudyNotFound,..}));
            assert_eq!(reader::load(&pool,owner,job.study_id,"not/an/iana/zone").await.unwrap_err().code(),"invalid_time_zone");
            assert_eq!(crate::study_actual::model::source(&pool,job.study_id,owner,job.observation_cutoff+60).await.unwrap_err(),"study_actual_native_refresh_unsupported");
            let initial=setups_db::study_presentation::summary(&pool,owner,job.study_id).await.unwrap();
            assert_ne!(initial["status"],"available","GET test starts without a PNG");
            let auth=Arc::new(crate::SessionAuth::new(&["private-original-fixture-key".into()]));
            let app=crate::study_actual::study_actual_router(Arc::new(crate::replay::ReplayState{pool:pool.clone(),auth:auth.clone(),market_url:"http://127.0.0.1:1".into(),market_key:"unused".into(),limits:Default::default()}))
                .merge(crate::optimization::optimization_router(Arc::new(crate::optimization::OptimizationState{pool:pool.clone(),auth,config:Default::default(),notify:Arc::new(tokio::sync::Notify::new()),available:Arc::new(AtomicBool::new(true))})));
            let listener=tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST,0)).await.unwrap();
            let address=listener.local_addr().unwrap();
            let stop=CancellationToken::new();let _stop_guard=stop.clone().drop_guard();
            let server=tokio::spawn(async move{axum::serve(listener,app).with_graceful_shutdown(stop.cancelled_owned()).await.unwrap();});
            let client=reqwest::Client::builder().no_proxy().timeout(std::time::Duration::from_secs(10)).build().unwrap();
            let base=format!("http://{address}/v1/optimization-studies/{}",job.study_id);
            assert_eq!(client.get(format!("{base}/actual?timeZone=UTC")).send().await.unwrap().status(),reqwest::StatusCode::UNAUTHORIZED);
            let get=|url:String|client.get(url).header("x-api-key","private-original-fixture-key");
            let response=get(format!("{base}/actual?timeZone=UTC")).send().await.unwrap();
            assert_eq!(response.status(),reqwest::StatusCode::OK);
            let wire:Value=response.json().await.unwrap();
            assert_eq!(wire["eligibility"],json!({"eligible":false,"reason":"study_actual_native_refresh_unsupported"}));
            assert_eq!(wire["originalReport"]["display"]["historical"]["availability"]["status"],"available");
            assert_eq!(wire["originalReport"]["projection"]["availability"]["status"],"available");
            assert_eq!(wire["originalReport"]["originalEndpoint"]["atUnix"],job.observation_cutoff);
            assert_eq!(setups_db::study_presentation::summary(&pool,owner,job.study_id).await.unwrap(),initial,"HTTP GET does not initialize or render");
            assert_eq!(get(format!("{base}/actual?timeZone=invalid")).send().await.unwrap().status(),reqwest::StatusCode::BAD_REQUEST);
            assert_eq!(get(format!("http://{address}/v1/optimization-studies/{}/actual?timeZone=UTC",i64::MAX)).send().await.unwrap().status(),reqwest::StatusCode::NOT_FOUND);
            let refresh=client.post(format!("{base}/actual/refresh")).header("x-api-key","private-original-fixture-key").json(&json!({})).send().await.unwrap();
            assert_eq!(refresh.status(),reqwest::StatusCode::UNPROCESSABLE_ENTITY);
            assert_eq!(refresh.json::<Value>().await.unwrap()["reason"],"study_actual_native_refresh_unsupported");
            assert!(crate::study_presentation::initialize_next(&pool).await.unwrap(),"background initial queue consumes the completed saved source");
            let presentation=setups_db::study_presentation::summary(&pool,owner,job.study_id).await.unwrap();
            assert_eq!(presentation["status"],"available","{presentation}");
            assert_eq!(presentation["snapshot"]["observationCutoff"],job.observation_cutoff);
            assert_eq!(presentation["snapshot"]["tpCount"],expected.0);
            assert_eq!(presentation["snapshot"]["slCount"],expected.1);
            crate::study_presentation::initialize_study(&pool,owner,job.study_id,&utc.source_identity).await.unwrap();
            assert_eq!(setups_db::study_presentation::summary(&pool,owner,job.study_id).await.unwrap(),presentation);
            let revision=presentation["snapshot"]["revision"].as_i64().unwrap();
            let png=get(format!("{base}/presentation.png?revision={revision}")).send().await.unwrap();
            assert_eq!(png.status(),reqwest::StatusCode::OK);
            assert_eq!(png.headers()["content-type"],"image/png");
            let png=png.bytes().await.unwrap();
            assert_eq!(png.get(..8),Some(b"\x89PNG\r\n\x1a\n".as_slice()));
            assert_eq!(&png[16..24],&[0,0,3,132,0,0,1,64]);
            assert!(png.len()<=256*1024);
            let after=archived(&pool,&job).await;assert_eq!(after,saved,"reader/PNG never change original science or archive");
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_actualizations").fetch_one(&pool).await.unwrap(),0);
            if let Ok(directory)=std::env::var("NATIVE_ORIGINAL_ACCEPTANCE_DIR") {
                let directory=std::path::Path::new(&directory);assert!(directory.is_dir());
                let label=if threshold<0.0 {"accepted"}else{"nonpass"};
                std::fs::write(directory.join(format!("{label}.fixture.json")),serde_json::to_vec_pretty(&json!({"spec":job.spec,"saved":saved,"report":wire,"presentation":presentation})).unwrap()).unwrap();
                std::fs::write(directory.join(format!("{label}.png")),&png).unwrap();
            }
            drop(client);server.abort();let _=server.await;
        }).await;
    }
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL; corruption is private-fixture-only"]
async fn original_genuine_saved_reader_rejects_missing_foreign_and_corrupt_persisted_sources() {
    use setups_db::native_original_reader::{self as reader,Read};
    super::super::super::persistence_tests::isolated(|pool|async move {
        let (job,saved)=completed_original(&pool,-2.0).await;
        assert!(matches!(reader::load(&pool,"admin",job.study_id,"UTC").await.unwrap(),Read::Available{..}));
        // These are disposable genuine fixture rows. Production immutable
        // triggers stay unchanged; restore each exact saved row before the next fault.
        sqlx::raw_sql("create table original_reader_ledger_backup as table study_original_outcomes;create table original_reader_artifact_backup as table study_expectancy_artifacts;create table original_reader_generation_backup as table continuous_generations;create table original_reader_study_backup as table optimization_studies;alter table study_original_outcomes disable trigger user;alter table study_expectancy_artifacts disable trigger user;").execute(&pool).await.unwrap();
        let faults=[
            ("update continuous_generations set replay_manifest=replay_manifest-'nativeOriginal'", "native_original_reference_missing"),
            ("update continuous_generations set replay_manifest=jsonb_set(replay_manifest,'{nativeOriginal,minutesSha256}',to_jsonb(repeat('f',64)))", "native_original_reference_invalid"),
            ("update continuous_generations set expectancy_artifact_id=null", "native_original_artifact_missing_or_foreign"),
            ("update study_expectancy_artifacts set owner_id='foreign-owner'", "native_original_artifact_missing_or_foreign"),
            ("delete from study_original_outcomes", "native_original_archive_missing"),
            ("update study_original_outcomes set utc_daily='[]'", "native_original_archive_invalid"),
            ("update study_original_outcomes set minutes=jsonb_set(minutes,'{0,sumR}','999')", "native_original_archive_invalid"),
            ("update optimization_studies set spec=jsonb_set(spec,'{seed}','999')", "native_original_source_mismatch"),
        ];
        for (fault,code) in faults {
            sqlx::raw_sql(fault).execute(&pool).await.unwrap();
            let error=reader::load(&pool,"admin",job.study_id,"UTC").await.unwrap_err();
            assert_eq!(error.code(),code,"{fault}: {error:?}");
            sqlx::raw_sql("update continuous_generations g set replay_manifest=b.replay_manifest,expectancy_artifact_id=b.expectancy_artifact_id from original_reader_generation_backup b where g.id=b.id;update optimization_studies s set spec=b.spec from original_reader_study_backup b where s.id=b.id;update study_expectancy_artifacts a set owner_id=b.owner_id from original_reader_artifact_backup b where a.id=b.id;delete from study_original_outcomes;insert into study_original_outcomes select * from original_reader_ledger_backup;").execute(&pool).await.unwrap();
            assert_eq!(archived(&pool,&job).await,saved);
            assert!(matches!(reader::load(&pool,"admin",job.study_id,"UTC").await.unwrap(),Read::Available{..}));
        }
        sqlx::raw_sql("alter table study_original_outcomes enable trigger user;alter table study_expectancy_artifacts enable trigger user;").execute(&pool).await.unwrap();
    }).await;
}
