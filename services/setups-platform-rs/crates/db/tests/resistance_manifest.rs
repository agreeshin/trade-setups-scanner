//! DB-only marker payloads prove storage/recovery, not optimizer codec validity.
mod resistance_manifest_support;
use resistance_manifest_support::*;
use serde_json::json;
use setups_db::{
    continuous::frozen::{self, ResistanceSnapshotManifest, resistance as v2},
    optimization::{self, manual},
};

fn manifest() -> ResistanceSnapshotManifest {
    ResistanceSnapshotManifest {
        version: 2,
        codec: v2::CODEC.into(),
        kind: v2::KIND.into(),
        chunks: 1,
        encoded_bytes: 8,
        sha256: frozen::checksum(b"snapshot"),
        scope_sha256: frozen::checksum(b"scope"),
        sources_sha256: frozen::checksum(b"sources"),
        snapshot_hash: "exact-acquisition".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
    }
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn manual_checksum_read_leaves_live_owner_lock_available() {
    check_concurrent_seal(Race::Live).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn manual_checksum_rejects_replaced_snapshot() {
    check_concurrent_seal(Race::Replace).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn manual_checksum_rechecks_cancel_and_epoch() {
    check_concurrent_seal(Race::Cancel).await;
    check_concurrent_seal(Race::Takeover).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn manual_checksum_concurrent_retry_is_idempotent() {
    check_concurrent_seal(Race::Retry).await;
}

#[derive(Clone, Copy, PartialEq)]
enum Race { Live, Replace, Cancel, Takeover, Retry }

async fn check_concurrent_seal(race: Race) {
    isolated(move |pool| async move {
        let limits = manual::Limits::default();
        let identity = identity();
        let job = manual_job(&pool, "live-owner").await;
        let m = manifest();
        manual::resistance::reserve(&pool, &job, &identity, 4096, &limits).await.unwrap();
        manual::resistance::write_chunk(&pool, &job, &identity, 0, b"snapshot", &limits).await.unwrap();

        // Stall only the checksum projection, not the preceding length check.
        sqlx::raw_sql("alter table manual_frozen_chunks rename to test_chunks;
            create function slow_checksum(v text) returns text language plpgsql volatile as $$
            begin perform pg_advisory_xact_lock(991, 42); return v; end $$;
            create view manual_frozen_chunks as select study_id,chunk_index,payload,
                slow_checksum(checksum) as checksum from test_chunks")
            .execute(&pool).await.unwrap();
        let mut gate = pool.begin().await.unwrap();
        sqlx::query("select pg_advisory_xact_lock(991, 42)").execute(&mut *gate).await.unwrap();
        let probe = async {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while sqlx::query_scalar::<_, i64>("select count(*) from pg_locks
                    where locktype='advisory' and classid=991 and objid=42 and not granted
                    and pg_backend_pid()=any(pg_blocking_pids(pid))")
                    .fetch_one(&mut *gate).await.unwrap() < if race == Race::Retry { 2 } else { 1 } {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }).await.expect("seal must reach the checksum read");
            let available = sqlx::query_scalar::<_, bool>(
                "select pg_try_advisory_xact_lock(hashtextextended($1,72423415))")
                .bind(&job.study.owner_id).fetch_one(&mut *gate).await.unwrap();
            if available && race == Race::Cancel {
                sqlx::query("update optimization_studies set status='cancel_requested' where id=$1")
                    .bind(job.study.id).execute(&mut *gate).await.unwrap();
            } else if available && race == Race::Takeover {
                sqlx::query("update optimization_studies set manual_execution_epoch=manual_execution_epoch+1 where id=$1")
                    .bind(job.study.id).execute(&mut *gate).await.unwrap();
            } else if available && race == Race::Replace {
                // The replacement has the same identity and length, not the same bytes.
                sqlx::query("update test_chunks set payload=$2,checksum=$3 where study_id=$1")
                    .bind(job.study.id).bind(&b"replaced"[..]).bind(frozen::checksum(b"replaced"))
                    .execute(&mut *gate).await.unwrap();
                sqlx::query("update manual_runtime_artifacts set snapshot_bytes=8 where study_id=$1")
                    .bind(job.study.id).execute(&mut *gate).await.unwrap();
            }
            gate.commit().await.unwrap();
            available
        };
        let seal = || manual::resistance::seal(&pool, &job, &identity, &m, 120, &limits);
        let (sealed, retry, available) = tokio::join!(seal(), async {
            if race == Race::Retry { seal().await } else { Ok(()) }
        }, probe);
        assert!(available, "checksum verification blocked the live owner lock");
        retry.unwrap();
        match race {
            Race::Live | Race::Retry => sealed.unwrap(),
            Race::Replace => assert!(sealed.unwrap_err().to_string().contains("snapshot changed during verification")),
            Race::Cancel => assert!(sealed.unwrap_err().to_string().contains("manual_snapshot_cancelled")),
            Race::Takeover => assert!(sealed.unwrap_err().to_string().contains("execution epoch lost")),
        }
        let published: bool = sqlx::query_scalar("select snapshot_manifest is not null from manual_runtime_artifacts where study_id=$1")
            .bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert_eq!(published, matches!(race, Race::Live | Race::Retry));
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn resistance_manifest_storage_pause_recovery_and_legacy_separation() {
    isolated(|pool|async move{
        let limits=manual::Limits::default();let identity=identity();let m=manifest();
        let old=manual_job(&pool,"legacy").await;
        let legacy=frozen::SnapshotManifest {version:1,codec:"framed-cbor-1".into(),chunks:1,encoded_bytes:8,sha256:m.sha256.clone(),snapshot_hash:"legacy".into(),captured_at:"now".into()};
        manual::reserve(&pool,&old,&json!({"version":1}),4096,&limits).await.unwrap();
        manual::write_chunk(&pool,&old,0,b"snapshot",&limits).await.unwrap();
        manual::seal(&pool,&old,&legacy,120,&limits).await.unwrap();
        manual::checkpoint(&pool,&old,0,b"old-checkpoint",&limits).await.unwrap();
        let job=manual_job(&pool,"resistance").await;
        manual::resistance::reserve(&pool,&job,&identity,4096,&limits).await.unwrap();
        manual::resistance::write_chunk(&pool,&job,&identity,0,b"snapshot",&limits).await.unwrap();
        let mut bad=m.clone();bad.kind="other".into();
        assert!(manual::resistance::seal(&pool,&job,&identity,&bad,120,&limits).await.is_err());
        assert!(manual::resistance::artifact(&pool,&job,&limits).await.unwrap().unwrap().manifest.is_none());
        manual::resistance::seal(&pool,&job,&identity,&m,120,&limits).await.unwrap();
        manual::resistance::seal(&pool,&job,&identity,&m,120,&limits).await.unwrap();
        assert_eq!(manual::resistance::read_chunk(&pool,&job,&identity,&m,0).await.unwrap(),b"snapshot");
        assert!(manual::artifact(&pool,&job,&limits).await.is_err());
        assert!(manual::resistance::artifact(&pool,&old,&limits).await.is_err());
        let mut changed=m.clone();changed.snapshot_hash="different".into();
        assert!(manual::resistance::seal(&pool,&job,&identity,&changed,120,&limits).await.is_err());
        assert!(manual::resistance::read_chunk(&pool,&job,&json!({"frozenInput":identity["frozenInput"],"other":1}),&m,0).await.is_err());
        manual::checkpoint(&pool,&job,0,b"v2-checkpoint",&limits).await.unwrap();
        for head in [&old,&job] {
            assert!(matches!(manual::control(&pool,&head.study.owner_id,head.study.id,head.study.manual_control.as_ref().unwrap().revision,false).await.unwrap(),manual::Control::Changed(_)));
        }
        manual::recover(&pool).await.unwrap();
        assert_eq!(optimization::get(&pool,job.study.id).await.unwrap().unwrap().status,"paused");
        assert_eq!(manual::resistance::artifact(&pool,&job,&limits).await.unwrap().unwrap().checkpoint.unwrap(),b"v2-checkpoint");
        assert_eq!(manual::artifact(&pool,&old,&limits).await.unwrap().unwrap().checkpoint.unwrap(),b"old-checkpoint");
        let corrupt=manual_job(&pool,"wrong-kind").await;
        manual::resistance::reserve(&pool,&corrupt,&identity,4096,&limits).await.unwrap();
        manual::write_chunk(&pool,&corrupt,0,b"snapshot",&limits).await.unwrap();
        manual::resistance::seal(&pool,&corrupt,&identity,&m,120,&limits).await.unwrap();
        manual::checkpoint(&pool,&corrupt,0,b"checkpoint",&limits).await.unwrap();
        manual::control(&pool,&corrupt.study.owner_id,corrupt.study.id,corrupt.study.manual_control.as_ref().unwrap().revision,false).await.unwrap();
        sqlx::query("update manual_runtime_artifacts set snapshot_manifest=jsonb_set(snapshot_manifest,'{kind}','\"wrong\"') where study_id=$1").bind(corrupt.study.id).execute(&pool).await.unwrap();
        manual::recover(&pool).await.unwrap();
        assert_eq!(optimization::get(&pool,corrupt.study.id).await.unwrap().unwrap().status,"failed");

        let chain=chain_job(&pool,"chain").await;
        let policy=setups_db::admission::ReplayAdmissionLimits {max_database_bytes:1024*1024*1024,..Default::default()};
        let runtime=256*1024*1024;let database=1024*1024*1024;
        assert!(v2::reserve(&pool,&chain,&identity,4096,runtime,database,&policy).await.unwrap().is_none());
        v2::write_chunk(&pool,&chain,&identity,0,b"snapshot",4096).await.unwrap();
        assert!(v2::seal(&pool,&chain,&identity,&bad,4096,runtime,database,&policy).await.is_err());
        v2::seal(&pool,&chain,&identity,&m,4096,runtime,database,&policy).await.unwrap();
        assert_eq!(v2::load_manifest(&pool,&chain,&identity,4096).await.unwrap(),m);
        assert_eq!(v2::reserve(&pool,&chain,&identity,4096,runtime,database,&policy).await.unwrap(),Some(m.clone()));
        assert!(frozen::load_manifest(&pool,&chain,&identity,4096).await.is_err());
        assert_eq!(v2::read_chunk(&pool,&chain,&identity,&m,0).await.unwrap(),b"snapshot");
        assert!(v2::write_chunk(&pool,&chain,&identity,0,b"snapshot",4096).await.is_err());
        sqlx::query("update continuous_frozen_chunks set payload=decode('01','hex') where generation_id=$1").bind(chain.generation_id).execute(&pool).await.unwrap();
        assert!(v2::read_chunk(&pool,&chain,&identity,&m,0).await.is_err());
    }).await;
}
