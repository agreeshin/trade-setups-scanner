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
