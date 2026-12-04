//! Opt-in resistance v2 storage; queue and checkpoint versions remain unchanged.
use super::*;
use crate::continuous::frozen::{ResistanceSnapshotManifest, resistance as format};

pub async fn artifact(
    pool: &PgPool,
    job: &Job,
    limits: &Limits,
) -> Result<Option<Artifact<ResistanceSnapshotManifest>>, DbError> {
    let result = super::artifact_manifest::<ResistanceSnapshotManifest>(pool, job, limits).await?;
    if let Some(artifact) = &result {
        format::validate_identity(&artifact.identity)?;
        if let Some(manifest) = &artifact.manifest {
            manifest.validate(artifact.max_encoded.min(limits.max_runtime_bytes as usize))?;
        }
    }
    Ok(result)
}
pub async fn reserve(
    pool: &PgPool,
    job: &Job,
    identity: &Value,
    desired: usize,
    limits: &Limits,
) -> Result<usize, DbError> {
    format::validate_identity(identity)?;
    super::reserve_for(pool, job, identity, desired, limits, true).await
}
pub async fn write_chunk(
    pool: &PgPool,
    job: &Job,
    identity: &Value,
    index: u32,
    payload: &[u8],
    limits: &Limits,
) -> Result<(), DbError> {
    format::validate_identity(identity)?;
    super::write_chunk_for(pool, job, Some(identity), index, payload, limits).await
}
/// Manifest-only read: do not load a potentially large checkpoint into snapshot RAM.
pub async fn load_manifest(pool:&PgPool,job:&Job,identity:&Value,cutoff:i64,max_encoded:usize)->Result<Option<ResistanceSnapshotManifest>,DbError> {
    format::validate_identity(identity)?;
    let mut tx=pool.begin().await?;
    if super::fence(&mut tx,job).await?=="cancel_requested" {return Err(invalid("manual_snapshot_cancelled"));}
    let row=sqlx::query("select identity,snapshot_manifest,snapshot_bytes,observation_cutoff from manual_runtime_artifacts where study_id=$1").bind(job.study.id).fetch_optional(&mut *tx).await?.ok_or_else(||invalid("reservation missing"))?;
    if row.get::<Value,_>("identity")!=*identity {return Err(invalid("manifest identity mismatch"));}
    let value:Option<Value>=row.try_get("snapshot_manifest")?;
    let manifest=value.map(serde_json::from_value::<ResistanceSnapshotManifest>).transpose().map_err(crate::json_error)?;
    if let Some(manifest)=&manifest {
        manifest.validate(max_encoded)?;
        let count:i64=sqlx::query_scalar("select count(*) from manual_frozen_chunks where study_id=$1").bind(job.study.id).fetch_one(&mut *tx).await?;
        if row.get::<Option<i64>,_>("observation_cutoff")!=Some(cutoff) || row.get::<i64,_>("snapshot_bytes") as u64!=manifest.encoded_bytes || count!=i64::from(manifest.chunks) {return Err(invalid("manifest length/count/cutoff mismatch"));}
    }
    tx.commit().await?;
    Ok(manifest)
}
pub async fn seal(
    pool: &PgPool,
    job: &Job,
    identity: &Value,
    manifest: &ResistanceSnapshotManifest,
    cutoff: i64,
    limits: &Limits,
) -> Result<(), DbError> {
    format::validate_identity(identity)?;
    super::seal_manifest(pool, job, Some(identity), manifest, cutoff, limits).await
}
pub async fn read_chunk(
    pool: &PgPool,
    job: &Job,
    identity: &Value,
    manifest: &ResistanceSnapshotManifest,
    index: u32,
) -> Result<Vec<u8>, DbError> {
    format::validate_identity(identity)?;
    manifest.validate(usize::MAX)?;
    super::read_chunk_manifest(pool, job, Some(identity), manifest, index).await
}
