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
pub async fn load_manifest(
    pool: &PgPool,
    job: &Job,
    identity: &Value,
    cutoff: i64,
    max_encoded: usize,
) -> Result<Option<ResistanceSnapshotManifest>, DbError> {
    format::validate_identity(identity)?;
    let mut tx = pool.begin().await?;
    if super::fence(&mut tx, job).await? == "cancel_requested" {
        return Err(invalid("manual_snapshot_cancelled"));
    }
    let row=sqlx::query("select identity,snapshot_manifest,snapshot_bytes,observation_cutoff from manual_runtime_artifacts where study_id=$1").bind(job.study.id).fetch_optional(&mut *tx).await?.ok_or_else(||invalid("reservation missing"))?;
    if row.get::<Value, _>("identity") != *identity {
        return Err(invalid("manifest identity mismatch"));
    }
    let value: Option<Value> = row.try_get("snapshot_manifest")?;
    let manifest = value
        .map(serde_json::from_value::<ResistanceSnapshotManifest>)
        .transpose()
        .map_err(crate::json_error)?;
    if let Some(manifest) = &manifest {
        manifest.validate(max_encoded)?;
        let count: i64 =
            sqlx::query_scalar("select count(*) from manual_frozen_chunks where study_id=$1")
                .bind(job.study.id)
                .fetch_one(&mut *tx)
                .await?;
        if row.get::<Option<i64>, _>("observation_cutoff") != Some(cutoff)
            || row.get::<i64, _>("snapshot_bytes") as u64 != manifest.encoded_bytes
            || count != i64::from(manifest.chunks)
        {
            return Err(invalid("manifest length/count/cutoff mismatch"));
        }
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

/// Native-only genesis/checkpoint commit. The input hash is independent owner
/// metadata for stopped export, committed atomically with the first cursor.
/// No legacy checkpoint writer or global queue/admission behavior is changed.
pub async fn checkpoint(
    pool: &PgPool,
    job: &Job,
    identity: &Value,
    input_hash: &str,
    sequence: u64,
    bytes: &[u8],
    limits: &Limits,
) -> Result<String, DbError> {
    format::validate_identity(identity)?;
    if bytes.is_empty()
        || bytes.len() > limits.max_checkpoint_bytes as usize
        || sequence > i64::MAX as u64
    {
        return Err(invalid("checkpoint resource_limit"));
    }
    let pinned = checkpoint_identity(identity, input_hash)?;
    let mut unpinned = pinned.clone();
    unpinned
        .as_object_mut()
        .ok_or_else(|| invalid("native identity object required"))?
        .remove("nativeInputSha256");
    let mut tx = pool.begin().await?;
    let status = super::fence(&mut tx, job).await?;
    let row = sqlx::query("select identity,snapshot_manifest,checkpoint_sequence,checkpoint_hash from manual_runtime_artifacts where study_id=$1 for update")
        .bind(job.study.id).fetch_one(&mut *tx).await?;
    if row.get::<Option<Value>, _>("snapshot_manifest").is_none() {
        return Err(invalid("native checkpoint before committed snapshot"));
    }
    let old: i64 = row.get("checkpoint_sequence");
    let old_hash: Option<String> = row.get("checkpoint_hash");
    let stored: Value = row.get("identity");
    if old_hash.is_none() {
        if old != 0 || sequence != 0 || stored != unpinned {
            return Err(invalid("native genesis identity/sequence conflict"));
        }
    } else if stored != pinned
        || (sequence as i64) < old
        || (sequence as i64) > old.saturating_add(1)
    {
        return Err(invalid("native checkpoint input binding/sequence conflict"));
    }
    let hash = checksum(bytes);
    if old_hash.is_some() && sequence as i64 == old {
        if old_hash.as_deref() != Some(hash.as_str()) {
            return Err(invalid("native checkpoint ACK bytes conflict"));
        }
        tx.commit().await?;
        return Ok(status);
    }
    sqlx::query("update manual_runtime_artifacts set identity=$2,checkpoint=$3,checkpoint_hash=$4,checkpoint_sequence=$5 where study_id=$1")
        .bind(job.study.id).bind(&pinned).bind(bytes).bind(hash).bind(sequence as i64)
        .execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(status)
}
fn checkpoint_identity(identity: &Value, input_hash: &str) -> Result<Value, DbError> {
    if !identity.is_object()
        || input_hash.len() != 64
        || !input_hash.bytes().all(|b| b.is_ascii_hexdigit())
        || identity
            .get("nativeInputSha256")
            .is_some_and(|old| old.as_str() != Some(input_hash))
    {
        return Err(invalid("native input binding incompatible"));
    }
    let mut pinned = identity.clone();
    pinned["nativeInputSha256"] = serde_json::json!(input_hash);
    Ok(pinned)
}
#[cfg(test)]
mod native_checkpoint_tests {
    use super::*;
    #[test]
    fn native_manual_checkpoint_binding_is_once_only_and_does_not_mutate_source_identity() {
        let original = serde_json::json!({"ownerId":"owner","studyId":7});
        let hash = "a".repeat(64);
        let pinned = checkpoint_identity(&original, &hash).unwrap();
        assert!(original.get("nativeInputSha256").is_none());
        assert_eq!(pinned["nativeInputSha256"], hash);
        assert_eq!(checkpoint_identity(&pinned, &hash).unwrap(), pinned);
        assert!(checkpoint_identity(&pinned, &"b".repeat(64)).is_err());
        for bad in ["".to_owned(), "a".repeat(63), "g".repeat(64)] {
            assert!(checkpoint_identity(&original, &bad).is_err());
        }
    }
}
