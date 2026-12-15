use super::*;

pub const CODEC: &str = "triangles@1/precise-1m-cbor-2";

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(transparent)]
struct Exact(SnapshotManifest);

impl StoredManifest for Exact {
    fn validate(&self, limit: usize) -> Result<(), DbError> {
        self.0.validate_format(limit, 2, CODEC)
    }
    fn chunks(&self) -> u32 { self.0.chunks }
    fn encoded_bytes(&self) -> u64 { self.0.encoded_bytes }
    fn full_sha256(&self) -> Option<&str> { Some(&self.0.sha256) }
}

pub async fn check_job(pool: &PgPool, job: &Job) -> Result<(), DbError> {
    let mut tx = pool.begin().await?;
    if fence(&mut tx,job).await? == "cancel_requested" {return Err(invalid("manual_snapshot_cancelled"));}
    let ok: bool = sqlx::query_scalar("select algorithm_id='triangles' and spec=$2 and spec->>'algorithmId'='triangles' and spec->>'algorithmVersion'='1' from optimization_studies where id=$1")
        .bind(job.study.id).bind(&job.study.spec).fetch_one(&mut *tx).await?;
    if !ok {return Err(invalid("triangle study identity mismatch"));}
    tx.commit().await?;
    Ok(())
}

pub async fn write(pool:&PgPool,job:&Job,identity:&Value,index:u32,payload:&[u8],limits:&Limits)->Result<(),DbError> {
    write_chunk_for(pool,job,Some(identity),index,payload,limits).await
}

pub async fn seal(pool:&PgPool,job:&Job,identity:&Value,manifest:SnapshotManifest,cutoff:i64,limits:&Limits)->Result<(),DbError> {
    seal_manifest(pool,job,Some(identity),&Exact(manifest),cutoff,limits).await
}

pub async fn manifest(pool:&PgPool,job:&Job,identity:&Value,cap:usize,limits:&Limits)->Result<(SnapshotManifest,i64),DbError> {
    let row=sqlx::query("select snapshot_manifest,snapshot_bytes,reserved_bytes,observation_cutoff,(select count(*) from manual_frozen_chunks where study_id=$1) chunks from manual_runtime_artifacts where study_id=$1 and identity=$2")
        .bind(job.study.id).bind(identity).fetch_optional(pool).await?.ok_or_else(||invalid("missing triangle manifest or incompatible identity/cutoff"))?;
    let manifest:Exact=serde_json::from_value(row.try_get("snapshot_manifest")?).map_err(crate::json_error)?;
    let reserved:i64=row.try_get("reserved_bytes")?;
    let available=usize::try_from(reserved.saturating_sub(limits.headroom())).map_err(|_|invalid("invalid triangle reservation"))?;
    manifest.validate(cap.min(available).min(limits.max_runtime_bytes as usize))?;
    if row.get::<i64,_>("snapshot_bytes")!=manifest.encoded_bytes() as i64 || row.get::<i64,_>("chunks")!=i64::from(manifest.chunks()) {return Err(invalid("triangle manifest size mismatch"));}
    Ok((manifest.0,row.try_get("observation_cutoff")?))
}

pub async fn read(pool:&PgPool,job:&Job,identity:&Value,manifest:&SnapshotManifest,index:u32)->Result<Vec<u8>,DbError> {
    let exact=Exact(manifest.clone());
    exact.validate(usize::MAX)?;
    read_chunk_manifest(pool,job,Some(identity),&exact,index).await
}
