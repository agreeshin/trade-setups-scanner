use super::*;

pub const CODEC: &str = "triangles@1/precise-1m-cbor-2";

pub struct Pin {
    pub identity: Value,
    pub manifest: SnapshotManifest,
    pub observed: i64,
}

impl Pin {
    pub(super) async fn verify(&self,tx:&mut Transaction<'_,Postgres>,job:&Job,row:&sqlx::postgres::PgRow)->Result<(),DbError>{
        self.manifest.validate_format(usize::MAX,2,CODEC)?;
        if row.get::<Value,_>("identity")!=self.identity
            || row.get::<Option<Value>,_>("snapshot_manifest")!=Some(serde_json::to_value(&self.manifest).map_err(crate::json_error)?)
            || row.get::<Option<i64>,_>("observation_cutoff")!=Some(self.observed) {
            return Err(invalid("triangle checkpoint manifest mismatch"));
        }
        let valid:bool=sqlx::query_scalar("select algorithm_id='triangles' and spec=$2 and manual_limits is not distinct from $3 from optimization_studies where id=$1")
            .bind(job.study.id).bind(&job.study.spec).bind(&job.limits).fetch_one(&mut **tx).await?;
        if !valid {return Err(invalid("triangle checkpoint study mismatch"));}
        Ok(())
    }

    pub async fn save(&self,pool:&PgPool,job:&Job,sequence:u64,bytes:&[u8],limits:&Limits)->Result<String,DbError>{
        super::checkpoint_for(pool,job,sequence,bytes,limits,Some(self)).await
    }

    pub async fn restore(&self,pool:&PgPool,job:&Job,limits:&Limits)->Result<Option<(u64,Vec<u8>)>,DbError>{
        let mut tx=pool.begin().await?;
        check_read(&mut tx,job).await?;
        let row=sqlx::query("select identity,snapshot_manifest,observation_cutoff,checkpoint_sequence,checkpoint_hash,checkpoint from manual_runtime_artifacts where study_id=$1 and (checkpoint is null or octet_length(checkpoint)<=$2) for update")
            .bind(job.study.id).bind(limits.max_checkpoint_bytes).fetch_one(&mut *tx).await?;
        self.verify(&mut tx,job,&row).await?;
        let sequence=u64::try_from(row.get::<i64,_>("checkpoint_sequence")).map_err(|_|invalid("negative sequence"))?;
        let result=match (row.try_get::<Option<Vec<u8>>,_>("checkpoint")?,row.try_get::<Option<String>,_>("checkpoint_hash")?) {
            (None,None) if sequence==0=>None,
            (Some(bytes),Some(hash)) if !bytes.is_empty() && checksum(&bytes)==hash=>Some((sequence,bytes)),
            _=>return Err(invalid("triangle checkpoint checksum/sequence mismatch")),
        };
        tx.commit().await?;
        Ok(result)
    }
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(transparent)]
struct Exact(SnapshotManifest);

pub(super) fn recovery_manifest(job: &Job, id: &Value, value: Value, observed: Option<i64>) -> Result<(u32, u64), DbError> {
    // The full typed request digest and stream are verified on load, before resume.
    let limits: Limits = serde_json::from_value(id["limits"].clone()).map_err(crate::json_error)?;
    let decoded = id["maxDecoded"].as_u64().unwrap_or(0);
    if job.study.spec["algorithmId"] != "triangles" || job.study.spec["algorithmVersion"] != "1"
        || id["codec"] != CODEC || id["studyId"] != job.study.id || id["ownerId"] != job.study.owner_id
        || id.get("pins") != Some(job.limits.as_ref().unwrap_or(&Value::Null))
        || serde_json::from_value::<[u8; 32]>(id["request"].clone()).is_err()
        || !matches!((id["cutoff"].as_i64(), observed), (Some(end), Some(at)) if end % 60 == 0 && at <= end)
        || !limits.validate() || decoded == 0 {
        return Err(invalid("triangle recovery identity mismatch"));
    }
    let manifest: Exact = serde_json::from_value(value).map_err(crate::json_error)?;
    manifest.validate(decoded.saturating_mul(3).min(limits.max_runtime_bytes as u64) as usize)?;
    Ok((manifest.chunks(), manifest.encoded_bytes()))
}

impl StoredManifest for Exact {
    fn validate(&self, limit: usize) -> Result<(), DbError> {
        self.0.validate_format(limit, 2, CODEC)
    }
    fn chunks(&self) -> u32 { self.0.chunks }
    fn encoded_bytes(&self) -> u64 { self.0.encoded_bytes }
    fn full_sha256(&self) -> Option<&str> { Some(&self.0.sha256) }
}

async fn check_read(tx:&mut Transaction<'_,Postgres>,job:&Job)->Result<(),DbError>{
    if (fence(tx,job).await?=="cancel_requested")!=(job.study.status=="cancel_requested") {
        return Err(invalid("manual_snapshot_cancelled"));
    }
    Ok(())
}

pub async fn check_job(pool: &PgPool, job: &Job) -> Result<(), DbError> {
    let mut tx = pool.begin().await?;
    check_read(&mut tx,job).await?;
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
    read_chunk_for(pool,job,Some(identity),&exact,index,job.study.status=="cancel_requested").await
}
