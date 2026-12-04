//! Explicit v2 admission. Legacy entry points keep their original v1 type/validator.
use super::*;

pub const VERSION: u32 = 2;
pub const CODEC: &str = "framed-cbor-2";
pub const KIND: &str = "resistance_hlc_1m";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceSnapshotManifest {
    pub version: u32,
    pub codec: String,
    pub kind: String,
    pub chunks: u32,
    pub encoded_bytes: u64,
    pub sha256: String,
    pub scope_sha256: String,
    pub sources_sha256: String,
    pub snapshot_hash: String,
    pub captured_at: String,
}
impl ResistanceSnapshotManifest {
    pub fn validate(&self, limit: usize) -> Result<(), DbError> {
        if self.version != VERSION
            || self.codec != CODEC
            || self.kind != KIND
            || self.encoded_bytes == 0
            || self.encoded_bytes > limit as u64
            || self.chunks > i32::MAX as u32
            || u64::from(self.chunks) != self.encoded_bytes.div_ceil(CHUNK_BYTES as u64)
            || [&self.sha256, &self.scope_sha256, &self.sources_sha256]
                .into_iter()
                .any(|digest| {
                    digest.len() != 64
                        || !digest
                            .bytes()
                            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
                })
            || self.snapshot_hash.is_empty()
            || self.snapshot_hash.len() > 256
            || self.captured_at.is_empty()
            || self.captured_at.len() > 64
        {
            return Err(invalid("invalid or incompatible resistance v2 manifest"));
        }
        Ok(())
    }
}
impl StoredManifest for ResistanceSnapshotManifest {
    fn full_sha256(&self) -> Option<&str> { Some(&self.sha256) }
    fn validate(&self, limit: usize) -> Result<(), DbError> {
        self.validate(limit)
    }
    fn chunks(&self) -> u32 {
        self.chunks
    }
    fn encoded_bytes(&self) -> u64 {
        self.encoded_bytes
    }
}

/// A separate identity namespace is mandatory, including for empty reservations.
pub fn validate_identity(identity: &Value) -> Result<(), DbError> {
    super::validate_identity(identity)?;
    let input = &identity["frozenInput"];
    if input["version"] != VERSION || input["codec"] != CODEC || input["kind"] != KIND {
        return Err(invalid("resistance v2 identity discriminator mismatch"));
    }
    Ok(())
}
pub async fn reserve(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    max_encoded: usize,
    max_runtime: i64,
    max_database: i64,
    admission: &ReplayAdmissionLimits,
) -> Result<Option<ResistanceSnapshotManifest>, DbError> {
    validate_identity(identity)?;
    super::reserve_manifest(
        pool,
        job,
        identity,
        max_encoded,
        max_runtime,
        max_database,
        admission,
    )
    .await
}
pub async fn write_chunk(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    index: u32,
    bytes: &[u8],
    max_encoded: usize,
) -> Result<(), DbError> {
    validate_identity(identity)?;
    super::write_chunk(pool, job, identity, index, bytes, max_encoded).await
}
#[allow(clippy::too_many_arguments)]
pub async fn seal(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    manifest: &ResistanceSnapshotManifest,
    max_encoded: usize,
    max_runtime: i64,
    max_database: i64,
    admission: &ReplayAdmissionLimits,
) -> Result<(), DbError> {
    validate_identity(identity)?;
    super::seal_manifest(
        pool,
        job,
        identity,
        manifest,
        max_encoded,
        max_runtime,
        max_database,
        admission,
    )
    .await
}
pub async fn load_manifest(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    max_encoded: usize,
) -> Result<ResistanceSnapshotManifest, DbError> {
    validate_identity(identity)?;
    super::load_manifest_as(pool, job, identity, max_encoded).await
}
pub async fn read_chunk(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    manifest: &ResistanceSnapshotManifest,
    index: u32,
) -> Result<Vec<u8>, DbError> {
    validate_identity(identity)?;
    manifest.validate(usize::MAX)?;
    super::read_chunk_as(pool, job, identity, manifest, index).await
}

/// Recovery dispatch only. A v1 manifest still follows exactly the old validator.
pub(crate) fn recovery_manifest(
    identity: &Value,
    value: Value,
    limit: usize,
) -> Result<(u32, u64), DbError> {
    if value["version"] == VERSION || identity.get("frozenInput").is_some() {
        validate_identity(identity)?;
        let manifest = super::manifest::<ResistanceSnapshotManifest>(value, limit)?;
        Ok((manifest.chunks, manifest.encoded_bytes))
    } else {
        let manifest = super::manifest::<SnapshotManifest>(value, limit)?;
        Ok((manifest.chunks, manifest.encoded_bytes))
    }
}

#[cfg(test)]
#[path = "resistance_manifest_tests.rs"]
mod tests;
