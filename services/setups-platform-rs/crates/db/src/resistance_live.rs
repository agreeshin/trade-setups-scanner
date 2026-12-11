//! Inactive full-state persistence, not permission to run/publish a live consumer.
//! The caller must lock its authoritative controller BEFORE calling *_in, check
//! source proof, and commit/roll back the entire transition. No setup/outbox is
//! written here. Existing adaptive JSON and research artifacts are untouched.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity, ResistanceShortDetector};
use setups_domain::{ResistanceShortParams, resistance::RESISTANCE_SHORT_ALGORITHM_VERSION};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};

pub mod fixed;

pub const MAX_CHECKPOINT_BYTES: usize = 32 * 1024 * 1024;
const MAX_IDENTITY_BYTES: usize = 16 * 1024;
const STORAGE_LOCK: i64 = 72_423_446;

#[derive(Debug)]
pub enum Error {
    Sqlx(sqlx::Error),
    Detector(setups_detector::ResistanceDetectorError),
    Invalid(&'static str),
    ResourceLimit,
    IdentityMismatch,
    CorruptState,
    Retired,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sqlx(error) => write!(f, "resistance state database: {error}"),
            Self::Detector(error) => write!(f, "{error}"),
            Self::Invalid(code) => write!(f, "resistance state invalid: {code}"),
            Self::ResourceLimit => f.write_str("resistance state resource_limit"),
            Self::IdentityMismatch => f.write_str("resistance state identity mismatch"),
            Self::CorruptState => f.write_str("resistance state checksum/metadata corruption"),
            Self::Retired => f.write_str("resistance state retired"),
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlx(error) => Some(error),
            Self::Detector(error) => Some(error),
            _ => None,
        }
    }
}
impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Sqlx(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Scope {
    Fixed { generation: i64 },
    Adaptive { profile_id: i64, generation_id: i64 },
}
impl Scope {
    fn keys(&self) -> Result<(String, String), Error> {
        match self {
            Self::Fixed { generation } if *generation > 0 => {
                Ok(("fixed".into(), format!("fixed:{generation}")))
            }
            Self::Adaptive {
                profile_id,
                generation_id,
            } if *profile_id > 0 && *generation_id > 0 => Ok((
                format!("adaptive:{profile_id}"),
                format!("adaptive:{generation_id}"),
            )),
            _ => Err(Error::Invalid("generation")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Identity {
    pub owner_id: String,
    pub instrument_key: String,
    pub scope: Scope,
    pub algorithm_version: String,
    pub detector: ResistanceDetectorIdentity,
    pub params: ResistanceShortParams,
    pub bootstrap: ResistanceBootstrap,
    /// Exact limits saved by the native codec, not independent DB defaults.
    pub codec_limits: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Head {
    pub id: i64,
    pub identity_hash: String,
    pub sequence: i64,
    pub next_open_unix: i64,
    pub checksum: String,
}

/// Owns one bounded serialized checkpoint. Drop after commit/reconciliation;
/// there is no process-global cache. Capture happens outside SQL transactions.
pub struct PreparedState {
    identity: Identity,
    payload: Vec<u8>,
    next_open_unix: i64,
    checksum: String,
}
impl PreparedState {
    pub fn capture(
        owner_id: String,
        instrument_key: String,
        scope: Scope,
        detector: &ResistanceShortDetector,
    ) -> Result<Self, Error> {
        let payload = detector.encode_checkpoint().map_err(Error::Detector)?;
        Self::capture_payload(owner_id, instrument_key, scope, detector, payload)
    }
    /// Explicit storage opt-in only; does not change runtime writer selection.
    pub fn capture_compact(
        owner_id: String,
        instrument_key: String,
        scope: Scope,
        detector: &ResistanceShortDetector,
    ) -> Result<Self, Error> {
        let payload = detector.encode_compact_checkpoint().map_err(Error::Detector)?;
        Self::capture_payload(owner_id, instrument_key, scope, detector, payload)
    }
    /// Explicit v3 opt-in; existing writers retain their original format.
    pub fn capture_compact_v3(
        owner_id: String,
        instrument_key: String,
        scope: Scope,
        detector: &ResistanceShortDetector,
    ) -> Result<Self, Error> {
        let payload = detector.encode_compact_checkpoint_v3().map_err(Error::Detector)?;
        Self::capture_payload(owner_id, instrument_key, scope, detector, payload)
    }
    pub fn capture_compressed(
        owner_id: String, instrument_key: String, scope: Scope, detector: &ResistanceShortDetector,
    ) -> Result<Self, Error> {
        let payload = detector.encode_compressed_checkpoint().map_err(Error::Detector)?;
        Self::capture_payload(owner_id, instrument_key, scope, detector, payload)
    }
    fn capture_payload(
        owner_id: String,
        instrument_key: String,
        scope: Scope,
        detector: &ResistanceShortDetector,
        payload: Vec<u8>,
    ) -> Result<Self, Error> {
        let identity = Identity {
            owner_id,
            instrument_key,
            scope,
            algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
            detector: detector.identity().clone(),
            params: detector.params().clone(),
            bootstrap: detector.bootstrap(),
            codec_limits: serde_json::to_value(detector.limits()).map_err(|_| Error::CorruptState)?,
        };
        identity_document(&identity)?;
        let next_open_unix = detector.next_open_at();
        let checksum = checksum(&payload);
        let prepared = Self {
            identity,
            payload,
            next_open_unix,
            checksum,
        };
        prepared.validate()?;
        Ok(prepared)
    }
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    pub fn bytes(&self) -> &[u8] {
        &self.payload
    }
    pub fn next_open_unix(&self) -> i64 {
        self.next_open_unix
    }
    fn validate(&self) -> Result<(), Error> {
        if self.payload.is_empty() || self.payload.len() > MAX_CHECKPOINT_BYTES {
            return Err(Error::ResourceLimit);
        }
        if self.next_open_unix < self.identity.detector.source.canonical_start
            || self.next_open_unix % 60 != 0
            || checksum(&self.payload) != self.checksum
        {
            return Err(Error::CorruptState);
        }
        Ok(())
    }
}

pub struct StoredState {
    pub identity: Identity,
    pub head: Head,
    /// Caller restores with the native detector codec and the saved identity.
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Includes retired tombstones; no unbounded per-generation metadata growth.
    pub max_states: i64,
    pub max_payload_bytes: i64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_states: 8192,
            max_payload_bytes: 1024 * 1024 * 1024,
        }
    }
}

fn checksum(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn valid_text(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}
fn identity_document(identity: &Identity) -> Result<(Value, String), Error> {
    identity.scope.keys()?;
    if !valid_text(&identity.owner_id, 120)
        || !valid_text(&identity.instrument_key, 400)
        || !valid_text(&identity.detector.consumer, 128)
        || identity.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
        || !identity.codec_limits.is_object()
    {
        return Err(Error::Invalid("identity"));
    }
    identity
        .params
        .validate()
        .map_err(|_| Error::Invalid("params"))?;
    let value = serde_json::to_value(identity).map_err(|_| Error::Invalid("identity"))?;
    fn canonical(value: &Value) -> Value {
        match value {
            Value::Object(object) => {
                let sorted: std::collections::BTreeMap<_, _> = object.iter().collect();
                Value::Object(
                    sorted
                        .into_iter()
                        .map(|(key, value)| (key.clone(), canonical(value)))
                        .collect(),
                )
            }
            Value::Array(values) => Value::Array(values.iter().map(canonical).collect()),
            _ => value.clone(),
        }
    }
    let bytes = serde_json::to_vec(&canonical(&value)).map_err(|_| Error::Invalid("identity"))?;
    // Account PostgreSQL's jsonb text whitespace too, before any write.
    if bytes.len() > MAX_IDENTITY_BYTES / 2 {
        return Err(Error::ResourceLimit);
    }
    Ok((value, checksum(&bytes)))
}

// Internal metadata binding only; never controller/source permission.
pub(crate) fn identity_hash(identity: &Identity) -> Result<String, Error> {
    Ok(identity_document(identity)?.1)
}

const SELECT_STATE: &str = "select id,identity,identity_hash,sequence,next_open_unix,checksum,retired,case when octet_length(payload)<=33554432 then payload end payload from resistance_live_states";
fn head(row: &PgRow) -> Result<Head, Error> {
    Ok(Head {
        id: row.try_get("id")?,
        identity_hash: row.try_get("identity_hash")?,
        sequence: row.try_get("sequence")?,
        next_open_unix: row.try_get("next_open_unix")?,
        checksum: row.try_get("checksum")?,
    })
}
fn decode(row: PgRow, identity: &Identity) -> Result<StoredState, Error> {
    let (document, hash) = identity_document(identity)?;
    if row.try_get::<Value, _>("identity")? != document
        || row.try_get::<String, _>("identity_hash")? != hash
    {
        return Err(Error::IdentityMismatch);
    }
    if row.try_get::<bool, _>("retired")? {
        return Err(Error::Retired);
    }
    let payload: Vec<u8> = row
        .try_get::<Option<Vec<u8>>, _>("payload")?
        .ok_or(Error::CorruptState)?;
    let head = head(&row)?;
    if payload.is_empty() || checksum(&payload) != head.checksum {
        return Err(Error::CorruptState);
    }
    Ok(StoredState {
        identity: identity.clone(),
        head,
        payload,
    })
}

pub async fn load(pool: &PgPool, identity: &Identity) -> Result<Option<StoredState>, Error> {
    identity_document(identity)?;
    let (lane, generation) = identity.scope.keys()?;
    let sql = format!(
        "{SELECT_STATE} where owner_id=$1 and lane_key=$2 and instrument_key=$3 and consumer_id=$4 and generation_key=$5"
    );
    sqlx::query(&sql)
        .bind(&identity.owner_id)
        .bind(lane)
        .bind(&identity.instrument_key)
        .bind(&identity.detector.consumer)
        .bind(generation)
        .fetch_optional(pool)
        .await?
        .map(|row| decode(row, identity))
        .transpose()
}

/// A pointer projection never authorizes or replaces the full checkpoint.
/// Restore callers still rehash bytes and use the exact native codec identity.
pub async fn load_head(pool: &PgPool, expected: &Head) -> Result<StoredState, Error> {
    let sql = format!("{SELECT_STATE} where id=$1");
    let row = sqlx::query(&sql)
        .bind(expected.id)
        .fetch_optional(pool)
        .await?
        .ok_or(Error::CorruptState)?;
    let identity: Identity =
        serde_json::from_value(row.try_get("identity")?).map_err(|_| Error::CorruptState)?;
    let saved = decode(row, &identity)?;
    if saved.head != *expected {
        return Err(Error::CorruptState);
    }
    Ok(saved)
}

/// Short metadata-only promotion check. Bodies were validated during native
/// preparation; promotion compares the exact durable sequence/hash/reference,
/// without loading 1000 potentially 32 MiB bodies under controller locks.
pub(crate) async fn identity_for_head_in(
    tx: &mut Transaction<'_, Postgres>,
    expected: &Head,
) -> Result<Identity, Error> {
    let row=sqlx::query("select id,identity,identity_hash,sequence,next_open_unix,checksum,retired from resistance_live_states where id=$1")
        .bind(expected.id).fetch_optional(&mut **tx).await?.ok_or(Error::CorruptState)?;
    if row.try_get::<bool, _>("retired")? || head(&row)? != *expected {
        return Err(Error::CorruptState);
    }
    let identity: Identity =
        serde_json::from_value(row.try_get("identity")?).map_err(|_| Error::CorruptState)?;
    if identity_document(&identity)?.1 != expected.identity_hash {
        return Err(Error::CorruptState);
    }
    Ok(identity)
}

pub(crate) async fn lock(tx: &mut Transaction<'_, Postgres>) -> Result<(), Error> {
    // Dedicated component lock, never the research admission/storage lock.
    sqlx::query(
        "select set_config('statement_timeout','5000',true),set_config('lock_timeout','1000',true)",
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(STORAGE_LOCK)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Exact predecessor CAS, including absence. A stale call returns None. This
/// does not authorize live work or save setups: the caller owns those fences.
pub async fn compare_and_swap_in(
    tx: &mut Transaction<'_, Postgres>,
    prepared: &PreparedState,
    previous: Option<&Head>,
    limits: Limits,
) -> Result<Option<Head>, Error> {
    prepared.validate()?;
    let identity = &prepared.identity;
    let (document, hash) = identity_document(identity)?;
    if previous.is_some_and(|head| head.identity_hash != hash) {
        return Err(Error::IdentityMismatch);
    }
    if limits.max_states <= 0 || limits.max_payload_bytes <= 0 {
        return Err(Error::Invalid("limits"));
    }
    let (lane, generation) = identity.scope.keys()?;
    lock(tx).await?;
    let sql = format!(
        "{SELECT_STATE} where owner_id=$1 and lane_key=$2 and instrument_key=$3 and consumer_id=$4 and generation_key=$5 for update"
    );
    let current = sqlx::query(&sql)
        .bind(&identity.owner_id)
        .bind(&lane)
        .bind(&identity.instrument_key)
        .bind(&identity.detector.consumer)
        .bind(&generation)
        .fetch_optional(&mut **tx)
        .await?
        .map(|row| decode(row, identity))
        .transpose()?;
    if current.as_ref().map(|current| &current.head) != previous {
        return Ok(None);
    }
    if current
        .as_ref()
        .is_some_and(|current| prepared.next_open_unix < current.head.next_open_unix)
    {
        return Err(Error::Invalid("cursor_regression"));
    }
    let (rows, bytes): (i64, i64) = sqlx::query_as("select count(*)::bigint,coalesce(sum(octet_length(payload)),0)::bigint from resistance_live_states")
        .fetch_one(&mut **tx).await?;
    // Include a replacement copy as bounded transient/WAL headroom.
    if rows + i64::from(current.is_none()) > limits.max_states
        || bytes
            .checked_add(prepared.payload.len() as i64)
            .is_none_or(|bytes| bytes > limits.max_payload_bytes)
    {
        return Err(Error::ResourceLimit);
    }
    let sequence = previous
        .map_or(Some(1), |head| head.sequence.checked_add(1))
        .ok_or(Error::Invalid("sequence_overflow"))?;
    let row = if let Some(current) = &current {
        sqlx::query("update resistance_live_states set sequence=$2,next_open_unix=$3,checksum=$4,payload=$5,updated_at=clock_timestamp() where id=$1 returning id,identity_hash,sequence,next_open_unix,checksum")
            .bind(current.head.id).bind(sequence).bind(prepared.next_open_unix).bind(&prepared.checksum).bind(&prepared.payload)
            .fetch_one(&mut **tx).await?
    } else {
        sqlx::query("insert into resistance_live_states(owner_id,lane_key,instrument_key,consumer_id,generation_key,identity,identity_hash,sequence,next_open_unix,checksum,payload) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) returning id,identity_hash,sequence,next_open_unix,checksum")
            .bind(&identity.owner_id).bind(lane).bind(&identity.instrument_key).bind(&identity.detector.consumer).bind(generation)
            .bind(document).bind(hash).bind(sequence).bind(prepared.next_open_unix).bind(&prepared.checksum).bind(&prepared.payload)
            .fetch_one(&mut **tx).await?
    };
    Ok(Some(head(&row)?))
}

pub async fn compare_and_swap(
    pool: &PgPool,
    prepared: &PreparedState,
    previous: Option<&Head>,
    limits: Limits,
) -> Result<Option<Head>, Error> {
    let mut tx = pool.begin().await?;
    let result = compare_and_swap_in(&mut tx, prepared, previous, limits).await?;
    tx.commit().await?;
    Ok(result)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reconciliation {
    Predecessor,
    Successor(Head),
    Changed,
    Retired,
}
/// Rehashes durable bytes; matching a cursor/generation alone is not success.
pub async fn reconcile(
    pool: &PgPool,
    prepared: &PreparedState,
    previous: Option<&Head>,
) -> Result<Reconciliation, Error> {
    prepared.validate()?;
    let (_, hash) = identity_document(&prepared.identity)?;
    if previous.is_some_and(|head| head.identity_hash != hash) {
        return Err(Error::IdentityMismatch);
    }
    let current = match load(pool, &prepared.identity).await {
        Err(Error::Retired) => return Ok(Reconciliation::Retired),
        result => result?,
    };
    let Some(current) = current else {
        return Ok(if previous.is_none() {
            Reconciliation::Predecessor
        } else {
            Reconciliation::Changed
        });
    };
    if Some(&current.head) == previous {
        return Ok(Reconciliation::Predecessor);
    }
    let sequence = previous.map_or(Some(1), |head| head.sequence.checked_add(1));
    if Some(current.head.sequence) == sequence
        && current.head.checksum == prepared.checksum
        && current.head.next_open_unix == prepared.next_open_unix
        && previous.is_none_or(|previous| previous.id == current.head.id)
    {
        return Ok(Reconciliation::Successor(current.head));
    }
    Ok(Reconciliation::Changed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Active,
    Pending,
}
impl Role {
    fn name(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Pending => "pending",
        }
    }
}

pub(crate) async fn referenced_head(
    tx: &mut Transaction<'_, Postgres>,
    identity: &Identity,
    role: Role,
) -> Result<Option<Head>, Error> {
    let (lane, _) = identity.scope.keys()?;
    let row = sqlx::query("select s.id,s.identity_hash,s.sequence,s.next_open_unix,s.checksum from resistance_live_references r join resistance_live_states s on s.id=r.state_id where r.owner_id=$1 and r.lane_key=$2 and r.instrument_key=$3 and r.role=$4")
        .bind(&identity.owner_id).bind(lane).bind(&identity.instrument_key).bind(role.name()).fetch_optional(&mut **tx).await?;
    row.as_ref().map(head).transpose()
}

/// References are storage ownership only, NOT continuous_slots promotion or a
/// live permission projection. Call under the authoritative controller fence.
pub async fn set_reference_in(
    tx: &mut Transaction<'_, Postgres>,
    identity: &Identity,
    role: Role,
    previous: Option<&Head>,
    next: Option<&Head>,
) -> Result<bool, Error> {
    let (_, identity_hash) = identity_document(identity)?;
    lock(tx).await?;
    if referenced_head(tx, identity, role).await?.as_ref() != previous {
        return Ok(false);
    }
    let (lane, _) = identity.scope.keys()?;
    if let Some(next) = next {
        if next.identity_hash != identity_hash {
            return Err(Error::IdentityMismatch);
        }
        let row = sqlx::query("select id,identity_hash,sequence,next_open_unix,checksum,retired from resistance_live_states where id=$1 and owner_id=$2 and lane_key=$3 and instrument_key=$4")
            .bind(next.id).bind(&identity.owner_id).bind(&lane).bind(&identity.instrument_key).fetch_optional(&mut **tx).await?;
        let Some(row) = row else {
            return Ok(false);
        };
        if row.try_get::<bool, _>("retired")? || head(&row)? != *next {
            return Ok(false);
        }
        sqlx::query("insert into resistance_live_references(owner_id,lane_key,instrument_key,role,state_id) values($1,$2,$3,$4,$5) on conflict(owner_id,lane_key,instrument_key,role) do update set state_id=excluded.state_id")
            .bind(&identity.owner_id).bind(lane).bind(&identity.instrument_key).bind(role.name()).bind(next.id).execute(&mut **tx).await?;
    } else {
        sqlx::query("delete from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key=$3 and role=$4")
            .bind(&identity.owner_id).bind(lane).bind(&identity.instrument_key).bind(role.name()).execute(&mut **tx).await?;
    }
    Ok(true)
}

/// Atomic storage-reference handoff. This does not promote a platform generation.
pub async fn promote_references_in(
    tx: &mut Transaction<'_, Postgres>,
    pending_identity: &Identity,
    previous_active: Option<&Head>,
    pending: &Head,
) -> Result<bool, Error> {
    let (_, hash) = identity_document(pending_identity)?;
    if hash != pending.identity_hash {
        return Err(Error::IdentityMismatch);
    }
    lock(tx).await?;
    if referenced_head(tx, pending_identity, Role::Active)
        .await?
        .as_ref()
        != previous_active
        || referenced_head(tx, pending_identity, Role::Pending)
            .await?
            .as_ref()
            != Some(pending)
    {
        return Ok(false);
    }
    let (lane, _) = pending_identity.scope.keys()?;
    sqlx::query("delete from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key=$3")
        .bind(&pending_identity.owner_id).bind(&lane).bind(&pending_identity.instrument_key).execute(&mut **tx).await?;
    set_reference_in(tx, pending_identity, Role::Active, None, Some(pending)).await
}

/// Frees full bytes only after every active/pending reference is detached. A
/// tombstone rejects stale absent-predecessor writes, including after restart.
/// TODO: reclaim tombstones only once controller integration supplies a durable
/// retired-generation fence. Until then they count toward the bounded row quota.
pub async fn retire_in(
    tx: &mut Transaction<'_, Postgres>,
    identity: &Identity,
    previous: &Head,
) -> Result<bool, Error> {
    let (_, hash) = identity_document(identity)?;
    if previous.identity_hash != hash {
        return Err(Error::IdentityMismatch);
    }
    lock(tx).await?;
    let row = sqlx::query("select id,identity_hash,sequence,next_open_unix,checksum,retired from resistance_live_states where id=$1")
        .bind(previous.id).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(false);
    };
    if row.try_get::<bool, _>("retired")? || head(&row)? != *previous {
        return Ok(false);
    }
    let referenced: bool = sqlx::query_scalar(
        "select exists(select 1 from resistance_live_references where state_id=$1)",
    )
    .bind(previous.id)
    .fetch_one(&mut **tx)
    .await?;
    if referenced {
        return Ok(false);
    }
    sqlx::query("update resistance_live_states set retired=true,payload=null,updated_at=clock_timestamp() where id=$1")
        .bind(previous.id).execute(&mut **tx).await?;
    Ok(true)
}

#[cfg(test)]
mod tests;
