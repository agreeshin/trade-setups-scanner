//! Fixed resistance fencing only. Settings triggers cover the unconditional
//! helper, API merge-upsert and direct INSERT/UPDATE/DELETE without wire changes.
//! Lock order: control SHARE -> source SHARE -> full-state/outbox locks. Never
//! lock settings/list rows after this gate; their writers publish at COMMIT.
use super::{Error, PreparedState, Scope, checksum, valid_text};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity, ResistanceShortConsumer};
use setups_domain::{ResistanceShortParams, resistance::RESISTANCE_SHORT_ALGORITHM_VERSION};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};

pub const MAX_SOURCES: i64 = 1000;
pub mod controller;
const SOURCE_LOCK: i64 = 72_423_447;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Control {
    pub generation: i64,
    pub enabled: bool,
    pub params: ResistanceShortParams,
    pub list_configured: bool,
}

/// Only canonical source identity, not a mutable guard observation or consumer
/// cooldown. The caller still has to prove unchanged MD input under its guard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    document: Value,
    hash: String,
}
impl Source {
    pub fn from_detector(identity: &ResistanceDetectorIdentity) -> Result<Self, Error> {
        if identity.source.canonical_start < 0 {
            return Err(Error::Invalid("source_start"));
        }
        ResistanceShortConsumer::new(
            identity.clone(),
            ResistanceShortParams::default(),
            ResistanceBootstrap::CausalWarmup { emission_floor: 0 },
        )
        .map_err(Error::Detector)?;
        let source = &identity.source;
        // The tuple order is explicit; JSONB object ordering cannot change it.
        let bytes = serde_json::to_vec(&(
            "resistance-fixed-source-v1",
            &source.venue,
            &source.instrument,
            &source.source,
            &source.snapshot,
            source.timeframe,
            source.canonical_start,
        ))
        .map_err(|_| Error::Invalid("source"))?;
        let document = serde_json::to_value(source).map_err(|_| Error::Invalid("source"))?;
        if serde_json::to_vec(&document)
            .map_err(|_| Error::Invalid("source"))?
            .len()
            > 2048
        {
            return Err(Error::ResourceLimit);
        }
        Ok(Self {
            document,
            hash: checksum(&bytes),
        })
    }
    pub fn document(&self) -> &Value {
        &self.document
    }
    pub fn hash(&self) -> &str {
        &self.hash
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SourceHead {
    pub generation: i64,
    pub hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Fence {
    pub version: u16,
    pub algorithm_version: String,
    pub generation: i64,
    pub instrument_key: String,
    pub source: SourceHead,
}
impl Fence {
    /// Stable across process restart, different after permission/config/source
    /// ABA. Full owner hash keeps independent native consumers within 128 bytes.
    pub fn consumer_id(&self, owner: &str) -> Result<String, Error> {
        if !valid_text(owner, 120) {
            return Err(Error::Invalid("owner"));
        }
        Ok(format!(
            "fixed-rs/{}/{}/{}",
            checksum(owner.as_bytes()),
            self.generation,
            self.source.generation
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub control: Control,
    pub source: Source,
    pub fence: Fence,
}

fn instrument_parts(instrument: &str) -> Result<[&str; 3], Error> {
    if !valid_text(instrument, 400) {
        return Err(Error::Invalid("instrument"));
    }
    let parts: Vec<_> = instrument.split('/').collect();
    if parts.len() != 3 || parts.iter().any(|part| !valid_text(part, 128)) {
        return Err(Error::Invalid("instrument"));
    }
    Ok([parts[0], parts[1], parts[2]])
}

/// Holds the generation through the caller's transaction. Deferred own writes
/// are flushed first, so read-after-settings-write and rollback are exact too.
pub async fn lock_control_in(tx: &mut Transaction<'_, Postgres>) -> Result<Control, Error> {
    sqlx::query(
        "select set_config('statement_timeout','5000',true),set_config('lock_timeout','1000',true)",
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query("set constraints resistance_fixed_settings_insert,resistance_fixed_settings_update,resistance_fixed_settings_delete,resistance_fixed_list_insert,resistance_fixed_list_update,resistance_fixed_list_delete immediate")
        .execute(&mut **tx).await?;
    let row = sqlx::query("select generation,global_enabled,algorithm_enabled,list_configured,params_setting from resistance_fixed_control where id=1 for share")
        .fetch_optional(&mut **tx).await?.ok_or(Error::Invalid("fixed_control_missing"))?;
    let params: ResistanceShortParams = serde_json::from_value(row.try_get("params_setting")?)
        .map_err(|_| Error::Invalid("fixed_params"))?;
    params
        .validate()
        .map_err(|_| Error::Invalid("fixed_params"))?;
    Ok(Control {
        generation: row.try_get("generation")?,
        enabled: row.try_get::<bool, _>("global_enabled")?
            && row.try_get::<bool, _>("algorithm_enabled")?,
        params,
        list_configured: row.try_get("list_configured")?,
    })
}

pub async fn read_control(pool: &PgPool) -> Result<Control, Error> {
    let mut tx = pool.begin().await?;
    let control = lock_control_in(&mut tx).await?;
    tx.commit().await?;
    Ok(control)
}

pub async fn selected_in(
    tx: &mut Transaction<'_, Postgres>,
    control: &Control,
    instrument: &str,
) -> Result<bool, Error> {
    let parts = instrument_parts(instrument)?;
    if !control.enabled {
        return Ok(false);
    }
    if !control.list_configured {
        return Ok(true);
    }
    // MVCC read only: an uncommitted list edit cannot publish its generation
    // while we hold control SHARE. Taking a list row lock would invert ordering.
    Ok(sqlx::query_scalar("select exists(select 1 from instrument_lists where list_type='live' and exchange_code=$1 and category=$2 and symbol=$3)")
        .bind(parts[0]).bind(parts[1]).bind(parts[2]).fetch_one(&mut **tx).await?)
}

fn decode_source(row: &PgRow) -> Result<(SourceHead, Source), Error> {
    let identity: ResistanceDetectorIdentity = serde_json::from_value(json!({
        "consumer":"fixed-source-validation", "source":row.try_get::<Value, _>("source_identity")?
    }))
    .map_err(|_| Error::CorruptState)?;
    let source = Source::from_detector(&identity)?;
    let hash: String = row.try_get("source_hash")?;
    if hash != source.hash {
        return Err(Error::CorruptState);
    }
    Ok((
        SourceHead {
            generation: row.try_get("generation")?,
            hash,
        },
        source,
    ))
}

fn fence(control: &Control, instrument: &str, source: SourceHead) -> Fence {
    Fence {
        version: 1,
        algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
        generation: control.generation,
        instrument_key: instrument.into(),
        source,
    }
}

/// Source admission/replacement is explicit CAS, never inferred from an equal
/// hash after repair. First-source races have one winner. No old rows are evicted
/// to admit new instruments; exhaustion returns resource_limit.
pub async fn bind_source_in(
    tx: &mut Transaction<'_, Postgres>,
    expected: &Control,
    instrument: &str,
    previous: Option<&SourceHead>,
    source: &Source,
) -> Result<Option<Fence>, Error> {
    let control = lock_control_in(tx).await?;
    if &control != expected || !selected_in(tx, &control, instrument).await? {
        return Ok(None);
    }
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(SOURCE_LOCK)
        .execute(&mut **tx)
        .await?;
    let row = sqlx::query("select generation,source_identity,source_hash from resistance_fixed_sources where instrument_key=$1 for update")
        .bind(instrument).fetch_optional(&mut **tx).await?;
    let current = row.as_ref().map(decode_source).transpose()?;
    if current.as_ref().map(|(head, _)| head) != previous {
        return Ok(None);
    }
    if let Some((head, saved)) = &current {
        if saved == source {
            return Ok(Some(fence(&control, instrument, head.clone())));
        }
    } else {
        let count: i64 = sqlx::query_scalar("select count(*) from resistance_fixed_sources")
            .fetch_one(&mut **tx)
            .await?;
        if count >= MAX_SOURCES {
            return Err(Error::ResourceLimit);
        }
    }
    let generation = previous
        .map_or(Some(1), |head| head.generation.checked_add(1))
        .ok_or(Error::Invalid("source_generation_overflow"))?;
    sqlx::query("insert into resistance_fixed_sources(instrument_key,generation,source_identity,source_hash) values($1,$2,$3,$4) on conflict(instrument_key) do update set generation=excluded.generation,source_identity=excluded.source_identity,source_hash=excluded.source_hash")
        .bind(instrument).bind(generation).bind(&source.document).bind(&source.hash).execute(&mut **tx).await?;
    Ok(Some(fence(
        &control,
        instrument,
        SourceHead {
            generation,
            hash: source.hash.clone(),
        },
    )))
}

pub async fn read_fence_in(
    tx: &mut Transaction<'_, Postgres>,
    instrument: &str,
) -> Result<Option<Snapshot>, Error> {
    let control = lock_control_in(tx).await?;
    if !selected_in(tx, &control, instrument).await? {
        return Ok(None);
    }
    let row = sqlx::query("select generation,source_identity,source_hash from resistance_fixed_sources where instrument_key=$1 for share")
        .bind(instrument).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let (head, source) = decode_source(&row)?;
    Ok(Some(Snapshot {
        fence: fence(&control, instrument, head),
        control,
        source,
    }))
}

/// Native fixed outbox consumers must freeze this Fence at setup admission and
/// validate it immediately before transport; current settings equality is not a
/// substitute. This function does not send anything or rewrite old outbox rows.
pub async fn notification_permitted_in(
    tx: &mut Transaction<'_, Postgres>,
    expected: &Fence,
) -> Result<bool, Error> {
    if expected.version != 1
        || expected.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
        || expected.generation <= 0
        || expected.source.generation <= 0
    {
        return Ok(false);
    }
    Ok(read_fence_in(tx, &expected.instrument_key)
        .await?
        .is_some_and(|snapshot| snapshot.fence == *expected))
}

/// Header validation for the native full-state transaction, before state/outbox
/// writes. The existing generic resistance CAS remains an inactive storage API.
pub async fn state_permitted_in(
    tx: &mut Transaction<'_, Postgres>,
    expected: &Fence,
    prepared: &PreparedState,
) -> Result<bool, Error> {
    let identity = prepared.identity();
    if identity.scope
        != (Scope::Fixed {
            generation: expected.generation,
        })
        || identity.instrument_key != expected.instrument_key
        || identity.algorithm_version != expected.algorithm_version
        || identity.detector.consumer != expected.consumer_id(&identity.owner_id)?
    {
        return Ok(false);
    }
    let source = Source::from_detector(&identity.detector)?;
    if source.hash != expected.source.hash {
        return Ok(false);
    }
    let snapshot = read_fence_in(tx, &expected.instrument_key).await?;
    Ok(snapshot.is_some_and(|snapshot| {
        snapshot.fence == *expected && snapshot.control.params == identity.params
    }))
}

#[cfg(test)]
mod tests;
