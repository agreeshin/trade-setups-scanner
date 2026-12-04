//! Native adaptive progress is a bounded pointer beside live readiness. Full
//! format1 detector bodies remain solely in resistance_live_states. Existing
//! 16 KiB adaptive cursors and every legacy algorithm retain their contracts.
use crate::continuous::live::{
    self, CheckpointExpectation, InitialAdaptiveCheckpoint, LiveInstrumentReadiness, WarmupLease,
};
use crate::{
    DbError,
    resistance_live::{self as state, Head, Identity, Role, Scope},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_domain::ResistanceShortParams;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};

pub const FORMAT: &str = "resistance-adaptive-progress-v1";
const MAX_METADATA: usize = 4 * 1024 * 1024;
fn invalid(code: &str) -> DbError {
    DbError::Json(format!("native adaptive: {code}"))
}
fn storage(error: state::Error) -> DbError {
    match error {
        state::Error::Sqlx(error) => DbError::Sqlx(error),
        error => DbError::Json(format!("native adaptive storage: {error}")),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReadToken {
    pub epoch: String,
    pub revision: String,
}
impl ReadToken {
    pub fn validate(&self) -> Result<(), DbError> {
        if self.epoch.is_empty()
            || self.epoch.len() > 128
            || self.epoch.chars().any(char::is_control)
            || self.revision.is_empty()
            || self.revision.len() > 19
            || !self.revision.bytes().all(|b| b.is_ascii_digit())
            || self.revision.parse::<i64>().ok().is_none_or(|v| v < 0)
        {
            return Err(invalid("source_token"));
        }
        Ok(())
    }
}
fn validate_read_token(identity: &Identity, token: &ReadToken) -> Result<(), DbError> {
    token.validate()?;
    let (epoch, revision) = identity
        .detector
        .source
        .snapshot
        .rsplit_once('/')
        .ok_or_else(|| invalid("source_snapshot_token"))?;
    let pinned = ReadToken {
        epoch: epoch.into(),
        revision: revision.into(),
    };
    pinned.validate()?;
    if token.epoch != pinned.epoch
        || token
            .revision
            .parse::<i64>()
            .map_err(|_| invalid("source_token"))?
            < pinned
                .revision
                .parse::<i64>()
                .map_err(|_| invalid("source_snapshot_token"))?
    {
        return Err(invalid("source_token_binding"));
    }
    Ok(())
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Progress {
    pub version: u16,
    pub instrument_id: i64,
    pub head: Head,
    pub read_token: ReadToken,
}
impl Progress {
    pub fn validate(&self) -> Result<(), DbError> {
        self.read_token.validate()?;
        if self.version != 1
            || !(1..=i64::from(i32::MAX)).contains(&self.instrument_id)
            || self.head.id <= 0
            || self.head.sequence <= 0
            || self.head.next_open_unix < 0
            || self.head.next_open_unix % 60 != 0
        {
            return Err(invalid("progress"));
        }
        Ok(())
    }
    pub fn checkpoint(&self, generation: i64) -> Value {
        json!({"format":FORMAT,"generationId":generation,"nextOpenUnix":self.head.next_open_unix,"native":self})
    }
    pub fn from_checkpoint(value: &Value, generation: i64) -> Result<Self, DbError> {
        if value["format"] != FORMAT || value["generationId"] != generation {
            return Err(invalid("checkpoint_format"));
        }
        let progress: Self =
            serde_json::from_value(value["native"].clone()).map_err(crate::json_error)?;
        progress.validate()?;
        if value["nextOpenUnix"].as_i64() != Some(progress.head.next_open_unix) {
            return Err(invalid("checkpoint_cursor"));
        }
        Ok(progress)
    }
}

pub fn consumer_id(
    owner: &str,
    profile: i64,
    generation: i64,
    revision: i64,
    anchor: i64,
    source: &setups_detector::ResistanceDetectorIdentity,
) -> Result<String, DbError> {
    let bytes = serde_json::to_vec(&(
        FORMAT,
        owner,
        profile,
        generation,
        revision,
        anchor,
        &source.source,
    ))
    .map_err(crate::json_error)?;
    Ok(format!("adaptive:{:x}", Sha256::digest(bytes)))
}
async fn metadata_in(
    tx: &mut Transaction<'_, Postgres>,
    generation: i64,
) -> Result<Vec<Value>, DbError> {
    let row=sqlx::query("select octet_length(live_readiness::text) bytes,live_readiness from continuous_generations where id=$1 for update")
        .bind(generation).fetch_one(&mut **tx).await?;
    if row.try_get::<i32, _>("bytes")? as usize > MAX_METADATA {
        return Err(invalid("metadata_resource_limit"));
    }
    let value: Value = row.try_get("live_readiness")?;
    let entries = value
        .as_array()
        .filter(|v| v.len() <= 1000)
        .ok_or_else(|| invalid("metadata_scope"))?
        .clone();
    Ok(entries)
}
fn progress(entries: &[Value], key: &str) -> Result<Option<Progress>, DbError> {
    let matching: Vec<_> = entries
        .iter()
        .filter(|v| v["instrumentKey"] == key)
        .collect();
    if matching.len() > 1 {
        return Err(invalid("duplicate_progress"));
    }
    matching
        .first()
        .and_then(|v| v.get("nativeProgress"))
        .filter(|v| !v.is_null())
        .cloned()
        .map(|v| {
            let p: Progress = serde_json::from_value(v).map_err(crate::json_error)?;
            p.validate()?;
            Ok(p)
        })
        .transpose()
}
pub async fn load_progress(
    pool: &PgPool,
    generation: i64,
    key: &str,
) -> Result<Option<Progress>, DbError> {
    let value:Option<Value>=sqlx::query_scalar("select e->'nativeProgress' from continuous_generations g cross join lateral jsonb_array_elements(g.live_readiness) e where g.id=$1 and e->>'instrumentKey'=$2")
        .bind(generation).bind(key).fetch_optional(pool).await?.flatten();
    value
        .map(|v| {
            let p: Progress = serde_json::from_value(v).map_err(crate::json_error)?;
            p.validate()?;
            Ok(p)
        })
        .transpose()
}
async fn validate_identity(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
    identity: &Identity,
) -> Result<(), DbError> {
    let parts: Vec<_> = identity.instrument_key.split('/').collect();
    let source = &identity.detector.source;
    if fence.algorithm_id != "resistance_short"
        || identity.owner_id != fence.owner_id
        || identity.scope
            != (Scope::Adaptive {
                profile_id: fence.slot_id,
                generation_id: fence.generation_id,
            })
        || identity.detector.consumer
            != consumer_id(
                &fence.owner_id,
                fence.slot_id,
                fence.generation_id,
                fence.config_revision,
                fence.initialization.anchor_close_unix,
                &identity.detector,
            )?
        || !live::valid_instrument_key(&identity.instrument_key)
        || parts.len() != 3
        || source.venue != parts[0]
        || source.instrument != parts[2]
        || source.source != "canonical-1m"
        || source.canonical_start < 0
        || source.canonical_start % 60 != 0
        || identity.bootstrap
            != (setups_detector::ResistanceBootstrap::CausalWarmup {
                emission_floor: source.canonical_start,
            })
    {
        return Err(invalid("state_binding"));
    }
    let row=sqlx::query("select spec,result from continuous_generations where id=$1 and owner_id=$2 and algorithm_id='resistance_short' and accepted and status='completed'")
        .bind(fence.generation_id).bind(&fence.owner_id).fetch_one(&mut **tx).await?;
    let result: Value = row.try_get("result")?;
    let params: ResistanceShortParams =
        serde_json::from_value(result["analytics"]["origin"]["params"].clone())
            .map_err(crate::json_error)?;
    if result["format"] != "resistance-continuous-v1"
        || result["analytics"]["gatePassed"] != true
        || identity.params != params
        || !live::scope_keys(&row.try_get::<Value, _>("spec")?)?.contains(&identity.instrument_key)
    {
        return Err(invalid("accepted_scope_or_params"));
    }
    Ok(())
}
async fn global_in(tx: &mut Transaction<'_, Postgres>) -> Result<bool, DbError> {
    Ok(
        sqlx::query_scalar::<_, Value>("select value from settings where key='live' for share")
            .fetch_optional(&mut **tx)
            .await?
            .is_some_and(|v| v["enabled"] == true),
    )
}

/// Fences -> full-state CAS -> pending reference -> metadata. The caller owns
/// one recently validated canonical source proof; any failure rolls back ALL.
pub async fn save_pending_in(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
    prepared: &state::PreparedState,
    previous_state: Option<&Head>,
    expected: Option<&Progress>,
    instrument_id: i64,
    read_token: ReadToken,
    limits: state::Limits,
) -> Result<Option<Progress>, DbError> {
    read_token.validate()?;
    if !live::lock_pending(tx, fence).await?
        || !global_in(tx).await?
        || !live::lease_current(tx, fence).await?
    {
        return Ok(None);
    }
    let identity = prepared.identity();
    validate_identity(tx, fence, identity).await?;
    validate_read_token(identity, &read_token)?;
    let mut entries = metadata_in(tx, fence.generation_id).await?;
    if progress(&entries, &identity.instrument_key)?.as_ref() != expected {
        return Ok(None);
    }
    if expected.is_none() {
        if let Some(old) = state::referenced_head(tx, identity, Role::Pending)
            .await
            .map_err(storage)?
        {
            let old_identity = state::identity_for_head_in(tx, &old)
                .await
                .map_err(storage)?;
            if old_identity == *identity {
                return Err(invalid("unaccounted_pending_reference"));
            }
            if !state::set_reference_in(tx, &old_identity, Role::Pending, Some(&old), None)
                .await
                .map_err(storage)?
            {
                return Err(invalid("superseded_pending_cas"));
            }
            retire_in(tx, &old_identity, &old).await?;
        }
    }
    let Some(head) = state::compare_and_swap_in(tx, prepared, previous_state, limits)
        .await
        .map_err(storage)?
    else {
        return Ok(None);
    };
    let previous_reference = expected.map(|old| {
        if old.head.id == head.id {
            &head
        } else {
            &old.head
        }
    });
    if !state::set_reference_in(tx, identity, Role::Pending, previous_reference, Some(&head))
        .await
        .map_err(storage)?
    {
        return Err(invalid("pending_reference_cas"));
    }
    let next = Progress {
        version: 1,
        instrument_id,
        head,
        read_token,
    };
    next.validate()?;
    let entry = json!({"instrumentKey":identity.instrument_key,"status":"warming","reason":null,
        "publicationFloorCloseUnix":fence.initialization.anchor_close_unix,"nativeProgress":next});
    if let Some(old) = entries
        .iter_mut()
        .find(|v| v["instrumentKey"] == identity.instrument_key)
    {
        *old = entry;
    } else {
        entries.push(entry);
    }
    entries.sort_by(|a, b| {
        a["instrumentKey"]
            .as_str()
            .cmp(&b["instrumentKey"].as_str())
    });
    if entries.len() > 1000
        || serde_json::to_vec(&entries)
            .map_err(crate::json_error)?
            .len()
            > MAX_METADATA / 2
    {
        return Err(invalid("metadata_resource_limit"));
    }
    sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(fence.generation_id)
        .bind(json!(entries))
        .execute(&mut **tx)
        .await?;
    if let Some(old) = expected.filter(|old| old.head.id != next.head.id) {
        let old_identity = state::identity_for_head_in(tx, &old.head)
            .await
            .map_err(storage)?;
        retire_in(tx, &old_identity, &old.head).await?;
    }
    if !live::lease_current(tx, fence).await? {
        return Err(invalid("warmup_lease_expired"));
    }
    Ok(Some(next))
}

pub(super) async fn promote_references_in(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
    expected: &[CheckpointExpectation],
    initial: &[InitialAdaptiveCheckpoint],
) -> Result<(), DbError> {
    if !global_in(tx).await? {
        return Err(invalid("live_disabled"));
    }
    let entries = metadata_in(tx, fence.generation_id).await?;
    for entry in expected {
        let old = entry
            .checkpoint
            .as_ref()
            .map(|old| Progress::from_checkpoint(&old.state, old.generation_id))
            .transpose()?;
        let new = initial
            .iter()
            .find(|new| new.instrument_key == entry.instrument_key)
            .map(|new| Progress::from_checkpoint(&new.state, fence.generation_id))
            .transpose()?;
        if let Some(new) = new {
            if progress(&entries, &entry.instrument_key)?.as_ref() != Some(&new) {
                return Err(invalid("pending_progress_cas"));
            }
            let identity = state::identity_for_head_in(tx, &new.head)
                .await
                .map_err(storage)?;
            validate_identity(tx, fence, &identity).await?;
            if identity.instrument_key != entry.instrument_key
                || !state::promote_references_in(
                    tx,
                    &identity,
                    old.as_ref().map(|p| &p.head),
                    &new.head,
                )
                .await
                .map_err(storage)?
            {
                return Err(invalid("promotion_reference_cas"));
            }
        } else if let Some(old) = &old {
            let identity = state::identity_for_head_in(tx, &old.head)
                .await
                .map_err(storage)?;
            if !state::set_reference_in(tx, &identity, Role::Active, Some(&old.head), None)
                .await
                .map_err(storage)?
            {
                return Err(invalid("retired_reference_cas"));
            }
        }
        if let Some(old) = old {
            let identity = state::identity_for_head_in(tx, &old.head)
                .await
                .map_err(storage)?;
            retire_in(tx, &identity, &old.head).await?;
        }
    }
    Ok(())
}
async fn retire_in(
    tx: &mut Transaction<'_, Postgres>,
    identity: &Identity,
    head: &Head,
) -> Result<(), DbError> {
    if !state::retire_in(tx, identity, head)
        .await
        .map_err(storage)?
    {
        return Err(invalid("native_retirement"));
    }
    // Authoritative profile/pending/source identity fences already changed in
    // this transaction; a retired unreferenced private body is now reclaimable.
    sqlx::query("delete from resistance_live_states where id=$1 and retired and not exists(select 1 from resistance_live_references where state_id=$1)")
        .bind(head.id).execute(&mut **tx).await?;
    Ok(())
}
pub(super) async fn merge_readiness_in(
    tx: &mut Transaction<'_, Postgres>,
    generation: i64,
    readiness: &[LiveInstrumentReadiness],
) -> Result<Value, DbError> {
    let old = metadata_in(tx, generation).await?;
    let mut result = Vec::with_capacity(readiness.len());
    for entry in readiness {
        let mut value = json!(entry);
        if let Some(progress) = progress(&old, &entry.instrument_key)? {
            value["nativeProgress"] = json!(progress);
        }
        result.push(value);
    }
    Ok(json!(result))
}

/// Native hot microbatch building block: controller/source proof and byte/row
/// admission belong to the owning caller; all changes remain in its tx.
pub async fn save_active_in(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
    prepared: &state::PreparedState,
    expected: &Progress,
    read_token: ReadToken,
    publication_floor: i64,
    events: &[crate::continuous::outbox::resistance::PreparedEvent],
    limits: state::Limits,
) -> Result<Option<Progress>, DbError> {
    use crate::continuous::outbox::resistance as carrier;
    expected.validate()?;
    read_token.validate()?;
    if events.len() > 32 {
        return Err(invalid("event_resource_limit"));
    }
    let control=sqlx::query("select desired_running,config_revision,config from adaptive_live_controls where id=$1 and owner_id=$2 and algorithm_id='resistance_short' for share")
        .bind(fence.slot_id).bind(&fence.owner_id).fetch_optional(&mut **tx).await?;
    let active:Option<i64>=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1 and owner_id=$2 and algorithm_id='resistance_short' for update")
        .bind(fence.slot_id).bind(&fence.owner_id).fetch_optional(&mut **tx).await?.flatten();
    let permitted = control.is_some_and(|r| {
        r.get::<bool, _>("desired_running")
            && r.get::<i64, _>("config_revision") == fence.config_revision
            && r.get::<Value, _>("config")["adaptiveEnabled"] == true
    });
    if !permitted || active != Some(fence.generation_id) || !global_in(tx).await? {
        return Ok(None);
    }
    let identity = prepared.identity();
    validate_identity(tx, fence, identity).await?;
    validate_read_token(identity, &read_token)?;
    let mut entries = metadata_in(tx, fence.generation_id).await?;
    if progress(&entries, &identity.instrument_key)?.as_ref() != Some(expected) {
        return Ok(None);
    }
    let Some(entry) = entries.iter_mut().find(|r| {
        r["instrumentKey"] == identity.instrument_key
            && r["status"] == "ready"
            && r["publicationFloorCloseUnix"].as_i64() == Some(publication_floor)
    }) else {
        return Ok(None);
    };
    let projection:Option<Value>=sqlx::query_scalar("select state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2 and generation_id=$3 for update")
        .bind(fence.slot_id).bind(&identity.instrument_key).bind(fence.generation_id).fetch_optional(&mut **tx).await?;
    if projection.as_ref() != Some(&expected.checkpoint(fence.generation_id)) {
        return Ok(None);
    }
    let Some(head) = state::compare_and_swap_in(tx, prepared, Some(&expected.head), limits)
        .await
        .map_err(storage)?
    else {
        return Ok(None);
    };
    if !state::set_reference_in(tx, identity, Role::Active, Some(&head), Some(&head))
        .await
        .map_err(storage)?
    {
        return Err(invalid("active_reference_cas"));
    }
    for event in events {
        let payload = event.payload();
        let close = payload["raw"]["closeTimeUnix"]
            .as_i64()
            .ok_or_else(|| invalid("event_close"))?;
        if close <= publication_floor
            || close <= expected.head.next_open_unix
            || close > head.next_open_unix
            || payload["raw"]["identity"] != json!(identity.detector)
            || payload["resistanceContext"]["scope"] != json!(identity.scope)
            || payload["resistanceContext"]["ownerId"] != identity.owner_id
            || payload["resistanceContext"]["configRevision"].as_i64()
                != Some(fence.config_revision)
        {
            return Err(invalid("event_state_or_watermark_binding"));
        }
        carrier::persist_in(tx, event)
            .await
            .map_err(|e| invalid(&e.to_string()))?;
    }
    let next = Progress {
        version: 1,
        instrument_id: expected.instrument_id,
        head,
        read_token,
    };
    next.validate()?;
    entry["nativeProgress"] = json!(next);
    sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(fence.generation_id)
        .bind(json!(entries))
        .execute(&mut **tx)
        .await?;
    sqlx::query("update adaptive_live_checkpoints set state=$3,updated_at=now() where slot_id=$1 and instrument_key=$2")
        .bind(fence.slot_id).bind(&identity.instrument_key).bind(next.checkpoint(fence.generation_id)).execute(&mut **tx).await?;
    Ok(Some(next))
}
