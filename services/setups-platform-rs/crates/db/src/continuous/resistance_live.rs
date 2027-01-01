//! Native adaptive progress is a bounded pointer beside live readiness. Full
//! format1 detector bodies remain solely in resistance_live_states. Existing
//! 16 KiB adaptive cursors and every legacy algorithm retain their contracts.
use crate::continuous::ActiveAdaptiveSlot;
use crate::continuous::live::{
    self, CheckpointExpectation, InitialAdaptiveCheckpoint, LiveInstrumentReadiness, WarmupLease,
};
use crate::{
    DbError,
    resistance_live::{self as state, Head, Identity, Role, Scope},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_domain::{ResistanceShortParams, resistance::RESISTANCE_SHORT_ALGORITHM_VERSION};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};

#[path = "resistance_live/rejoin.rs"]
mod rejoin;
pub use rejoin::{RejoinStage, join_waiting_guarded, reconcile_waiting_join};

#[path = "resistance_live/observation.rs"]
mod observation;
pub use observation::{ReferenceAuthority, ReferencedResumeObservation, observe_referenced_resume};
pub use observation::scoped_absence;

pub const FORMAT: &str = "resistance-adaptive-progress-v1";

#[path = "resistance_live/epoch_muted.rs"]
pub mod epoch_muted;
#[path = "resistance_live/stopped_sealer.rs"]
pub mod stopped_sealer;
#[path = "resistance_live/stopped_binding.rs"]
pub mod stopped_binding;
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
pub struct LiveOrigin {
    pub version: u16,
    pub captured_at: String,
    pub seed: u64,
}

/// Native dispatch input, not a legacy scalar-history recipe. The shared slot
/// remains the identity consumed by the native engine/writer; immutable native
/// provenance and effective typed parameters are retained alongside it.
#[derive(Debug, Clone)]
pub struct SlotProjection {
    pub slot: ActiveAdaptiveSlot,
    pub params: ResistanceShortParams,
    pub study_hash: String,
    pub input_hash: String,
    pub live_origin: LiveOrigin,
}
#[derive(Debug, Clone)]
pub struct PendingSlotProjection {
    pub profile: SlotProjection,
    pub expected_active_generation_id: Option<i64>,
    pub warmup_status: String,
    pub readiness_frontier: Option<i64>,
}
#[derive(Debug, Default)]
pub struct SlotProjections {
    pub active: Vec<SlotProjection>,
    pub pending: Vec<PendingSlotProjection>,
}
const MAX_PROJECTION_ROWS: usize = 512;
const MAX_PROJECTION_BYTES: i64 = 32 * 1024 * 1024;
fn projection_budget(rows: usize, bytes: i64) -> Result<(), DbError> {
    if rows > MAX_PROJECTION_ROWS || bytes > MAX_PROJECTION_BYTES {
        return Err(invalid("slot_projection_resource_limit"));
    }
    Ok(())
}

/// One statement/snapshot for both pointers: accepting a newer pending result
/// never projects it as the incumbent. No research state or lease is required.
/// Rows and combined snapshot bytes are bounded before bodies cross the wire;
/// the returned vectors belong to the caller's current refresh only.
pub async fn slot_projections(pool: &PgPool, owner: &str) -> Result<SlotProjections, DbError> {
    let rows = sqlx::query(r#"
        with candidates as (
            select s.id slot_id,s.owner_id,s.algorithm_id,
                s.min_setups_per_day::double precision frequency,
                s.active_generation_id,s.pending_status,s.readiness_frontier,
                pointer.pending,g.id generation_id,g.study_id,p.config_revision,
                n.value->>'externalName' external_name,
                octet_length(g.spec::text)::bigint+coalesce(octet_length(g.result::text),0)
                    +octet_length(g.live_readiness::text)
                    +coalesce(octet_length(g.live_initialization::text),0) snapshot_bytes
            from continuous_slots s
            cross join lateral (values (s.active_generation_id,false),(s.pending_generation_id,true)) pointer(generation_id,pending)
            join continuous_generations g on g.id=pointer.generation_id
                and g.owner_id=s.owner_id and g.slot_id=s.id and g.algorithm_id=s.algorithm_id
            join adaptive_live_controls p on p.id=s.id and p.owner_id=s.owner_id and p.algorithm_id=s.algorithm_id
            left join settings n on n.key='algorithm:'||s.algorithm_id
            where s.owner_id=$1 and s.algorithm_id='resistance_short'
                and p.desired_running and p.config->'adaptiveEnabled'='true'::jsonb
                and g.accepted and g.status='completed'
                and (not pointer.pending or (g.live_init_status is distinct from 'exhausted'
                    and g.live_init_status is distinct from 'superseded'))
            order by s.id,pointer.pending limit 513
        ), budget as (select coalesce(sum(snapshot_bytes),0)::bigint bytes from candidates)
        select c.*,b.bytes projection_bytes,g.spec,g.result,g.live_initialization,g.live_readiness
        from candidates c cross join budget b
        left join continuous_generations g on g.id=c.generation_id and b.bytes<=$2
        order by c.slot_id,c.pending
    "#).bind(owner).bind(MAX_PROJECTION_BYTES).fetch_all(pool).await?;
    projection_budget(
        rows.len(),
        rows.first()
            .map(|r| r.try_get::<i64, _>("projection_bytes"))
            .transpose()?
            .unwrap_or(0),
    )?;
    let mut result = SlotProjections::default();
    for row in rows {
        let spec: Value = row.try_get("spec")?;
        let snapshot: Value = row.try_get("result")?;
        let origin = &snapshot["analytics"]["origin"];
        let winner = &snapshot["analytics"]["winner"];
        let params: ResistanceShortParams =
            serde_json::from_value(origin["params"].clone()).map_err(crate::json_error)?;
        params
            .validate()
            .map_err(|_| invalid("projection_params"))?;
        let winning_params: ResistanceShortParams =
            serde_json::from_value(winner["trial"]["params"].clone()).map_err(crate::json_error)?;
        let live_origin: LiveOrigin =
            serde_json::from_value(snapshot["liveOrigin"].clone()).map_err(crate::json_error)?;
        let hash = |key: &str| -> Result<String, DbError> {
            let value = snapshot[key]
                .as_str()
                .ok_or_else(|| invalid("projection_hash"))?;
            if value.len() != 64
                || !value.bytes().all(|b| b.is_ascii_hexdigit())
                || origin[key] != value
            {
                return Err(invalid("projection_hash_binding"));
            }
            Ok(value.into())
        };
        let study_hash = hash("studyHash")?;
        let input_hash = hash("inputHash")?;
        let mean_expectancy = winner["mean_score"]
            .as_f64()
            .filter(|v| v.is_finite())
            .ok_or_else(|| invalid("projection_mean"))?;
        let slot_id: i64 = row.try_get("slot_id")?;
        let frequency: f64 = row.try_get("frequency")?;
        if snapshot["format"] != "resistance-continuous-v1"
            || snapshot["analytics"]["gatePassed"] != true
            || origin["version"] != 1
            || origin["algorithmId"] != "resistance_short"
            || origin["algorithmVersion"] != RESISTANCE_SHORT_ALGORITHM_VERSION
            || spec["algorithmId"] != "resistance_short"
            || spec["algorithmVersion"] != RESISTANCE_SHORT_ALGORITHM_VERSION
            || spec["direction"] != "short"
        {
            return Err(invalid("projection_snapshot_binding"));
        }
        if params != winning_params
            || !winner["trial"]["analytics"].is_object()
            || !winner["recommendation"].is_object()
        {
            return Err(invalid("projection_winner_binding"));
        }
        // The native admitted-frequency struct is snake_case inside the
        // camelCase post-chain origin; preserve its actual persisted schema.
        if origin["profile"]["profile_id"] != slot_id.to_string()
            || origin["profile"]["min_setups_per_day"].as_f64() != Some(frequency)
        {
            return Err(invalid("projection_profile_binding"));
        }
        if live_origin.version != 1
            || live_origin.captured_at.len() > 64
            || chrono::DateTime::parse_from_rfc3339(&live_origin.captured_at).is_err()
            || spec["seed"].as_u64() != Some(live_origin.seed)
        {
            return Err(invalid("projection_live_origin_binding"));
        }
        let (live_initialization, live_readiness) = live::decode_live_metadata(&row)?;
        let slot = ActiveAdaptiveSlot {
            manual: false,
            owner_id: row.try_get("owner_id")?,
            algorithm_id: row.try_get("algorithm_id")?,
            slot_id,
            generation_id: row.try_get("generation_id")?,
            study_id: row.try_get("study_id")?,
            config_revision: row.try_get("config_revision")?,
            min_setups_per_day: frequency,
            params: origin["params"].clone(),
            analytics: winner["trial"]["analytics"].clone(),
            selected_cell: winner["recommendation"].clone(),
            mean_expectancy,
            direction: "short".into(),
            external_name: row
                .try_get::<Option<String>, _>("external_name")?
                .unwrap_or_else(|| crate::algorithm_name("resistance_short")),
            live_initialization,
            live_readiness,
            spec,
            result: snapshot,
        };
        let projection = SlotProjection {
            slot,
            params,
            study_hash,
            input_hash,
            live_origin,
        };
        if row.try_get::<bool, _>("pending")? {
            result.pending.push(PendingSlotProjection {
                profile: projection,
                expected_active_generation_id: row.try_get("active_generation_id")?,
                warmup_status: row.try_get("pending_status")?,
                readiness_frontier: row.try_get("readiness_frontier")?,
            });
        } else {
            result.active.push(projection);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod projection_tests {
    use super::*;

    #[test]
    fn native_projection_budget_accepts_boundary_and_rejects_either_overrun() {
        assert!(projection_budget(0, 0).is_ok());
        assert!(projection_budget(MAX_PROJECTION_ROWS, MAX_PROJECTION_BYTES).is_ok());
        assert!(projection_budget(MAX_PROJECTION_ROWS + 1, 0).is_err());
        assert!(projection_budget(1, MAX_PROJECTION_BYTES + 1).is_err());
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
    owner: &str,
    profile: i64,
    generation: i64,
    revision: i64,
    anchor: i64,
    identity: &Identity,
) -> Result<(), DbError> {
    let parts: Vec<_> = identity.instrument_key.split('/').collect();
    let source = &identity.detector.source;
    if identity.owner_id != owner
        || identity.scope
            != (Scope::Adaptive {
                profile_id: profile,
                generation_id: generation,
            })
        || identity.detector.consumer
            != consumer_id(
                owner,
                profile,
                generation,
                revision,
                anchor,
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
    let row=sqlx::query("select spec,result from continuous_generations where id=$1 and owner_id=$2 and slot_id=$3 and algorithm_id='resistance_short' and accepted and status='completed'")
        .bind(generation).bind(owner).bind(profile).fetch_one(&mut **tx).await?;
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
    if fence.algorithm_id != "resistance_short" {
        return Err(invalid("state_binding"));
    }
    if !pending_current_in(tx, fence).await? {
        return Ok(None);
    }
    let identity = prepared.identity();
    validate_identity(
        tx,
        &fence.owner_id,
        fence.slot_id,
        fence.generation_id,
        fence.config_revision,
        fence.initialization.anchor_close_unix,
        identity,
    )
    .await?;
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

// Native pending ACKs use the same process/slot/global ordering as their
// writer, but additionally pin actual initializer, attempt and hard deadline.
async fn pending_current_in(tx:&mut Transaction<'_,Postgres>,fence:&WarmupLease)->Result<bool,DbError> {
    if fence.algorithm_id!="resistance_short" {return Err(invalid("pending_algorithm"));}
    live::control_timeouts(tx).await?;
    if !live::lock_pending(tx,fence).await? || !global_in(tx).await? || !live::lease_current(tx,fence).await? {return Ok(false);}
    // Match claim's rounded transport second; the precise timestamp still
    // independently fences expiry below, without extending the deadline.
    let current:bool=sqlx::query_scalar("select exists(select 1 from continuous_generations g where g.id=$1 and g.owner_id=$2 and g.slot_id=$3 and g.algorithm_id=$4 and g.accepted and g.status='completed' and g.live_init_status='running' and g.live_init_attempts=$5 and g.live_initialization=$6 and extract(epoch from g.live_init_deadline)::bigint=$7 and g.live_init_deadline>clock_timestamp())")
        .bind(fence.generation_id).bind(&fence.owner_id).bind(fence.slot_id).bind(&fence.algorithm_id)
        .bind(fence.attempt).bind(json!(fence.initialization)).bind(fence.attempt_deadline_unix)
        .fetch_one(&mut **tx).await?;
    Ok(current)
}
pub async fn pending_lease_current(pool:&PgPool,fence:&WarmupLease)->Result<bool,DbError> {
    let mut tx=pool.begin().await?;
    let current=pending_current_in(&mut tx,fence).await?;
    tx.commit().await?;Ok(current)
}
/// Strong ACK boundary. A body/cursor alone is never confirmation: actual
/// lease/control/initializer, pending role, metadata and bounded rehashed bytes
/// must describe the same exact successor in this locked transaction.
pub async fn reconcile_pending_in(
    tx:&mut Transaction<'_,Postgres>,fence:&WarmupLease,prepared:&state::PreparedState,
    expected:Option<&Progress>,instrument_id:i64,read_token:&ReadToken,next_open_unix:i64,
)->Result<state::Reconciliation,DbError> {
    use state::Reconciliation as Outcome;
    if let Some(expected)=expected {expected.validate()?;}
    read_token.validate()?;
    if next_open_unix<prepared.identity().detector.source.canonical_start || next_open_unix%60!=0 {return Err(invalid("pending_ack_cursor"));}
    if !pending_current_in(tx,fence).await? {return Ok(Outcome::Changed);}
    let identity=prepared.identity();
    validate_identity(tx,&fence.owner_id,fence.slot_id,fence.generation_id,fence.config_revision,
        fence.initialization.anchor_close_unix,identity).await?;
    validate_read_token(identity,read_token)?;
    if let Some(expected)=expected {validate_read_token(identity,&expected.read_token)?;}
    let entries=metadata_in(tx,fence.generation_id).await?;
    let actual=progress(&entries,&identity.instrument_key)?;
    let reference:Option<i64>=sqlx::query_scalar("select state_id from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key=$3 and role='pending' for share")
        .bind(&fence.owner_id).bind(format!("adaptive:{}",fence.slot_id)).bind(&identity.instrument_key)
        .fetch_optional(&mut **tx).await?;
    let Some(actual)=actual else {
        if expected.is_some() || reference.is_some() {return Ok(Outcome::Changed);}
        // An orphan/tombstone cannot masquerade as an absent predecessor.
        let exists:bool=sqlx::query_scalar("select exists(select 1 from resistance_live_states where owner_id=$1 and lane_key=$2 and instrument_key=$3 and identity=$4)")
            .bind(&fence.owner_id).bind(format!("adaptive:{}",fence.slot_id)).bind(&identity.instrument_key)
            .bind(json!(identity)).fetch_one(&mut **tx).await?;
        return Ok(if !exists && live::lease_current(tx,fence).await? {Outcome::Predecessor}else{Outcome::Changed});
    };
    if !entries.iter().any(|entry|entry["instrumentKey"]==identity.instrument_key
        && entry["status"]=="warming" && entry["publicationFloorCloseUnix"].as_i64()==Some(fence.initialization.anchor_close_unix))
        || reference!=Some(actual.head.id) || actual.instrument_id!=instrument_id {return Ok(Outcome::Changed);}
    let Some(head)=state::referenced_head(tx,identity,Role::Pending).await.map_err(storage)? else {return Ok(Outcome::Changed);};
    if head!=actual.head || state::identity_for_head_in(tx,&head).await.map_err(storage)?!=*identity
        || state::referenced_head(tx,identity,Role::Active).await.map_err(storage)?.is_some_and(|active|active.id==head.id)
        || expected.is_some_and(|old|old.head.id!=head.id || old.head.identity_hash!=head.identity_hash)
    {return Ok(Outcome::Changed);}
    let row=sqlx::query("select case when octet_length(payload)<=$2::bigint then payload else null end payload from resistance_live_states where id=$1 and sequence=$3 and identity_hash=$4 and checksum=$5 and next_open_unix=$6 and not retired for share")
        .bind(head.id).bind(state::MAX_CHECKPOINT_BYTES as i64).bind(head.sequence).bind(&head.identity_hash)
        .bind(&head.checksum).bind(head.next_open_unix).fetch_optional(&mut **tx).await?;
    let Some(row)=row else {return Ok(Outcome::Changed);};
    let payload:Option<Vec<u8>>=row.try_get("payload")?;
    let payload=payload.ok_or_else(||invalid("pending_ack_body_resource_limit"))?;
    if payload.is_empty() || format!("{:x}",Sha256::digest(&payload))!=head.checksum {return Err(invalid("pending_ack_body_checksum"));}
    drop(payload);
    if !live::lease_current(tx,fence).await? {return Ok(Outcome::Changed);}
    if Some(&actual)==expected {return Ok(Outcome::Predecessor);}
    if Some(head.sequence)==expected.map_or(Some(1),|old|old.head.sequence.checked_add(1))
        && head.next_open_unix==next_open_unix && head.checksum==format!("{:x}",Sha256::digest(prepared.bytes()))
        && actual.read_token==*read_token {return Ok(Outcome::Successor(head));}
    Ok(Outcome::Changed)
}

pub(super) async fn promote_references_in(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
    expected: &[CheckpointExpectation],
    initial: &[InitialAdaptiveCheckpoint],
) -> Result<(), DbError> {
    if fence.algorithm_id != "resistance_short" {
        return Err(invalid("state_binding"));
    }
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
            validate_identity(
                tx,
                &fence.owner_id,
                fence.slot_id,
                fence.generation_id,
                fence.config_revision,
                fence.initialization.anchor_close_unix,
                &identity,
            )
            .await?;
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
            if let Some(prior)=old.iter().find(|prior|prior["instrumentKey"]==entry.instrument_key) {
                for field in ["nativeProgressEpochRevision","nativeActivationEpochRevision"] {
                    if let Some(marker)=prior.get(field) {value[field]=marker.clone();}
                }
            }
        }
        result.push(value);
    }
    Ok(json!(result))
}

/// Native hot microbatch building block: controller/source proof and byte/row
/// admission belong to the owning caller; all changes remain in its tx.
pub async fn save_active_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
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
    if !lock_active_in(tx, slot).await? {
        return Ok(None);
    }
    let identity = prepared.identity();
    validate_identity(
        tx,
        &slot.owner_id,
        slot.slot_id,
        slot.generation_id,
        slot.config_revision,
        slot.live_initialization.as_ref().unwrap().anchor_close_unix,
        identity,
    )
    .await?;
    validate_read_token(identity, &read_token)?;
    let mut entries = metadata_in(tx, slot.generation_id).await?;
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
        .bind(slot.slot_id).bind(&identity.instrument_key).bind(slot.generation_id).fetch_optional(&mut **tx).await?;
    if projection.as_ref() != Some(&expected.checkpoint(slot.generation_id))
        || state::referenced_head(tx, identity, Role::Active)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&expected.head)
    {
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
            || payload["resistanceContext"]["configRevision"].as_i64() != Some(slot.config_revision)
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
        .bind(slot.generation_id)
        .bind(json!(entries))
        .execute(&mut **tx)
        .await?;
    sqlx::query("update adaptive_live_checkpoints set state=$3,updated_at=now() where slot_id=$1 and instrument_key=$2")
        .bind(slot.slot_id).bind(&identity.instrument_key).bind(next.checkpoint(slot.generation_id)).execute(&mut **tx).await?;
    Ok(Some(next))
}

// Shared by active writes and lost-ACK reconciliation. Lock order matches the
// existing writer: profile control, slot, global permission, then generation.
// A newer accepted/pending generation does not revoke the actual incumbent.
async fn lock_active_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
) -> Result<bool, DbError> {
    let init = slot
        .live_initialization
        .as_ref()
        .ok_or_else(|| invalid("active_initialization"))?;
    if slot.algorithm_id != "resistance_short"
        || slot.owner_id.is_empty()
        || slot.slot_id <= 0
        || slot.generation_id <= 0
        || slot.study_id <= 0
        || slot.config_revision <= 0
        || init.version != 1
        || init.anchor_close_unix < 0
        || init.anchor_close_unix % 60 != 0
        || init.detector_from_open_unix < 0
        || init.detector_from_open_unix % 60 != 0
        || init.detector_from_open_unix > init.anchor_close_unix
        || init.anchor_close_unix.checked_add(60) != Some(init.emit_from_close_unix)
    {
        return Err(invalid("active_control_binding"));
    }
    let control=sqlx::query("select desired_running,config_revision,config from adaptive_live_controls where id=$1 and owner_id=$2 and algorithm_id='resistance_short' for share")
        .bind(slot.slot_id).bind(&slot.owner_id).fetch_optional(&mut **tx).await?;
    let active:Option<i64>=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1 and owner_id=$2 and algorithm_id='resistance_short' for update")
        .bind(slot.slot_id).bind(&slot.owner_id).fetch_optional(&mut **tx).await?.flatten();
    let permitted = control.is_some_and(|row| {
        row.get::<bool, _>("desired_running")
            && row.get::<i64, _>("config_revision") == slot.config_revision
            && row.get::<Value, _>("config")["adaptiveEnabled"] == true
    });
    if !permitted || active != Some(slot.generation_id) || !global_in(tx).await? {
        return Ok(false);
    }
    let actual:Option<Value>=sqlx::query_scalar("select live_initialization from continuous_generations where id=$1 and owner_id=$2 and slot_id=$3 and study_id=$4 and algorithm_id='resistance_short' and accepted and status='completed' for update")
        .bind(slot.generation_id).bind(&slot.owner_id).bind(slot.slot_id).bind(slot.study_id)
        .fetch_optional(&mut **tx).await?.flatten();
    Ok(actual.as_ref() == Some(&json!(init)))
}

/// Reconcile an uncertain active commit under the same current authority as
/// its writer. Never infer success from an unreferenced/pending body or a
/// generation/cursor alone. At most one bounded checkpoint is rehashed.
pub async fn reconcile_active_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
    prepared: &state::PreparedState,
    expected: &Progress,
    read_token: &ReadToken,
    publication_floor: i64,
    next_open_unix: i64,
) -> Result<state::Reconciliation, DbError> {
    use state::Reconciliation as Outcome;
    expected.validate()?;
    if next_open_unix < expected.head.next_open_unix || next_open_unix % 60 != 0 {
        return Err(invalid("reconciliation_cursor"));
    }
    if !lock_active_in(tx, slot).await? {
        return Ok(Outcome::Changed);
    }
    let identity = prepared.identity();
    validate_identity(
        tx,
        &slot.owner_id,
        slot.slot_id,
        slot.generation_id,
        slot.config_revision,
        slot.live_initialization.as_ref().unwrap().anchor_close_unix,
        identity,
    )
    .await?;
    validate_read_token(identity, read_token)?;
    let entries = metadata_in(tx, slot.generation_id).await?;
    if !entries.iter().any(|entry| {
        entry["instrumentKey"] == identity.instrument_key
            && entry["status"] == "ready"
            && entry["publicationFloorCloseUnix"].as_i64() == Some(publication_floor)
    }) {
        return Ok(Outcome::Changed);
    }
    let Some(actual) = progress(&entries, &identity.instrument_key)? else {
        return Ok(Outcome::Changed);
    };
    let projection:Option<Value>=sqlx::query_scalar("select state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2 and generation_id=$3 for update")
        .bind(slot.slot_id).bind(&identity.instrument_key).bind(slot.generation_id).fetch_optional(&mut **tx).await?;
    if projection.as_ref() != Some(&actual.checkpoint(slot.generation_id)) {
        return Ok(Outcome::Changed);
    }
    // Keep ownership stable until this reconciliation transaction ends.
    let reference:Option<i64>=sqlx::query_scalar("select state_id from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key=$3 and role='active' for share")
        .bind(&slot.owner_id).bind(format!("adaptive:{}",slot.slot_id)).bind(&identity.instrument_key)
        .fetch_optional(&mut **tx).await?;
    if reference != Some(actual.head.id) {
        return Ok(Outcome::Changed);
    }
    let Some(head) = state::referenced_head(tx, identity, Role::Active)
        .await
        .map_err(storage)?
    else {
        return Ok(Outcome::Changed);
    };
    if head != actual.head
        || head.id != expected.head.id
        || head.identity_hash != expected.head.identity_hash
    {
        return Ok(Outcome::Changed);
    }
    if state::identity_for_head_in(tx, &head)
        .await
        .map_err(storage)?
        != *identity
    {
        return Ok(Outcome::Changed);
    }
    // Do not fetch an oversized body merely to discover its size afterwards.
    let row=sqlx::query("select case when octet_length(payload)<=$2::bigint then payload else null end payload from resistance_live_states where id=$1 and sequence=$3 and identity_hash=$4 and checksum=$5 and next_open_unix=$6 and not retired for share")
        .bind(head.id).bind(state::MAX_CHECKPOINT_BYTES as i64).bind(head.sequence).bind(&head.identity_hash)
        .bind(&head.checksum).bind(head.next_open_unix).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(Outcome::Changed);
    };
    let payload: Option<Vec<u8>> = row.try_get("payload")?;
    let payload = payload.ok_or_else(|| invalid("reconciliation_body_resource_limit"))?;
    if payload.is_empty() || format!("{:x}", Sha256::digest(&payload)) != head.checksum {
        return Err(invalid("reconciliation_body_checksum"));
    }
    drop(payload);
    if actual == *expected {
        return Ok(Outcome::Predecessor);
    }
    if Some(head.sequence) == expected.head.sequence.checked_add(1)
        && head.next_open_unix == next_open_unix
        && head.checksum == format!("{:x}", Sha256::digest(prepared.bytes()))
        && actual.instrument_id == expected.instrument_id
        && actual.read_token == *read_token
    {
        return Ok(Outcome::Successor(head));
    }
    Ok(Outcome::Changed)
}
