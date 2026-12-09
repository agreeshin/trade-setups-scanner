//! Factual absence under actual hot-cohort authority. Never Ready/Waiting,
//! source evidence, an immutable lease, stopped admission or write permission.
use super::*;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Incumbent,
    Candidate,
}
pub enum Read {
    Unavailable,
    NotAbsent,
    Observed(ScopedAbsenceObservation),
}
/// No public construction, serde or Clone. All fields are factual DB bindings.
pub struct ScopedAbsenceObservation {
    snapshot: Snapshot,
}
#[derive(PartialEq)]
struct Snapshot {
    owner: String,
    profile: i64,
    old: i64,
    candidate: i64,
    revision: i64,
    worker: String,
    token: i64,
    attempt: i32,
    deadline: i64,
    epoch: [u8; 32],
    old_definition: [u8; 32],
    new_definition: [u8; 32],
    old_initialization: [u8; 32],
    new_initialization: [u8; 32],
    key: String,
    side: Side,
    old_member: bool,
    new_member: bool,
    target_entry: [u8; 32],
    counterpart_role: Option<Role>,
}
impl ScopedAbsenceObservation {
    pub fn same_fact(&self, other: &Self) -> bool {
        self.snapshot == other.snapshot
    }
    pub fn key(&self) -> &str {
        &self.snapshot.key
    }
    pub fn side(&self) -> Side {
        self.snapshot.side
    }
    pub fn old_member(&self) -> bool {
        self.snapshot.old_member
    }
    pub fn new_member(&self) -> bool {
        self.snapshot.new_member
    }
}
fn hash(value: &Value) -> Result<[u8; 32], DbError> {
    let bytes = serde_json::to_vec(value).map_err(crate::json_error)?;
    if bytes.len() > MAX_METADATA {
        return Err(invalid("scoped_absence_digest_budget"));
    }
    Ok(Sha256::digest(bytes).into())
}
/// Native accepted definition only. Controller/paid ownership is checked by
/// existing helpers, not reconstructed from these persisted scalar fields.
async fn definition(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
    generation: i64,
) -> Result<Option<(BTreeSet<String>, [u8; 32])>, DbError> {
    let row=sqlx::query("select result->>'format' format,result#>'{analytics,gatePassed}' gate,octet_length(jsonb_build_object('instruments',spec->'instruments','params',result#>'{analytics,origin,params}')::text)::bigint bytes,case when octet_length(jsonb_build_object('instruments',spec->'instruments','params',result#>'{analytics,origin,params}')::text)<=$5 then jsonb_build_object('instruments',spec->'instruments','params',result#>'{analytics,origin,params}') end definition from continuous_generations where id=$1 and owner_id=$2 and slot_id=$3 and algorithm_id=$4 and accepted and status='completed' for share")
        .bind(generation).bind(&fence.owner_id).bind(fence.slot_id).bind("resistance_short").bind((MAX_METADATA/2) as i64).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.try_get::<i64, _>("bytes")? > MAX_METADATA as i64 / 2 {
        return Err(invalid("scoped_absence_definition_budget"));
    }
    if row.try_get::<Option<String>, _>("format")?.as_deref() != Some("resistance-continuous-v1")
        || row.try_get::<Option<Value>, _>("gate")? != Some(json!(true))
    {
        return Err(invalid("scoped_absence_accepted_definition"));
    }
    let value = row
        .try_get::<Option<Value>, _>("definition")?
        .ok_or_else(|| invalid("scoped_absence_definition"))?;
    let _: setups_domain::ResistanceShortParams =
        serde_json::from_value(value["params"].clone()).map_err(crate::json_error)?;
    Ok(Some((live::scope_keys(&value)?, hash(&value)?)))
}

/// Both actual cohort definitions are read under the existing slot/controller
/// locks. This API has no metadata-only or observer-None success fallback.
pub async fn observe_scoped_absence(
    pool: &PgPool,
    fence: &WarmupLease,
    old: &ActiveAdaptiveSlot,
    expected_epoch: i64,
    key: &str,
    side: Side,
) -> Result<Read, DbError> {
    if expected_epoch <= 0
        || !live::valid_instrument_key(key)
        || fence.owner_id.is_empty()
        || fence.owner_id.len() > 120
        || fence.worker.is_empty()
        || fence.worker.len() > 200
        || fence.owner_id.chars().any(char::is_control)
        || fence.worker.chars().any(char::is_control)
        || old.owner_id != fence.owner_id
        || old.slot_id != fence.slot_id
        || old.config_revision != fence.config_revision
        || old.generation_id == fence.generation_id
        || old.algorithm_id != "resistance_short"
        || fence.algorithm_id != "resistance_short"
    {
        return Err(invalid("scoped_absence_request"));
    }
    let mut tx = pool.begin().await?;
    live::control_timeouts(&mut tx).await?;
    if !pending_current_in(&mut tx, fence).await? || !lock_active_in(&mut tx, old).await? {
        return Ok(Read::Unavailable);
    }
    let row=sqlx::query("select native_activation,accepted_generation_id from adaptive_profiles where id=$1 and owner_id=$2 and algorithm_id='resistance_short' and desired_running and control_revision=$3 for share")
        .bind(fence.slot_id).bind(&fence.owner_id).bind(fence.config_revision).fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(Read::Unavailable);
    };
    if row.try_get::<i64, _>("accepted_generation_id")? != fence.generation_id {
        return Ok(Read::Unavailable);
    }
    let Some(raw) = row.try_get::<Option<Value>, _>("native_activation")? else {
        return Ok(Read::Unavailable);
    };
    if serde_json::to_vec(&raw).map_err(crate::json_error)?.len() > 2048 {
        return Err(invalid("scoped_absence_epoch_budget"));
    }
    let epoch: NativeActivationEpoch =
        serde_json::from_value(raw.clone()).map_err(crate::json_error)?;
    epoch
        .validate(fence.config_revision)
        .map_err(|_| invalid("scoped_absence_epoch"))?;
    if epoch.epoch_revision != expected_epoch {
        return Ok(Read::Unavailable);
    }
    let Some((old_keys, old_definition)) = definition(&mut tx, fence, old.generation_id).await?
    else {
        return Ok(Read::Unavailable);
    };
    let Some((new_keys, new_definition)) = definition(&mut tx, fence, fence.generation_id).await?
    else {
        return Ok(Read::Unavailable);
    };
    let old_member = old_keys.contains(key);
    let new_member = new_keys.contains(key);
    if (!old_member && !new_member) || (side == Side::Candidate && !new_member) {
        return Err(invalid("scoped_absence_not_union_member"));
    }
    let old_entries = metadata_in(&mut tx, old.generation_id).await?;
    let new_entries = metadata_in(&mut tx, fence.generation_id).await?;
    let old_progress = progress(&old_entries, key)?;
    let new_progress = progress(&new_entries, key)?;
    let (target, entries, opposite, opposite_entries, opposite_generation) = match side {
        Side::Incumbent => (
            old.generation_id,
            &old_entries,
            &new_progress,
            &new_entries,
            fence.generation_id,
        ),
        Side::Candidate => (
            fence.generation_id,
            &new_entries,
            &old_progress,
            &old_entries,
            old.generation_id,
        ),
    };
    if match side {
        Side::Incumbent => old_progress.is_some(),
        Side::Candidate => new_progress.is_some(),
    } {
        return Ok(Read::NotAbsent);
    }
    let target_entries: Vec<_> = entries
        .iter()
        .filter(|e| e["instrumentKey"] == key)
        .collect();
    if target_entries.len() > 1 {
        return Err(invalid("scoped_absence_duplicate_entry"));
    }
    if side == Side::Incumbent && !old_member && !target_entries.is_empty() {
        return Ok(Read::NotAbsent);
    }
    let entry = target_entries.first().map_or(Value::Null, |e| (*e).clone());
    if entry.to_string().len() > 16384 {
        return Err(invalid("scoped_absence_entry_budget"));
    }
    let target_state:bool=sqlx::query_scalar("select exists(select 1 from resistance_live_states where owner_id=$1 and lane_key=$2 and instrument_key=$3 and generation_key=$4 and not retired)")
        .bind(&fence.owner_id).bind(format!("adaptive:{}",fence.slot_id)).bind(key).bind(format!("adaptive:{target}")).fetch_one(&mut *tx).await?;
    if target_state {
        return Ok(Read::NotAbsent);
    }
    let checkpoint=sqlx::query("select generation_id,state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2 for share")
        .bind(fence.slot_id).bind(key).fetch_optional(&mut *tx).await?;
    let mut counterpart_role = None;
    let mut opposite_identity = None;
    if let Some(p) = opposite {
        let Some(e) = opposite_entries.iter().find(|e| e["instrumentKey"] == key) else {
            return Ok(Read::NotAbsent);
        };
        let role = if opposite_generation == fence.generation_id {
            Role::Pending
        } else if e["status"] == "ready" {
            Role::Active
        } else {
            Role::Pending
        };
        if !epoch_member(e, role, expected_epoch) {
            return Ok(Read::Unavailable);
        }
        let identity = state::identity_for_head_in(&mut tx, &p.head)
            .await
            .map_err(storage)?;
        if !accepted_binding_in(
            &mut tx,
            &fence.owner_id,
            fence.slot_id,
            opposite_generation,
            key,
            &identity,
            p,
        )
        .await?
        {
            return Ok(Read::Unavailable);
        }
        if state::referenced_head(&mut tx, &identity, role)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&p.head)
        {
            return Ok(Read::NotAbsent);
        }
        counterpart_role = Some(role);
        opposite_identity = Some(identity);
    }
    // Enumerate only reference metadata; no payload/body/source is loaded.
    let refs=sqlx::query("select role,state_id from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key=$3 order by role limit 3 for share")
        .bind(&fence.owner_id).bind(format!("adaptive:{}",fence.slot_id)).bind(key).fetch_all(&mut *tx).await?;
    if refs.len() > 2 {
        return Err(invalid("scoped_absence_reference_budget"));
    }
    for r in &refs {
        let role = r.try_get::<String, _>("role")?;
        if !matches!(role.as_str(), "active" | "pending") {
            return Ok(Read::NotAbsent);
        }
        let Some(p) = opposite else {
            return Ok(Read::NotAbsent);
        };
        let wanted = match counterpart_role {
            Some(Role::Active) => "active",
            Some(Role::Pending) => "pending",
            None => return Ok(Read::NotAbsent),
        };
        if role != wanted || r.try_get::<i64, _>("state_id")? != p.head.id {
            return Ok(Read::NotAbsent);
        }
    }
    if opposite_identity.is_some() && refs.len() != 1 {
        return Ok(Read::NotAbsent);
    }
    match (side, counterpart_role, checkpoint) {
        (Side::Incumbent, _, Some(_)) => return Ok(Read::NotAbsent),
        (Side::Candidate, Some(Role::Active), Some(row)) => {
            let p = opposite
                .as_ref()
                .ok_or_else(|| invalid("scoped_absence_counterpart"))?;
            if row.try_get::<i64, _>("generation_id")? != old.generation_id
                || row.try_get::<Value, _>("state")? != p.checkpoint(old.generation_id)
            {
                return Ok(Read::NotAbsent);
            }
        }
        (Side::Candidate, Some(Role::Active), None) | (Side::Candidate, _, Some(_)) => {
            return Ok(Read::NotAbsent);
        }
        _ => {}
    }
    if !pending_current_in(&mut tx, fence).await? || !lock_active_in(&mut tx, old).await? {
        return Ok(Read::Unavailable);
    }
    let snapshot = Snapshot {
        owner: fence.owner_id.clone(),
        profile: fence.slot_id,
        old: old.generation_id,
        candidate: fence.generation_id,
        revision: fence.config_revision,
        worker: fence.worker.clone(),
        token: fence.token,
        attempt: fence.attempt,
        deadline: fence.attempt_deadline_unix,
        epoch: hash(&raw)?,
        old_definition,
        new_definition,
        old_initialization: hash(&json!(old.live_initialization))?,
        new_initialization: hash(&json!(fence.initialization))?,
        key: key.into(),
        side,
        old_member,
        new_member,
        target_entry: hash(&entry)?,
        counterpart_role,
    };
    tx.commit().await?;
    Ok(Read::Observed(ScopedAbsenceObservation { snapshot }))
}
