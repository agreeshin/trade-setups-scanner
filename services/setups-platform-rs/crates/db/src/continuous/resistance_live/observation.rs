//! A factual same-epoch reference observation, never write authorization,
//! scientific Ready, a stopped-predecessor certificate or a commit ACK.
use super::*;
use crate::continuous::profiles::native_activation::NativeActivationEpoch;

#[path = "observation/scoped_absence.rs"]
pub mod scoped_absence;

/// Controller inputs are untrusted until their existing DB locks/fences pass.
pub enum ReferenceAuthority<'a> {
    Active(&'a ActiveAdaptiveSlot),
    /// Pending storage role of a waiting member in the actual active generation.
    /// Uses existing active controller fences, not a fictitious warmup claim.
    Waiting(&'a ActiveAdaptiveSlot),
    Pending(&'a WarmupLease),
}
/// Private construction. Deliberately neither Clone nor Serialize/Deserialize.
/// Full bodies and controller transactions are never retained by this object.
pub struct ReferencedResumeObservation {
    control_revision: i64,
    epoch: NativeActivationEpoch,
    initialization: live::LiveInitialization,
    publication_floor: i64,
    role: Role,
    progress: Progress,
    identity: Identity,
    paid_claim: Option<WarmupLease>,
}
impl ReferencedResumeObservation {
    pub fn control_revision(&self) -> i64 {
        self.control_revision
    }
    pub fn epoch(&self) -> &NativeActivationEpoch {
        &self.epoch
    }
    pub fn initialization(&self) -> &live::LiveInitialization {
        &self.initialization
    }
    pub fn publication_floor(&self) -> i64 {
        self.publication_floor
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn progress(&self) -> &Progress {
        &self.progress
    }
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    /// Observed claim only. Its local Instant or old authority is not permission
    /// for later work; a final writer must recheck the actual current DB lease.
    pub fn paid_claim(&self) -> Option<&WarmupLease> {
        self.paid_claim.as_ref()
    }
    /// Bind one separately loaded body to this exact observation. Caller still
    /// must run full native codec restore and current captured-source proof.
    pub fn verify_body(&self, saved: &state::StoredState) -> Result<(), DbError> {
        if saved.head != self.progress.head
            || saved.identity != self.identity
            || saved.payload.is_empty()
            || saved.payload.len() > state::MAX_CHECKPOINT_BYTES
            || format!("{:x}", Sha256::digest(&saved.payload)) != self.progress.head.checksum
        {
            return Err(invalid("referenced_resume_body_binding"));
        }
        Ok(())
    }
}
pub(super) fn epoch_member(entry: &Value, role: Role, epoch: i64) -> bool {
    if entry["nativeProgressEpochRevision"].as_i64() != Some(epoch) {
        return false;
    }
    match role {
        Role::Active => {
            entry["status"] == "ready"
                && entry["nativeActivationEpochRevision"].as_i64() == Some(epoch)
        }
        Role::Pending => {
            matches!(
                entry["status"].as_str(),
                Some("warming" | "waiting" | "ready")
            ) && (entry["status"] != "ready"
                || entry["nativeActivationEpochRevision"].as_i64() == Some(epoch))
        }
    }
}
pub(super) async fn accepted_binding_in(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    profile: i64,
    generation: i64,
    key: &str,
    identity: &Identity,
    expected: &Progress,
) -> Result<bool, DbError> {
    let source = &identity.detector.source;
    let parts: Vec<_> = key.split('/').collect();
    if identity.owner_id != owner
        || identity.instrument_key != key
        || identity.scope
            != (Scope::Adaptive {
                profile_id: profile,
                generation_id: generation,
            })
        || identity.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
        || parts.len() != 3
        || source.venue != parts[0]
        || source.instrument != parts[2]
        || source.source != "canonical-1m"
        || source.canonical_start < 0
        || source.canonical_start % 60 != 0
        || expected.head.next_open_unix < source.canonical_start
        || identity.bootstrap
            != (setups_detector::ResistanceBootstrap::CausalWarmup {
                emission_floor: source.canonical_start,
            })
    {
        return Err(invalid("referenced_resume_identity_scope_source"));
    }
    validate_read_token(identity, &expected.read_token)?;
    // No consumer_id(today's revision/anchor) recomputation here: immutable
    // identity/hash was resolved from the exact current referenced head.
    let row=sqlx::query("select result->>'format' format,result#>'{analytics,gatePassed}' gate,coalesce(octet_length((result#>'{analytics,origin,params}')::text),0)::bigint+coalesce(octet_length((spec->'instruments')::text),0)::bigint bytes,case when coalesce(octet_length((result#>'{analytics,origin,params}')::text),0)::bigint+coalesce(octet_length((spec->'instruments')::text),0)::bigint<=$5 then result#>'{analytics,origin,params}' end params,case when coalesce(octet_length((result#>'{analytics,origin,params}')::text),0)::bigint+coalesce(octet_length((spec->'instruments')::text),0)::bigint<=$5 then jsonb_build_object('instruments',spec->'instruments') end scope from continuous_generations where id=$1 and owner_id=$2 and slot_id=$3 and algorithm_id=$4 and accepted and status='completed'")
        .bind(generation).bind(owner).bind(profile).bind("resistance_short").bind((MAX_METADATA/2) as i64).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(false);
    };
    if row.try_get::<i64, _>("bytes")? > MAX_METADATA as i64 / 2 {
        return Err(invalid("referenced_resume_snapshot_resource_limit"));
    }
    let params: ResistanceShortParams = serde_json::from_value(
        row.try_get::<Option<Value>, _>("params")?
            .ok_or_else(|| invalid("referenced_resume_params"))?,
    )
    .map_err(crate::json_error)?;
    let spec: Value = row
        .try_get::<Option<Value>, _>("scope")?
        .ok_or_else(|| invalid("referenced_resume_scope"))?;
    if row.try_get::<Option<String>, _>("format")?.as_deref() != Some("resistance-continuous-v1")
        || row.try_get::<Option<Value>, _>("gate")? != Some(json!(true))
        || identity.params != params
        || !live::scope_keys(&spec)?.contains(key)
    {
        return Err(invalid("referenced_resume_accepted_binding"));
    }
    Ok(true)
}

/// Mint only from current-E progress. Missing markers mean unavailable, not
/// "legacy ready". Closed activation admission does not prohibit factual reads,
/// but this result never opens it or authorizes any caller's writes.
pub async fn observe_referenced_resume(
    pool: &PgPool,
    authority: ReferenceAuthority<'_>,
    expected_epoch: i64,
    key: &str,
    expected: &Progress,
) -> Result<Option<ReferencedResumeObservation>, DbError> {
    expected.validate()?;
    let digest = |value: &str| {
        value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    let (owner, worker) = match &authority {
        ReferenceAuthority::Active(slot) | ReferenceAuthority::Waiting(slot) => {
            (slot.owner_id.as_str(), None)
        }
        ReferenceAuthority::Pending(lease) => {
            (lease.owner_id.as_str(), Some(lease.worker.as_str()))
        }
    };
    if expected_epoch <= 0
        || !live::valid_instrument_key(key)
        || !digest(&expected.head.identity_hash)
        || !digest(&expected.head.checksum)
        || owner.is_empty()
        || owner.len() > 120
        || owner.chars().any(char::is_control)
        || worker.is_some_and(|worker| {
            worker.is_empty() || worker.len() > 200 || worker.chars().any(char::is_control)
        })
    {
        return Err(invalid("referenced_resume_request"));
    }
    let mut tx = pool.begin().await?;
    live::control_timeouts(&mut tx).await?;
    let (owner, profile, generation, revision, initialization, role, claim) = match authority {
        ReferenceAuthority::Active(slot) => {
            if !lock_active_in(&mut tx, slot).await? {
                return Ok(None);
            }
            let initialization = slot
                .live_initialization
                .clone()
                .ok_or_else(|| invalid("referenced_resume_active_initializer"))?;
            (
                slot.owner_id.as_str(),
                slot.slot_id,
                slot.generation_id,
                slot.config_revision,
                initialization,
                Role::Active,
                None,
            )
        }
        ReferenceAuthority::Waiting(slot) => {
            if !lock_active_in(&mut tx, slot).await? {
                return Ok(None);
            }
            let initialization = slot
                .live_initialization
                .clone()
                .ok_or_else(|| invalid("referenced_resume_active_initializer"))?;
            (
                slot.owner_id.as_str(),
                slot.slot_id,
                slot.generation_id,
                slot.config_revision,
                initialization,
                Role::Pending,
                None,
            )
        }
        ReferenceAuthority::Pending(lease) => {
            if !pending_current_in(&mut tx, lease).await? {
                return Ok(None);
            }
            (
                lease.owner_id.as_str(),
                lease.slot_id,
                lease.generation_id,
                lease.config_revision,
                lease.initialization.clone(),
                Role::Pending,
                Some(lease.clone()),
            )
        }
    };
    let row=sqlx::query("select native_activation,accepted_generation_id from adaptive_profiles where id=$1 and owner_id=$2 and algorithm_id='resistance_short' and desired_running and control_revision=$3 for share")
        .bind(profile).bind(owner).bind(revision).fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let Some(raw) = row.try_get::<Option<Value>, _>("native_activation")? else {
        return Ok(None);
    };
    if serde_json::to_vec(&raw).map_err(crate::json_error)?.len() > 2048 {
        return Err(invalid("referenced_resume_epoch_resource_limit"));
    }
    let epoch: NativeActivationEpoch = serde_json::from_value(raw).map_err(crate::json_error)?;
    epoch
        .validate(revision)
        .map_err(|_| invalid("referenced_resume_epoch"))?;
    if epoch.epoch_revision != expected_epoch
        || claim.is_some() && row.try_get::<i64, _>("accepted_generation_id")? != generation
    {
        return Ok(None);
    }
    let row=sqlx::query("select octet_length(live_readiness::text)::bigint bytes,case when octet_length(live_readiness::text)<=$2 then live_readiness end entries from continuous_generations where id=$1 for update")
        .bind(generation).bind(MAX_METADATA as i64).fetch_one(&mut *tx).await?;
    if row.try_get::<i64, _>("bytes")? > MAX_METADATA as i64 {
        return Err(invalid("referenced_resume_metadata_resource_limit"));
    }
    let entries = match row.try_get::<Option<Value>, _>("entries")? {
        Some(Value::Array(entries)) if entries.len() <= 1000 => entries,
        _ => return Err(invalid("referenced_resume_metadata_scope")),
    };
    drop(row);
    if progress(&entries, key)?.as_ref() != Some(expected) {
        return Ok(None);
    }
    let Some(entry) = entries.iter().find(|entry| entry["instrumentKey"] == key) else {
        return Ok(None);
    };
    if !epoch_member(entry, role, expected_epoch) {
        return Ok(None);
    }
    let publication_floor = entry["publicationFloorCloseUnix"]
        .as_i64()
        .ok_or_else(|| invalid("referenced_resume_floor"))?;
    if publication_floor < epoch.publication_floor_close_unix
        || publication_floor < initialization.anchor_close_unix
        || publication_floor % 60 != 0
        || matches!(role, Role::Active) && publication_floor > expected.head.next_open_unix
    {
        return Err(invalid("referenced_resume_floor_binding"));
    }
    drop(entries);
    if matches!(role, Role::Active) {
        let checkpoint:Option<Value>=sqlx::query_scalar("select state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2 and generation_id=$3 for share")
            .bind(profile).bind(key).bind(generation).fetch_optional(&mut *tx).await?;
        if checkpoint.as_ref() != Some(&expected.checkpoint(generation)) {
            return Ok(None);
        }
    }
    // State before reference row locks matches the storage CAS lock order.
    let head_row=sqlx::query("select id from resistance_live_states where id=$1 and sequence=$2 and identity_hash=$3 and checksum=$4 and next_open_unix=$5 and owner_id=$6 and lane_key=$7 and instrument_key=$8 and generation_key=$9 and not retired for share")
        .bind(expected.head.id).bind(expected.head.sequence).bind(&expected.head.identity_hash).bind(&expected.head.checksum).bind(expected.head.next_open_unix)
        .bind(owner).bind(format!("adaptive:{profile}")).bind(key).bind(format!("adaptive:{generation}")).fetch_optional(&mut *tx).await?;
    if head_row.is_none() {
        return Ok(None);
    }
    let actual:Option<i64>=sqlx::query_scalar("select state_id from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key=$3 and role=$4 for share")
        .bind(owner).bind(format!("adaptive:{profile}")).bind(key).bind(match role {Role::Active=>"active",Role::Pending=>"pending"}).fetch_optional(&mut *tx).await?;
    if actual != Some(expected.head.id) {
        return Ok(None);
    }
    let identity = state::identity_for_head_in(&mut tx, &expected.head)
        .await
        .map_err(storage)?;
    if !accepted_binding_in(
        &mut tx, owner, profile, generation, key, &identity, expected,
    )
    .await?
    {
        return Ok(None);
    }
    if let Some(lease) = claim.as_ref() {
        if !pending_current_in(&mut tx, lease).await? {
            return Ok(None);
        }
    }
    tx.commit().await?;
    Ok(Some(ReferencedResumeObservation {
        control_revision: revision,
        epoch,
        initialization,
        publication_floor,
        role,
        progress: expected.clone(),
        identity,
        paid_claim: claim,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn current_epoch_membership_never_defaults_missing_or_old_tags() {
        let mut entry = json!({"status":"ready"});
        assert!(!epoch_member(&entry, Role::Active, 3));
        assert!(!epoch_member(&entry, Role::Pending, 3));
        entry["nativeProgressEpochRevision"] = 3.into();
        assert!(!epoch_member(&entry, Role::Active, 3));
        entry["nativeActivationEpochRevision"] = 3.into();
        assert!(epoch_member(&entry, Role::Active, 3));
        assert!(!epoch_member(&entry, Role::Active, 4));
    }
    #[test]
    fn warming_membership_is_not_scientific_ready() {
        let entry = json!({"status":"warming","nativeProgressEpochRevision":3});
        assert!(epoch_member(&entry, Role::Pending, 3));
        assert!(!epoch_member(&entry, Role::Active, 3));
        assert!(!epoch_member(&entry, Role::Pending, 4));
    }
}
