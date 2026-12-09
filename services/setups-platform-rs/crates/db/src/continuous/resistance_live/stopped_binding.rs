//! Committed custody is history, never current source/work/Ready permission.
use super::*;
use crate::continuous::profiles::native_activation::{self, NativeActivationEpoch};
use std::collections::BTreeMap;
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
#[derive(Clone, Serialize)]
struct Candidate {
    progress: Progress,
    identity: Identity,
}
/// Bounded per-job projection; no full payload/global cache. Load once.
pub struct StoppedManifest {
    owner: String,
    profile: i64,
    generation: i64,
    epoch: NativeActivationEpoch,
    hash: String,
    members: BTreeMap<String, Candidate>,
}
/// Private DB construction, no Clone/Serde. Final writer rechecks authority.
pub struct StoppedMemberBinding {
    manifest_hash: String,
    lease: WarmupLease,
    epoch: NativeActivationEpoch,
    candidate: Candidate,
    entry: Option<Value>,
    publication_floor: i64,
}
impl StoppedMemberBinding {
    pub fn progress(&self) -> &Progress {
        &self.candidate.progress
    }
    pub fn identity(&self) -> &Identity {
        &self.candidate.identity
    }
    pub fn epoch(&self) -> &NativeActivationEpoch {
        &self.epoch
    }
    pub fn paid_claim(&self) -> &WarmupLease {
        &self.lease
    }
    pub fn publication_floor(&self) -> i64 {
        self.publication_floor
    }
    pub fn manifest_hash(&self) -> &str {
        &self.manifest_hash
    }
    pub fn source_requirement(&self) -> stopped_sealer::SourceRequirement {
        stopped_sealer::SourceRequirement {
            state_id: self.progress().head.id,
            identity: self.identity().clone(),
            progress: self.progress().clone(),
        }
    }
    pub fn verify_body(&self, saved: &state::StoredState) -> Result<(), DbError> {
        if saved.head != self.progress().head
            || saved.identity != *self.identity()
            || saved.payload.is_empty()
            || saved.payload.len() > state::MAX_CHECKPOINT_BYTES
            || format!("{:x}", Sha256::digest(&saved.payload)) != saved.head.checksum
        {
            return Err(invalid("stopped_member_body"));
        }
        Ok(())
    }
}
fn same_claim(a: &WarmupLease, b: &WarmupLease) -> bool {
    a.algorithm_id == b.algorithm_id
        && a.owner_id == b.owner_id
        && a.slot_id == b.slot_id
        && a.generation_id == b.generation_id
        && a.config_revision == b.config_revision
        && a.worker == b.worker
        && a.token == b.token
        && a.attempt == b.attempt
        && a.attempt_deadline_unix == b.attempt_deadline_unix
        && a.initialization == b.initialization
}
async fn authority_in(
    tx: &mut Transaction<'_, Postgres>,
    lease: &WarmupLease,
    epoch: i64,
) -> Result<Option<NativeActivationEpoch>, DbError> {
    if lease.algorithm_id != "resistance_short" || !pending_current_in(tx, lease).await? {
        return Ok(None);
    }
    let row=sqlx::query("select native_activation from adaptive_profiles where id=$1 and owner_id=$2 and algorithm_id='resistance_short' and desired_running and control_revision=$3 and accepted_generation_id=$4 for share")
        .bind(lease.slot_id).bind(&lease.owner_id).bind(lease.config_revision).bind(lease.generation_id).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let actual =
        native_activation::decode(row.try_get("native_activation")?, lease.config_revision)?;
    Ok(actual.filter(|value| value.epoch_revision == epoch))
}
fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, DbError> {
    serde_json::from_value(value).map_err(crate::json_error)
}
fn captured_progress(
    proof: &Value,
    key: &str,
    generation: i64,
    head: &Head,
) -> Result<Progress, DbError> {
    let mut candidates = Vec::new();
    for row in proof["generations"]
        .as_array()
        .ok_or_else(|| invalid("stopped_manifest_generations"))?
    {
        if row["id"].as_i64() == Some(generation) {
            let entries = row["readiness"]
                .as_array()
                .ok_or_else(|| invalid("stopped_manifest_readiness"))?;
            if let Some(value) = progress(entries, key)? {
                if value.head == *head {
                    candidates.push(value);
                }
            }
        }
    }
    for name in ["current", "archived"] {
        for row in proof[name]
            .as_array()
            .ok_or_else(|| invalid("stopped_manifest_checkpoints"))?
        {
            if row["generation_id"].as_i64() == Some(generation) && row["instrument_key"] == key {
                let value = Progress::from_checkpoint(&row["state"], generation)?;
                if value.head == *head && !candidates.contains(&value) {
                    candidates.push(value);
                }
            }
        }
    }
    candidates.dedup();
    if candidates.len() != 1 {
        return Err(invalid("stopped_manifest_source_progress"));
    }
    Ok(candidates.remove(0))
}
fn members(
    proof: &Value,
    owner: &str,
    profile: i64,
    generation: i64,
) -> Result<BTreeMap<String, Candidate>, DbError> {
    let plans = proof["plans"]
        .as_array()
        .ok_or_else(|| invalid("stopped_manifest_plans"))?;
    let bodies = proof["bodies"]
        .as_array()
        .ok_or_else(|| invalid("stopped_manifest_bodies"))?;
    if plans.len() > 1000 || bodies.len() > 8192 {
        return Err(invalid("stopped_manifest_member_budget"));
    }
    let mut result = BTreeMap::new();
    let mut seen = std::collections::BTreeSet::new();
    for plan in plans {
        let key = plan["key"]
            .as_str()
            .filter(|key| live::valid_instrument_key(key))
            .ok_or_else(|| invalid("stopped_manifest_key"))?;
        if !seen.insert(key) {
            return Err(invalid("stopped_manifest_duplicate_member"));
        }
        if plan["afterPending"].is_null() {
            continue;
        } // Never birth permission.
        let head: Head = decode(plan["afterPending"].clone())?;
        let matching: Vec<_> = bodies
            .iter()
            .filter(|body| body["head"]["id"].as_i64() == Some(head.id))
            .collect();
        if matching.len() != 1 {
            return Err(invalid("stopped_manifest_candidate_body"));
        }
        let body = matching[0];
        let identity: Identity = decode(body["identity"].clone())?;
        if body["retired"] != false
            || decode::<Head>(body["head"].clone())? != head
            || identity.owner_id != owner
            || identity.instrument_key != key
            || identity.scope
                != (Scope::Adaptive {
                    profile_id: profile,
                    generation_id: generation,
                })
        {
            return Err(invalid("stopped_manifest_candidate_scope"));
        }
        let progress = captured_progress(proof, key, generation, &head)?;
        result.insert(key.into(), Candidate { progress, identity });
    }
    Ok(result)
}
/// Release SQL locks before bounded immutable proof decode/hash.
pub async fn load_stopped_manifest(
    pool: &PgPool,
    lease: &WarmupLease,
    epoch: i64,
    expected_hash: &str,
) -> Result<Option<StoppedManifest>, DbError> {
    if expected_hash.len() != 64 {
        return Err(invalid("stopped_manifest_request"));
    }
    let mut tx = pool.begin().await?;
    let Some(actual) = authority_in(&mut tx, lease, epoch).await? else {
        return Ok(None);
    };
    let row=sqlx::query("select manifest_hash,authority_revision,octet_length(proof::text)::bigint bytes,case when octet_length(proof::text)<=$5 then proof end proof from native_stopped_predecessors where owner_id=$1 and profile_id=$2 and epoch_revision=$3 and target_generation_id=$4")
        .bind(&lease.owner_id).bind(lease.slot_id).bind(epoch).bind(lease.generation_id).bind(MAX_MANIFEST_BYTES as i64).fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.try_get::<String, _>("manifest_hash")? != expected_hash
        || row.try_get::<i64, _>("authority_revision")? > lease.config_revision
    {
        return Err(invalid("stopped_manifest_receipt_conflict"));
    }
    if row.try_get::<i64, _>("bytes")? > MAX_MANIFEST_BYTES as i64 {
        return Err(invalid("stopped_manifest_resource_limit"));
    }
    tx.commit().await?;
    let proof: Value = row
        .try_get::<Option<Value>, _>("proof")?
        .ok_or_else(|| invalid("stopped_manifest_proof"))?;
    if stopped_sealer::hash(&proof)? != expected_hash
        || decode::<NativeActivationEpoch>(proof["epoch"].clone())? != actual
    {
        return Err(invalid("stopped_manifest_hash_epoch"));
    }
    let projected = members(&proof, &lease.owner_id, lease.slot_id, lease.generation_id)?;
    drop(proof);
    Ok(Some(StoppedManifest {
        owner: lease.owner_id.clone(),
        profile: lease.slot_id,
        generation: lease.generation_id,
        epoch: actual,
        hash: expected_hash.into(),
        members: projected,
    }))
}
async fn member_in(
    tx: &mut Transaction<'_, Postgres>,
    lease: &WarmupLease,
    manifest: &StoppedManifest,
    key: &str,
) -> Result<Option<StoppedMemberBinding>, DbError> {
    if lease.owner_id != manifest.owner
        || lease.slot_id != manifest.profile
        || lease.generation_id != manifest.generation
    {
        return Ok(None);
    }
    let Some(epoch) = authority_in(tx, lease, manifest.epoch.epoch_revision).await? else {
        return Ok(None);
    };
    if epoch != manifest.epoch {
        return Ok(None);
    }
    let Some(candidate) = manifest.members.get(key) else {
        return Ok(None);
    };
    state::lock(tx).await.map_err(storage)?;
    if !observation::accepted_binding_in(
        tx,
        &manifest.owner,
        manifest.profile,
        manifest.generation,
        key,
        &candidate.identity,
        &candidate.progress,
    )
    .await?
        || state::referenced_head(tx, &candidate.identity, Role::Pending)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&candidate.progress.head)
        || state::identity_for_head_in(tx, &candidate.progress.head)
            .await
            .map_err(storage)?
            != candidate.identity
    {
        return Ok(None);
    }
    let entries = metadata_in(tx, lease.generation_id).await?;
    if entries
        .iter()
        .filter(|entry| entry["instrumentKey"] == key)
        .count()
        > 1
    {
        return Err(invalid("stopped_member_duplicate_entry"));
    }
    let current = progress(&entries, key)?;
    if current
        .as_ref()
        .is_some_and(|value| value != &candidate.progress)
    {
        return Ok(None);
    }
    let entry = entries
        .iter()
        .find(|entry| entry["instrumentKey"] == key)
        .cloned();
    if entry.as_ref().is_some_and(|entry| {
        entry["nativeProgressEpochRevision"].as_i64() == Some(epoch.epoch_revision)
            || entry["nativeActivationEpochRevision"].as_i64() == Some(epoch.epoch_revision)
    }) {
        return Ok(None);
    }
    let old_floor = match &entry {
        Some(entry) => entry["publicationFloorCloseUnix"]
            .as_i64()
            .ok_or_else(|| invalid("stopped_member_floor"))?,
        None => 0,
    };
    if old_floor < 0 || old_floor % 60 != 0 {
        return Err(invalid("stopped_member_floor"));
    }
    let floor = old_floor
        .max(epoch.publication_floor_close_unix)
        .max(lease.initialization.emit_from_close_unix)
        .max(lease.initialization.anchor_close_unix);
    Ok(Some(StoppedMemberBinding {
        manifest_hash: manifest.hash.clone(),
        lease: lease.clone(),
        epoch,
        candidate: candidate.clone(),
        entry,
        publication_floor: floor,
    }))
}
pub async fn observe_stopped_member(
    pool: &PgPool,
    lease: &WarmupLease,
    manifest: &StoppedManifest,
    key: &str,
) -> Result<Option<StoppedMemberBinding>, DbError> {
    let mut tx = pool.begin().await?;
    let result = member_in(&mut tx, lease, manifest, key).await?;
    tx.commit().await?;
    Ok(result)
}
async fn exact_current_in(
    tx: &mut Transaction<'_, Postgres>,
    lease: &WarmupLease,
    binding: &StoppedMemberBinding,
) -> Result<bool, DbError> {
    if !same_claim(lease, &binding.lease) {
        return Ok(false);
    }
    let Some(epoch) = authority_in(tx, lease, binding.epoch.epoch_revision).await? else {
        return Ok(false);
    };
    if epoch != binding.epoch {
        return Ok(false);
    }
    let committed:bool=sqlx::query_scalar("select exists(select 1 from native_stopped_predecessors where owner_id=$1 and profile_id=$2 and epoch_revision=$3 and target_generation_id=$4 and manifest_hash=$5)")
        .bind(&lease.owner_id).bind(lease.slot_id).bind(epoch.epoch_revision).bind(lease.generation_id).bind(&binding.manifest_hash).fetch_one(&mut **tx).await?;
    // A committed custody receipt is not a current accepted-source witness.
    // Recheck the same frozen params/member scope at the final CAS fence AND
    // on lost-reply ACK, as the accepted same-E reconciliation already does.
    Ok(committed
        && observation::accepted_binding_in(
            tx,
            &lease.owner_id,
            lease.slot_id,
            lease.generation_id,
            &binding.identity().instrument_key,
            binding.identity(),
            binding.progress(),
        )
        .await?)
}
pub async fn save_first_stopped_muted_in(
    tx: &mut Transaction<'_, Postgres>,
    lease: &WarmupLease,
    binding: &StoppedMemberBinding,
    prepared: &state::PreparedState,
    read_token: ReadToken,
    limits: state::Limits,
) -> Result<Option<Progress>, DbError> {
    let previous = binding.progress();
    if prepared.identity() != binding.identity()
        || prepared.next_open_unix() <= previous.head.next_open_unix
    {
        return Err(invalid("stopped_first_not_real_successor"));
    }
    epoch_muted::token(prepared.identity(), &previous.read_token, &read_token)?;
    if !exact_current_in(tx, lease, binding).await? {
        return Ok(None);
    }
    state::lock(tx).await.map_err(storage)?;
    let identity = prepared.identity();
    if !observation::accepted_binding_in(
        tx,
        &lease.owner_id,
        lease.slot_id,
        lease.generation_id,
        &identity.instrument_key,
        identity,
        previous,
    )
    .await?
        || state::referenced_head(tx, identity, Role::Pending)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&previous.head)
        || state::identity_for_head_in(tx, &previous.head)
            .await
            .map_err(storage)?
            != *identity
    {
        return Ok(None);
    }
    let mut entries = metadata_in(tx, lease.generation_id).await?;
    if entries
        .iter()
        .filter(|entry| entry["instrumentKey"] == identity.instrument_key)
        .count()
        > 1
    {
        return Err(invalid("stopped_first_duplicate_entry"));
    }
    let index = entries
        .iter()
        .position(|entry| entry["instrumentKey"] == identity.instrument_key);
    if index.map(|index| &entries[index]) != binding.entry.as_ref() {
        return Ok(None);
    }
    if let Some(progress) = progress(&entries, &identity.instrument_key)? {
        if progress != *previous {
            return Ok(None);
        }
    }
    let Some(head) = state::compare_and_swap_in(tx, prepared, Some(&previous.head), limits)
        .await
        .map_err(storage)?
    else {
        return Ok(None);
    };
    if head.id != previous.head.id || head.identity_hash != previous.head.identity_hash {
        return Err(invalid("stopped_first_identity_changed"));
    }
    if !state::set_reference_in(tx, identity, Role::Pending, Some(&head), Some(&head))
        .await
        .map_err(storage)?
    {
        return Err(invalid("stopped_first_role_cas"));
    }
    let next = Progress {
        version: 1,
        instrument_id: previous.instrument_id,
        head,
        read_token,
    };
    let mut entry = binding
        .entry
        .clone()
        .unwrap_or_else(|| json!({"instrumentKey":identity.instrument_key}));
    entry["nativeProgress"] = json!(next);
    entry["nativeProgressEpochRevision"] = json!(binding.epoch.epoch_revision);
    entry["status"] = "warming".into();
    entry["publicationFloorCloseUnix"] = json!(binding.publication_floor);
    let object = entry
        .as_object_mut()
        .ok_or_else(|| invalid("stopped_first_entry"))?;
    object.remove("nativeActivationEpochRevision");
    object.remove("reason");
    if let Some(index) = index {
        entries[index] = entry;
    } else {
        if entries.len() >= 1000 {
            return Err(invalid("stopped_first_scope_budget"));
        }
        entries.push(entry);
    }
    let changed = sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(lease.generation_id)
        .bind(json!(entries))
        .execute(&mut **tx)
        .await?
        .rows_affected();
    if changed != 1 || !exact_current_in(tx, lease, binding).await? {
        return Err(invalid("stopped_first_final_fence"));
    }
    Ok(Some(next))
}
/// Strong current-authority successor fact, not source permission or old-page
/// credit after expiry. Same-E continuation consumes a NEW actual observation.
pub async fn reconcile_first_stopped_in(
    tx: &mut Transaction<'_, Postgres>,
    lease: &WarmupLease,
    binding: &StoppedMemberBinding,
    prepared: &state::PreparedState,
    read_token: &ReadToken,
) -> Result<Option<Progress>, DbError> {
    let previous = binding.progress();
    if prepared.identity() != binding.identity()
        || prepared.next_open_unix() <= previous.head.next_open_unix
    {
        return Err(invalid("stopped_first_ack_input"));
    }
    epoch_muted::token(prepared.identity(), &previous.read_token, read_token)?;
    if !exact_current_in(tx, lease, binding).await? {
        return Ok(None);
    }
    state::lock(tx).await.map_err(storage)?;
    let entries = metadata_in(tx, lease.generation_id).await?;
    let Some(actual) = progress(&entries, &prepared.identity().instrument_key)? else {
        return Ok(None);
    };
    if entries
        .iter()
        .filter(|entry| entry["instrumentKey"] == prepared.identity().instrument_key)
        .count()
        != 1
    {
        return Err(invalid("stopped_first_ack_duplicate_entry"));
    }
    let entry = entries
        .iter()
        .find(|entry| entry["instrumentKey"] == prepared.identity().instrument_key)
        .ok_or_else(|| invalid("stopped_first_ack_entry"))?;
    if entry["status"] != "warming"
        || entry["nativeProgressEpochRevision"].as_i64() != Some(binding.epoch.epoch_revision)
        || entry["nativeActivationEpochRevision"].as_i64().is_some()
        || entry["publicationFloorCloseUnix"].as_i64() != Some(binding.publication_floor)
        || actual.instrument_id != previous.instrument_id
        || actual.read_token != *read_token
        || actual.head.id != previous.head.id
        || actual.head.identity_hash != previous.head.identity_hash
        || Some(actual.head.sequence) != previous.head.sequence.checked_add(1)
        || actual.head.next_open_unix != prepared.next_open_unix()
        || actual.head.checksum != format!("{:x}", Sha256::digest(prepared.bytes()))
        || state::referenced_head(tx, prepared.identity(), Role::Pending)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&actual.head)
        || state::identity_for_head_in(tx, &actual.head)
            .await
            .map_err(storage)?
            != *prepared.identity()
    {
        return Ok(None);
    }
    let row=sqlx::query("select case when octet_length(payload)<=$2 then payload end payload from resistance_live_states where id=$1 and sequence=$3 and checksum=$4 and identity_hash=$5 and next_open_unix=$6 and not retired for share")
        .bind(actual.head.id).bind(state::MAX_CHECKPOINT_BYTES as i64).bind(actual.head.sequence).bind(&actual.head.checksum).bind(&actual.head.identity_hash).bind(actual.head.next_open_unix).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let payload: Option<Vec<u8>> = row.try_get("payload")?;
    let payload = payload.ok_or_else(|| invalid("stopped_first_ack_resource"))?;
    if payload.is_empty() || format!("{:x}", Sha256::digest(&payload)) != actual.head.checksum {
        return Err(invalid("stopped_first_ack_checksum"));
    }
    drop(payload);
    if !exact_current_in(tx, lease, binding).await? {
        return Ok(None);
    }
    Ok(Some(actual))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_after_pending_does_not_create_body_or_birth_permission() {
        let proof =
            json!({"plans":[{"key":"bybit/linear/BTCUSDT","afterPending":null}],"bodies":[]});
        assert!(members(&proof, "owner", 1, 2).unwrap().is_empty());
    }
    #[test]
    fn duplicate_member_plan_is_not_first_match_success() {
        let plan = json!({"key":"bybit/linear/BTCUSDT","afterPending":null});
        let proof = json!({"plans":[plan.clone(),plan],"bodies":[]});
        assert!(members(&proof, "owner", 1, 2).is_err());
    }
}
