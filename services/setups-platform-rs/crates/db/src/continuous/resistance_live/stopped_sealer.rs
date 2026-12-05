//! Dormant DB boundary. No worker/registry entry point is wired here.
//! External source authenticity belongs to the REQUIRED trusted worker guard
//! callback, not these SQL facts. Never implement that callback as a token echo.
use super::*;
use crate::continuous::profiles::native_activation::{
    NativeActivationEpoch,
    stopped_predecessor::{self as capacity, BodyRef, TargetInput, UnsealedCapacityPlan},
};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

#[derive(Debug, Clone, Copy)]
pub struct SealStorageLimits {
    pub max_manifests: i64,
    pub max_proof_bytes: i64,
    pub max_generation_dependencies: i64,
    pub max_transaction_ms: u64,
    pub state: state::Limits,
}
impl SealStorageLimits {
    fn validate(&self) -> Result<(), DbError> {
        if self.max_manifests <= 0
            || self.max_proof_bytes <= 0
            || self.max_generation_dependencies <= 0
            || self.max_transaction_ms == 0
            || self.state.max_states <= 0
            || self.state.max_payload_bytes <= 0
        {
            return Err(invalid("stopped_storage_limits"));
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Generation {
    id: i64,
    spec: Value,
    params: ResistanceShortParams,
    format: String,
    gate: bool,
    readiness: Vec<Value>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Checkpoint {
    instrument_key: String,
    generation_id: i64,
    state: Value,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Reference {
    instrument_key: String,
    role: String,
    state_id: i64,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Pin {
    state_id: i64,
    source_generation_id: i64,
    first_epoch_revision: i64,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Body {
    head: Head,
    identity: Identity,
    retired: bool,
    generation_key: String,
}
impl Body {
    fn generation(&self, profile: i64) -> Result<i64, DbError> {
        match self.identity.scope {
            Scope::Adaptive {
                profile_id,
                generation_id,
            } if profile_id == profile && generation_id > 0 => Ok(generation_id),
            _ => Err(invalid("stopped_body_scope")),
        }
    }
    fn reference(&self, profile: i64) -> Result<BodyRef, DbError> {
        Ok(BodyRef {
            generation_id: self.generation(profile)?,
            head: self.head.clone(),
        })
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Snapshot {
    version: u16,
    owner: String,
    profile: i64,
    revision: i64,
    epoch: NativeActivationEpoch,
    target: i64,
    dormant: Option<i64>,
    initialization: live::LiveInitialization,
    worker: String,
    token: i64,
    attempt: i32,
    deadline: i64,
    current: Vec<Checkpoint>,
    archived: Vec<Checkpoint>,
    references: Vec<Reference>,
    pins: Vec<Pin>,
    bodies: Vec<Body>,
    generations: Vec<Generation>,
}
/// A requirement, not evidence. Caller must verify this exact captured source,
/// instrument id and prefix [canonical_start, head.next_open_unix), using its
/// existing private MD proof API. No new source capture or source replacement.
#[derive(Clone, Serialize)]
pub struct SourceRequirement {
    pub state_id: i64,
    pub identity: Identity,
    pub progress: Progress,
}
#[derive(Serialize)]
pub struct SourceObservation {
    pub state_id: i64,
    pub read_token: ReadToken,
}
/// DB-minted bounded inventory; private fields, no deserializer or constructor.
pub struct PreparedStoppedInventory {
    snapshot: Snapshot,
    sources: Vec<SourceRequirement>,
    plans: BTreeMap<String, UnsealedCapacityPlan>,
    keys: BTreeSet<String>,
}
/// Only obtained by consuming preparation through the REQUIRED guard callback.
/// This type is not an independent DB attestation of the external MD service.
pub struct SourceGuardedStoppedInventory<G> {
    prepared: PreparedStoppedInventory,
    proof: Value,
    hash: String,
    _source_guard: G,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoppedSealReceipt {
    pub owner: String,
    pub profile: i64,
    pub epoch: i64,
    pub manifest_hash: String,
}
pub enum SealOutcome {
    Committed(StoppedSealReceipt),
    Replayed(StoppedSealReceipt),
    Stale,
}

fn canonical(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let sorted: BTreeMap<_, _> = object.iter().collect();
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
pub(super) fn hash(value: &Value) -> Result<String, DbError> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&canonical(value)).map_err(crate::json_error)?)
    ))
}
fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, DbError> {
    serde_json::from_value(value).map_err(crate::json_error)
}
// Every caller query yields count/bytes/rows. Large values stay server-side;
// an exceeded count or shared snapshot budget never produces a truncated seal.
async fn bounded<'q>(
    tx: &mut Transaction<'_, Postgres>,
    query: sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments>,
    max: usize,
    budget: &mut usize,
) -> Result<Value, DbError> {
    let row = query.fetch_one(&mut **tx).await?;
    let count: i64 = row.try_get("count")?;
    let bytes: i64 = row.try_get("bytes")?;
    if count < 0 || count > max as i64 || bytes < 0 || bytes > *budget as i64 {
        return Err(invalid("stopped_inventory_resource_limit"));
    }
    *budget -= bytes as usize;
    row.try_get::<Option<Value>, _>("rows")?
        .ok_or_else(|| invalid("stopped_inventory_wire_limit"))
}
async fn snapshot_in(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
    epoch: i64,
) -> Result<Option<Snapshot>, DbError> {
    if !pending_current_in(tx, fence).await? {
        return Ok(None);
    }
    state::lock(tx).await.map_err(storage)?;
    let row=sqlx::query("select p.native_activation,s.active_generation_id from adaptive_profiles p join continuous_slots s on s.id=p.id where p.id=$1 and p.owner_id=$2 and p.algorithm_id='resistance_short' and p.desired_running and p.control_revision=$3 and p.accepted_generation_id=$4 for share of p,s")
        .bind(fence.slot_id).bind(&fence.owner_id).bind(fence.config_revision).bind(fence.generation_id).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let raw: Option<Value> = row.try_get("native_activation")?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    if serde_json::to_vec(&raw).map_err(crate::json_error)?.len() > 2048 {
        return Err(invalid("stopped_epoch_resource_limit"));
    }
    let actual: NativeActivationEpoch = decode(raw)?;
    actual.validate(fence.config_revision).map_err(invalid)?;
    if actual.epoch_revision != epoch {
        return Ok(None);
    }
    let dormant: Option<i64> = row.try_get("active_generation_id")?;
    let lane = format!("adaptive:{}", fence.slot_id);
    let mut budget = capacity::MAX_PROOF_BYTES / 2;
    let current=decode(bounded(tx,sqlx::query("with r as(select jsonb_build_object('instrument_key',instrument_key,'generation_id',generation_id,'state',state) v from adaptive_live_checkpoints where slot_id=$1 order by instrument_key limit 1001),a as(select count(*) count,coalesce(sum(octet_length(v::text)),0)::bigint bytes,coalesce(jsonb_agg(v),'[]'::jsonb) rows from r) select count,bytes,case when bytes<=$2 then rows end rows from a")
        .bind(fence.slot_id).bind(budget as i64),1000,&mut budget).await?)?;
    let archived=decode(bounded(tx,sqlx::query("with r as(select jsonb_build_object('instrument_key',instrument_key,'generation_id',generation_id,'state',state) v from adaptive_profile_stopped_checkpoints where profile_id=$1 order by instrument_key limit 1001),a as(select count(*) count,coalesce(sum(octet_length(v::text)),0)::bigint bytes,coalesce(jsonb_agg(v),'[]'::jsonb) rows from r) select count,bytes,case when bytes<=$2 then rows end rows from a")
        .bind(fence.slot_id).bind(budget as i64),1000,&mut budget).await?)?;
    let references=decode(bounded(tx,sqlx::query("with r as(select jsonb_build_object('instrument_key',instrument_key,'role',role,'state_id',state_id) v from resistance_live_references where owner_id=$1 and lane_key=$2 order by instrument_key,role limit 8001),a as(select count(*) count,coalesce(sum(octet_length(v::text)),0)::bigint bytes,coalesce(jsonb_agg(v),'[]'::jsonb) rows from r) select count,bytes,case when bytes<=$3 then rows end rows from a")
        .bind(&fence.owner_id).bind(&lane).bind(budget as i64),8000,&mut budget).await?)?;
    let pins=decode(bounded(tx,sqlx::query("with r as(select jsonb_build_object('state_id',state_id,'source_generation_id',source_generation_id,'first_epoch_revision',first_epoch_revision) v from native_stopped_body_pins where owner_id=$1 and profile_id=$2 order by state_id limit 8193),a as(select count(*) count,coalesce(sum(octet_length(v::text)),0)::bigint bytes,coalesce(jsonb_agg(v),'[]'::jsonb) rows from r) select count,bytes,case when bytes<=$3 then rows end rows from a")
        .bind(&fence.owner_id).bind(fence.slot_id).bind(budget as i64),8192,&mut budget).await?)?;
    let bodies:Vec<Body>=decode(bounded(tx,sqlx::query("with r as(select jsonb_build_object('head',jsonb_build_object('id',s.id,'identityHash',s.identity_hash,'sequence',s.sequence,'nextOpenUnix',s.next_open_unix,'checksum',s.checksum),'identity',s.identity,'retired',s.retired,'generation_key',s.generation_key) v from resistance_live_states s where s.owner_id=$1 and s.lane_key=$2 and (s.generation_key=$3 or exists(select 1 from resistance_live_references r where r.state_id=s.id) or exists(select 1 from native_stopped_body_pins p where p.state_id=s.id) or exists(select 1 from adaptive_live_checkpoints c where c.slot_id=$4 and (c.state#>>'{native,head,id}')::bigint=s.id) or exists(select 1 from adaptive_profile_stopped_checkpoints c where c.profile_id=$4 and (c.state#>>'{native,head,id}')::bigint=s.id)) order by s.id limit 8193),a as(select count(*) count,coalesce(sum(octet_length(v::text)),0)::bigint bytes,coalesce(jsonb_agg(v),'[]'::jsonb) rows from r) select count,bytes,case when bytes<=$5 then rows end rows from a")
        .bind(&fence.owner_id).bind(&lane).bind(format!("adaptive:{}",fence.generation_id)).bind(fence.slot_id).bind(budget as i64),8192,&mut budget).await?)?;
    let mut ids = BTreeSet::from([fence.generation_id]);
    if let Some(id) = dormant {
        ids.insert(id);
    }
    let current: Vec<Checkpoint> = current;
    let archived: Vec<Checkpoint> = archived;
    for checkpoint in current.iter().chain(archived.iter()) {
        ids.insert(checkpoint.generation_id);
    }
    for body in &bodies {
        ids.insert(body.generation(fence.slot_id)?);
    }
    let generations=decode(bounded(tx,sqlx::query("with g as materialized(select id,spec,result,live_readiness from continuous_generations where id=any($1) and owner_id=$2 and slot_id=$3 and algorithm_id='resistance_short' and accepted and status='completed' and result->>'format'='resistance-continuous-v1' and result#>'{analytics,gatePassed}'='true'::jsonb order by id limit 8195),a as(select count(*) count,coalesce(sum(coalesce(octet_length((spec->'instruments')::text),0)::bigint+coalesce(octet_length((result#>'{analytics,origin,params}')::text),0)::bigint+octet_length(live_readiness::text)::bigint+256),0)::bigint bytes from g) select count,bytes,case when bytes<=$4 then(select coalesce(jsonb_agg(jsonb_build_object('id',id,'spec',jsonb_build_object('instruments',spec->'instruments'),'params',result#>'{analytics,origin,params}','format',result->>'format','gate',result#>'{analytics,gatePassed}','readiness',live_readiness) order by id),'[]'::jsonb) from g) end rows from a")
        .bind(ids.iter().copied().collect::<Vec<_>>()).bind(&fence.owner_id).bind(fence.slot_id).bind(budget as i64),8194,&mut budget).await?)?;
    let generations: Vec<Generation> = generations;
    if generations
        .iter()
        .map(|generation| generation.id)
        .collect::<BTreeSet<_>>()
        != ids
    {
        return Err(invalid("stopped_missing_generation_provenance"));
    }
    Ok(Some(Snapshot {
        version: 1,
        owner: fence.owner_id.clone(),
        profile: fence.slot_id,
        revision: fence.config_revision,
        epoch: actual,
        target: fence.generation_id,
        dormant,
        initialization: fence.initialization.clone(),
        worker: fence.worker.clone(),
        token: fence.token,
        attempt: fence.attempt,
        deadline: fence.attempt_deadline_unix,
        current,
        archived,
        references,
        pins,
        bodies,
        generations,
    }))
}

fn prepare(snapshot: Snapshot) -> Result<PreparedStoppedInventory, DbError> {
    let mut keys = BTreeSet::new();
    let mut scopes = BTreeMap::new();
    for generation in &snapshot.generations {
        if generation.format != "resistance-continuous-v1"
            || !generation.gate
            || generation.readiness.len() > 1000
        {
            return Err(invalid("stopped_native_snapshot"));
        }
        generation
            .params
            .validate()
            .map_err(|_| invalid("stopped_native_params"))?;
        let scope = live::scope_keys(&generation.spec)?;
        keys.extend(scope.iter().cloned());
        scopes.insert(generation.id, scope);
    }
    for checkpoint in snapshot.current.iter().chain(snapshot.archived.iter()) {
        if !scopes
            .get(&checkpoint.generation_id)
            .is_some_and(|scope| scope.contains(&checkpoint.instrument_key))
        {
            return Err(invalid("stopped_checkpoint_scope"));
        }
        let p = Progress::from_checkpoint(&checkpoint.state, checkpoint.generation_id)?;
        let body = snapshot
            .bodies
            .iter()
            .find(|body| {
                body.head.id == p.head.id
                    && body.head.identity_hash == p.head.identity_hash
                    && body.identity.instrument_key == checkpoint.instrument_key
                    && body.generation(snapshot.profile).ok() == Some(checkpoint.generation_id)
            })
            .ok_or_else(|| invalid("stopped_checkpoint_body_identity"))?;
        if p.head.sequence > body.head.sequence
            || p.head.next_open_unix > body.head.next_open_unix
            || p.head.sequence == body.head.sequence && p.head != body.head
        {
            return Err(invalid("stopped_checkpoint_ahead_or_conflicting"));
        }
        validate_read_token(&body.identity, &p.read_token)?;
    }
    if keys.is_empty() || keys.len() > capacity::MAX_KEYS {
        return Err(invalid("stopped_full_scope_limit"));
    }
    let mut sources = Vec::new();
    for body in &snapshot.bodies {
        let generation = body.generation(snapshot.profile)?;
        let source = &body.identity.detector.source;
        if body.identity.owner_id != snapshot.owner
            || body.generation_key != format!("adaptive:{generation}")
            || state::identity_hash(&body.identity).map_err(storage)? != body.head.identity_hash
            || !scopes
                .get(&generation)
                .is_some_and(|scope| scope.contains(&body.identity.instrument_key))
            || snapshot
                .generations
                .iter()
                .find(|row| row.id == generation)
                .is_none_or(|row| row.params != body.identity.params)
            || body.identity.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
            || source.source != "canonical-1m"
            || source.canonical_start < 0
            || source.canonical_start % 60 != 0
            || body.head.next_open_unix < source.canonical_start
            || body.identity.bootstrap
                != (setups_detector::ResistanceBootstrap::CausalWarmup {
                    emission_floor: source.canonical_start,
                })
        {
            return Err(invalid("stopped_body_identity_source"));
        }
        let parts: Vec<_> = body.identity.instrument_key.split('/').collect();
        if parts.len() != 3 || source.venue != parts[0] || source.instrument != parts[2] {
            return Err(invalid("stopped_body_source_key"));
        }
        if body.retired {
            continue;
        }
        let generation = snapshot
            .generations
            .iter()
            .find(|row| row.id == generation)
            .ok_or_else(|| invalid("stopped_generation"))?;
        let mut candidates = Vec::new();
        if let Some(p) = progress(&generation.readiness, &body.identity.instrument_key)? {
            candidates.push(p);
        }
        for checkpoint in snapshot
            .current
            .iter()
            .chain(snapshot.archived.iter())
            .filter(|row| {
                row.generation_id == generation.id
                    && row.instrument_key == body.identity.instrument_key
            })
        {
            candidates.push(Progress::from_checkpoint(&checkpoint.state, generation.id)?);
        }
        let matching: BTreeMap<String, Progress> = candidates
            .into_iter()
            .filter(|p| p.head == body.head)
            .map(|p| Ok((serde_json::to_string(&p).map_err(crate::json_error)?, p)))
            .collect::<Result<_, DbError>>()?;
        if matching.len() != 1 {
            return Err(invalid("stopped_unaccounted_or_ambiguous_read_token"));
        }
        let p = matching
            .into_values()
            .next()
            .ok_or_else(|| invalid("stopped_read_token"))?;
        validate_read_token(&body.identity, &p.read_token)?;
        sources.push(SourceRequirement {
            state_id: body.head.id,
            identity: body.identity.clone(),
            progress: p,
        });
    }
    let body_for = |id: i64| {
        snapshot
            .bodies
            .iter()
            .find(|body| body.head.id == id && !body.retired)
            .ok_or_else(|| invalid("stopped_live_reference_body"))
    };
    let mut roles = BTreeMap::new();
    let mut state_roles = BTreeSet::new();
    for reference in &snapshot.references {
        let body = body_for(reference.state_id)?;
        if reference.instrument_key != body.identity.instrument_key
            || !matches!(reference.role.as_str(), "active" | "pending")
            || roles
                .insert(
                    (reference.instrument_key.clone(), reference.role.clone()),
                    body.reference(snapshot.profile)?,
                )
                .is_some()
            || !state_roles.insert(reference.state_id)
        {
            return Err(invalid("stopped_reference_inventory"));
        }
    }
    for pin in &snapshot.pins {
        if body_for(pin.state_id)?.generation(snapshot.profile)? != pin.source_generation_id {
            return Err(invalid("stopped_retention_source"));
        }
    }
    let mut plans = BTreeMap::new();
    for key in scopes
        .get(&snapshot.target)
        .ok_or_else(|| invalid("stopped_target_scope"))?
    {
        let target_rows: Vec<_> = snapshot
            .bodies
            .iter()
            .filter(|body| {
                body.identity.instrument_key == *key
                    && body.generation(snapshot.profile).ok() == Some(snapshot.target)
            })
            .collect();
        if target_rows.len() > 1 || target_rows.iter().any(|body| body.retired) {
            return Err(invalid("stopped_conflicting_target_history"));
        }
        let retained: Vec<_> = snapshot
            .pins
            .iter()
            .filter_map(|pin| {
                snapshot.bodies.iter().find(|body| {
                    body.head.id == pin.state_id
                        && body.identity.instrument_key == *key
                        && pin.source_generation_id == snapshot.target
                })
            })
            .collect();
        if retained.len() > 1 {
            return Err(invalid("stopped_ambiguous_retained_target"));
        }
        if target_rows.iter().any(|body| {
            !state_roles.contains(&body.head.id)
                && !snapshot.pins.iter().any(|pin| pin.state_id == body.head.id)
        }) {
            return Err(invalid("stopped_orphan_target_not_birth"));
        }
        let plan = capacity::plan_key_capacity(
            snapshot.target,
            roles.get(&(key.clone(), "active".into())).cloned(),
            roles.get(&(key.clone(), "pending".into())).cloned(),
            retained
                .first()
                .map(|body| body.reference(snapshot.profile))
                .transpose()?,
        )
        .map_err(invalid)?;
        plans.insert(key.clone(), plan);
    }
    Ok(PreparedStoppedInventory {
        snapshot,
        sources,
        plans,
        keys,
    })
}

/// Short controller/storage snapshot, then bounded one-at-a-time full SHA body
/// loads outside SQL locks. Worker must later run authoritative codec restore.
pub async fn prepare_stopped_inventory(
    pool: &PgPool,
    fence: &WarmupLease,
    epoch: i64,
) -> Result<Option<PreparedStoppedInventory>, DbError> {
    let mut tx = pool.begin().await?;
    let snapshot = snapshot_in(&mut tx, fence, epoch).await?;
    tx.commit().await?;
    let Some(snapshot) = snapshot else {
        return Ok(None);
    };
    let prepared = prepare(snapshot)?;
    for body in prepared.snapshot.bodies.iter().filter(|body| !body.retired) {
        let saved = state::load_head(pool, &body.head).await.map_err(storage)?;
        if saved.identity != body.identity {
            return Err(invalid("stopped_body_load_binding"));
        }
        drop(saved);
    }
    Ok(Some(prepared))
}
impl PreparedStoppedInventory {
    pub fn source_requirements(&self) -> &[SourceRequirement] {
        &self.sources
    }
    /// REQUIRED callback must consume the worker's existing private source proof
    /// for every requirement. This module cannot authenticate an MD token. The
    /// worker adapter is deliberately absent; never replace it with an echo.
    pub async fn revalidate_with<F, Fut, G>(
        self,
        guard: F,
    ) -> Result<SourceGuardedStoppedInventory<G>, DbError>
    where
        F: FnOnce(Vec<SourceRequirement>) -> Fut,
        Fut: Future<Output = Result<(Vec<SourceObservation>, G), DbError>>,
    {
        // G must be the worker's real bounded private source-proof guard, not
        // unit/boolean/a fabricated token vector. Retain it through SQL COMMIT.
        let (mut observations, source_guard) = guard(self.sources.clone()).await?;
        if observations.len() != self.sources.len() {
            return Err(invalid("stopped_source_guard_scope"));
        }
        let mut seen = BTreeSet::new();
        for observed in &observations {
            let source = self
                .sources
                .iter()
                .find(|source| source.state_id == observed.state_id)
                .ok_or_else(|| invalid("stopped_source_guard_member"))?;
            if !seen.insert(observed.state_id) {
                return Err(invalid("stopped_source_guard_duplicate"));
            }
            validate_read_token(&source.identity, &observed.read_token)?;
            if observed.read_token.epoch != source.progress.read_token.epoch
                || observed
                    .read_token
                    .revision
                    .parse::<i64>()
                    .map_err(|_| invalid("stopped_source_revision"))?
                    < source
                        .progress
                        .read_token
                        .revision
                        .parse::<i64>()
                        .map_err(|_| invalid("stopped_old_source_revision"))?
            {
                return Err(invalid("stopped_source_guard_regression"));
            }
        }
        observations.sort_by_key(|row| row.state_id);
        // Flatten the snapshot so body metadata is stored once. Serialized
        // scientific checkpoint payloads are never embedded in the proof.
        let plan_rows:Vec<_>=self.plans.iter().map(|(key,plan)|json!({"key":key,"expectedActive":plan.expected_active.as_ref().map(|body|&body.head),"expectedPending":plan.expected_pending.as_ref().map(|body|&body.head),"pin":plan.pin_before_detach_pending.as_ref().map(|body|&body.head),"moveActive":plan.move_active_to_pending,"afterActive":plan.after_active.as_ref().map(|body|&body.head),"afterPending":plan.after_pending.as_ref().map(|body|&body.head),"strictBirthCheckRequired":matches!(plan.target,TargetInput::StrictBirthVerificationRequired)})).collect();
        let mut proof = serde_json::to_value(&self.snapshot).map_err(crate::json_error)?;
        proof["keys"] = json!(self.keys);
        proof["plans"] = json!(plan_rows);
        proof["sources"] = json!(observations);
        if serde_json::to_vec(&proof).map_err(crate::json_error)?.len()
            > capacity::MAX_PROOF_BYTES / 2
        {
            return Err(invalid("stopped_proof_resource_limit"));
        }
        let digest = hash(&proof)?;
        Ok(SourceGuardedStoppedInventory {
            prepared: self,
            proof,
            hash: digest,
            _source_guard: source_guard,
        })
    }
}

impl<G> SourceGuardedStoppedInventory<G> {
    pub fn expected_receipt(&self) -> StoppedSealReceipt {
        StoppedSealReceipt {
            owner: self.prepared.snapshot.owner.clone(),
            profile: self.prepared.snapshot.profile,
            epoch: self.prepared.snapshot.epoch.epoch_revision,
            manifest_hash: self.hash.clone(),
        }
    }
}
async fn receipt_in(
    tx: &mut Transaction<'_, Postgres>,
    expected: &StoppedSealReceipt,
) -> Result<Option<StoppedSealReceipt>, DbError> {
    let actual:Option<String>=sqlx::query_scalar("select manifest_hash from native_stopped_predecessors where owner_id=$1 and profile_id=$2 and epoch_revision=$3")
        .bind(&expected.owner).bind(expected.profile).bind(expected.epoch).fetch_optional(&mut **tx).await?;
    match actual {
        None => Ok(None),
        Some(hash) if hash == expected.manifest_hash => Ok(Some(expected.clone())),
        Some(_) => Err(invalid("stopped_epoch_receipt_conflict")),
    }
}
/// Factual lost-reply outcome, including after lease expiry. No fresh authority,
/// resume binding, progress ACK or permission is returned from this lookup.
pub async fn reconcile_stopped_seal(
    pool: &PgPool,
    expected: &StoppedSealReceipt,
) -> Result<Option<StoppedSealReceipt>, DbError> {
    let mut tx = pool.begin().await?;
    let result = receipt_in(&mut tx, expected).await?;
    tx.commit().await?;
    Ok(result)
}
/// Cold-restart discovery is factual too; it cannot resurrect an old claim.
pub async fn stopped_seal_receipt(
    pool: &PgPool,
    owner: &str,
    profile: i64,
    epoch: i64,
) -> Result<Option<StoppedSealReceipt>, DbError> {
    let hash:Option<String>=sqlx::query_scalar("select manifest_hash from native_stopped_predecessors where owner_id=$1 and profile_id=$2 and epoch_revision=$3")
        .bind(owner).bind(profile).bind(epoch).fetch_optional(pool).await?;
    Ok(hash.map(|manifest_hash| StoppedSealReceipt {
        owner: owner.into(),
        profile,
        epoch,
        manifest_hash,
    }))
}
fn within_time(started: std::time::Instant, limits: SealStorageLimits) -> Result<(), DbError> {
    if started.elapsed().as_millis() > u128::from(limits.max_transaction_ms) {
        return Err(invalid("stopped_transaction_budget"));
    }
    Ok(())
}
pub async fn seal_stopped_inventory<G>(
    pool: &PgPool,
    fence: &WarmupLease,
    guarded: &SourceGuardedStoppedInventory<G>,
    limits: SealStorageLimits,
) -> Result<SealOutcome, DbError> {
    limits.validate()?;
    let started = std::time::Instant::now();
    let expected = guarded.expected_receipt();
    if fence.owner_id != expected.owner || fence.slot_id != expected.profile {
        return Err(invalid("stopped_seal_request_owner"));
    }
    let mut tx = pool.begin().await?;
    live::control_timeouts(&mut tx).await?;
    if let Some(receipt) = receipt_in(&mut tx, &expected).await? {
        tx.commit().await?;
        return Ok(SealOutcome::Replayed(receipt));
    }
    let Some(current) = snapshot_in(&mut tx, fence, expected.epoch).await? else {
        return Ok(SealOutcome::Stale);
    };
    if current != guarded.prepared.snapshot {
        return Ok(SealOutcome::Stale);
    }
    // Recheck after the serialized storage lock too: concurrent same-E commits
    // are receipt replays, not duplicate mutation attempts.
    if let Some(receipt) = receipt_in(&mut tx, &expected).await? {
        tx.commit().await?;
        return Ok(SealOutcome::Replayed(receipt));
    }
    let sources: BTreeSet<i64> = current
        .generations
        .iter()
        .map(|generation| generation.id)
        .collect();
    let new_pins: BTreeSet<i64> = guarded
        .prepared
        .plans
        .values()
        .filter_map(|plan| {
            plan.pin_before_detach_pending
                .as_ref()
                .map(|body| body.head.id)
        })
        .filter(|id| !current.pins.iter().any(|pin| pin.state_id == *id))
        .collect();
    let row=sqlx::query("select (select count(*) from native_stopped_predecessors) manifests,(select coalesce(sum(octet_length(proof::text)),0)::bigint from native_stopped_predecessors) bytes,(select count(*) from native_stopped_generation_dependencies) dependencies,(select count(*) from native_stopped_body_pins) pins,(select count(*) from resistance_live_states) states,(select coalesce(sum(octet_length(payload)),0)::bigint from resistance_live_states) payload_bytes")
        .fetch_one(&mut *tx).await?;
    let added_bytes: i64 = sqlx::query_scalar("select octet_length($1::jsonb::text)::bigint")
        .bind(&guarded.proof)
        .fetch_one(&mut *tx)
        .await?;
    if row
        .try_get::<i64, _>("manifests")?
        .checked_add(1)
        .is_none_or(|value| value > limits.max_manifests)
        || row
            .try_get::<i64, _>("bytes")?
            .checked_add(added_bytes)
            .is_none_or(|value| value > limits.max_proof_bytes)
        || row
            .try_get::<i64, _>("dependencies")?
            .checked_add(sources.len() as i64)
            .is_none_or(|value| value > limits.max_generation_dependencies)
        || row
            .try_get::<i64, _>("pins")?
            .checked_add(new_pins.len() as i64)
            .is_none_or(|value| value > limits.state.max_states)
        || row.try_get::<i64, _>("states")? > limits.state.max_states
        || row.try_get::<i64, _>("payload_bytes")? > limits.state.max_payload_bytes
        || added_bytes > capacity::MAX_PROOF_BYTES as i64
    {
        return Err(invalid("stopped_storage_admission_limit"));
    }
    within_time(started, limits)?;
    sqlx::query("insert into native_stopped_predecessors(owner_id,profile_id,epoch_revision,authority_revision,target_generation_id,dormant_generation_id,manifest_hash,scope_count,body_count,proof) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)")
        .bind(&current.owner).bind(current.profile).bind(expected.epoch).bind(current.revision).bind(current.target).bind(current.dormant).bind(&expected.manifest_hash).bind(guarded.prepared.keys.len() as i32).bind(current.bodies.len() as i32).bind(&guarded.proof).execute(&mut *tx).await?;
    for generation in sources {
        within_time(started, limits)?;
        sqlx::query("insert into native_stopped_generation_dependencies(owner_id,profile_id,epoch_revision,generation_id) values($1,$2,$3,$4)")
        .bind(&current.owner).bind(current.profile).bind(expected.epoch).bind(generation).execute(&mut *tx).await?;
    }
    for plan in guarded.prepared.plans.values() {
        within_time(started, limits)?;
        if let Some(displaced) = &plan.pin_before_detach_pending {
            let body = current
                .bodies
                .iter()
                .find(|body| body.head == displaced.head)
                .ok_or_else(|| invalid("stopped_pin_body"))?;
            if new_pins.contains(&body.head.id) {
                sqlx::query("insert into native_stopped_body_pins(state_id,owner_id,profile_id,lane_key,instrument_key,first_epoch_revision,source_generation_id) values($1,$2,$3,$4,$5,$6,$7)")
                    .bind(body.head.id).bind(&current.owner).bind(current.profile).bind(format!("adaptive:{}",current.profile)).bind(&body.identity.instrument_key).bind(expected.epoch).bind(displaced.generation_id).execute(&mut *tx).await?;
            }
            if !state::set_reference_in(
                &mut tx,
                &body.identity,
                Role::Pending,
                Some(&body.head),
                None,
            )
            .await
            .map_err(storage)?
            {
                return Err(invalid("stopped_pending_detach_cas"));
            }
        }
        if plan.move_active_to_pending {
            let head = &plan
                .expected_active
                .as_ref()
                .ok_or_else(|| invalid("stopped_active_move"))?
                .head;
            let body = current
                .bodies
                .iter()
                .find(|body| body.head == *head)
                .ok_or_else(|| invalid("stopped_active_body"))?;
            if !state::set_reference_in(&mut tx, &body.identity, Role::Active, Some(head), None)
                .await
                .map_err(storage)?
            {
                return Err(invalid("stopped_active_detach_cas"));
            }
        }
        if plan.after_pending != plan.expected_pending {
            if let Some(after) = &plan.after_pending {
                let body = current
                    .bodies
                    .iter()
                    .find(|body| body.head == after.head)
                    .ok_or_else(|| invalid("stopped_pending_target"))?;
                if !state::set_reference_in(
                    &mut tx,
                    &body.identity,
                    Role::Pending,
                    None,
                    Some(&after.head),
                )
                .await
                .map_err(storage)?
                {
                    return Err(invalid("stopped_pending_attach_cas"));
                }
            }
        }
    }
    // Never mutate bytes/checkpoints/read tokens/epoch tags. Verify every role,
    // including non-target scope, before committing the one admission receipt.
    let mut wanted: BTreeMap<(String, String), i64> = current
        .references
        .iter()
        .map(|row| ((row.instrument_key.clone(), row.role.clone()), row.state_id))
        .collect();
    for (key, plan) in &guarded.prepared.plans {
        for (role, body) in [
            ("active", &plan.after_active),
            ("pending", &plan.after_pending),
        ] {
            let k = (key.clone(), role.into());
            if let Some(body) = body {
                wanted.insert(k, body.head.id);
            } else {
                wanted.remove(&k);
            }
        }
    }
    let rows=sqlx::query("select instrument_key,role,state_id from resistance_live_references where owner_id=$1 and lane_key=$2 order by instrument_key,role")
        .bind(&current.owner).bind(format!("adaptive:{}",current.profile)).fetch_all(&mut *tx).await?;
    if rows.len() != wanted.len()
        || rows.iter().any(|row| {
            wanted.get(&(
                row.get::<String, _>("instrument_key"),
                row.get::<String, _>("role"),
            )) != Some(&row.get::<i64, _>("state_id"))
        })
    {
        return Err(invalid("stopped_final_role_inventory"));
    }
    within_time(started, limits)?;
    if !pending_current_in(&mut tx, fence).await? {
        return Err(invalid("stopped_final_paid_fence"));
    }
    tx.commit().await?;
    Ok(SealOutcome::Committed(expected))
}

/// Only relinquishes a pin to an exact existing paid Pending reference. No
/// body is retired and immutable source-generation dependencies remain intact.
pub async fn transfer_stopped_pin_to_pending(
    pool: &PgPool,
    fence: &WarmupLease,
    epoch: i64,
    expected: &Head,
) -> Result<bool, DbError> {
    if epoch <= 0
        || expected.id <= 0
        || expected.sequence <= 0
        || expected.identity_hash.len() != 64
        || expected.checksum.len() != 64
    {
        return Err(invalid("stopped_pin_request"));
    }
    let mut tx = pool.begin().await?;
    if !pending_current_in(&mut tx, fence).await? {
        return Ok(false);
    }
    state::lock(&mut tx).await.map_err(storage)?;
    let identity = state::identity_for_head_in(&mut tx, expected)
        .await
        .map_err(storage)?;
    if identity.owner_id != fence.owner_id
        || identity.scope
            != (Scope::Adaptive {
                profile_id: fence.slot_id,
                generation_id: fence.generation_id,
            })
        || state::referenced_head(&mut tx, &identity, Role::Pending)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(expected)
    {
        return Ok(false);
    }
    let admitted:bool=sqlx::query_scalar("select exists(select 1 from adaptive_profiles p join native_stopped_predecessors m on m.profile_id=p.id and m.owner_id=p.owner_id and m.epoch_revision=$3 where p.id=$1 and p.owner_id=$2 and p.control_revision=$4 and p.accepted_generation_id=$5 and p.native_activation->>'epochRevision'=$3::text and m.target_generation_id=$5)")
        .bind(fence.slot_id).bind(&fence.owner_id).bind(epoch).bind(fence.config_revision).bind(fence.generation_id).fetch_one(&mut *tx).await?;
    if !admitted {
        return Ok(false);
    }
    let changed=sqlx::query("delete from native_stopped_body_pins where state_id=$1 and owner_id=$2 and profile_id=$3 and source_generation_id=$4 and instrument_key=$5")
        .bind(expected.id).bind(&fence.owner_id).bind(fence.slot_id).bind(fence.generation_id).bind(&identity.instrument_key).execute(&mut *tx).await?.rows_affected();
    if !pending_current_in(&mut tx, fence).await? {
        return Err(invalid("stopped_pin_final_fence"));
    }
    tx.commit().await?;
    Ok(changed == 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_proof_hash_is_order_independent_for_objects() {
        assert_eq!(
            hash(&json!({"b":{"z":2,"a":1},"a":0})).unwrap(),
            hash(&json!({"a":0,"b":{"a":1,"z":2}})).unwrap()
        );
    }
    #[test]
    fn admission_has_no_unlimited_default_budget() {
        let mut limits = SealStorageLimits {
            max_manifests: 1,
            max_proof_bytes: 1024,
            max_generation_dependencies: 1,
            max_transaction_ms: 1000,
            state: state::Limits::default(),
        };
        assert!(limits.validate().is_ok());
        limits.max_manifests = 0;
        assert!(limits.validate().is_err());
    }
}
