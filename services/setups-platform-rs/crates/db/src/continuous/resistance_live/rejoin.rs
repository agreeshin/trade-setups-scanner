//! Atomic waiting-member join within one existing active native generation.
//! The trusted controller proves scientific Ready and revalidates the captured
//! MD source BEFORE staging. This writer cannot turn a cursor/heartbeat into
//! that evidence, does not fetch MD, and never writes historical setup/outbox.
use super::*;

/// Borrowed only for one writer/reconciliation operation. This is a typed DB
/// transition, NOT an independently verified scientific/source proof. A future
/// native engine stage constructor must require actual Ready + SourceProof.
pub struct RejoinStage<'a> {
    pub state: &'a state::PreparedState,
    pub expected_waiting: &'a LiveInstrumentReadiness,
    pub previous: Option<&'a Progress>,
    pub instrument_id: i64,
    pub read_token: &'a ReadToken,
    pub publication_floor_close_unix: i64,
}
impl RejoinStage<'_> {
    fn validate(&self) -> Result<(), DbError> {
        let expected = self.expected_waiting;
        if expected.status != "waiting"
            || expected.instrument_key != self.state.identity().instrument_key
            || !live::valid_instrument_key(&expected.instrument_key)
            || expected.publication_floor_close_unix < 0
            || expected.publication_floor_close_unix % 60 != 0
            || expected.reason.as_ref().is_some_and(|reason| {
                reason.is_empty() || reason.len() > 240 || reason.chars().any(char::is_control)
            })
            || self.publication_floor_close_unix < expected.publication_floor_close_unix
            || self.publication_floor_close_unix != self.state.next_open_unix()
            || !(1..=i64::from(i32::MAX)).contains(&self.instrument_id)
        {
            return Err(invalid("rejoin_stage_binding"));
        }
        validate_read_token(self.state.identity(), self.read_token)?;
        if let Some(previous) = self.previous {
            previous.validate()?;
            validate_read_token(self.state.identity(), &previous.read_token)?;
            if previous.instrument_id != self.instrument_id
                || previous.head.next_open_unix > self.publication_floor_close_unix
                || previous.read_token.epoch != self.read_token.epoch
                || previous
                    .read_token
                    .revision
                    .parse::<i64>()
                    .map_err(|_| invalid("rejoin_previous_token"))?
                    > self
                        .read_token
                        .revision
                        .parse::<i64>()
                        .map_err(|_| invalid("rejoin_token"))?
            {
                return Err(invalid("rejoin_predecessor_binding"));
            }
        }
        Ok(())
    }
}
fn readiness(entry: &Value) -> Result<LiveInstrumentReadiness, DbError> {
    serde_json::from_value(entry.clone()).map_err(crate::json_error)
}
async fn full_readiness_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
) -> Result<Vec<Value>, DbError> {
    let spec:Option<Value>=sqlx::query_scalar("select case when octet_length(spec::text)<=$2::bigint then spec end from continuous_generations where id=$1")
        .bind(slot.generation_id).bind(MAX_METADATA as i64).fetch_one(&mut **tx).await?;
    let spec = spec.ok_or_else(|| invalid("rejoin_spec_resource_limit"))?;
    let declared = live::scope_keys(&spec)?;
    let entries = metadata_in(tx, slot.generation_id).await?;
    let mut keys = std::collections::BTreeSet::new();
    for entry in &entries {
        let entry = readiness(entry)?;
        if !declared.contains(&entry.instrument_key)
            || !keys.insert(entry.instrument_key)
            || !matches!(entry.status.as_str(), "ready" | "waiting")
            || entry.publication_floor_close_unix < 0
            || entry.publication_floor_close_unix % 60 != 0
        {
            return Err(invalid("rejoin_full_scope_readiness"));
        }
    }
    if keys != declared {
        return Err(invalid("rejoin_full_scope_readiness"));
    }
    Ok(entries)
}
async fn projection_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
    key: &str,
) -> Result<Option<crate::continuous::AdaptiveCheckpoint>, DbError> {
    sqlx::query("select generation_id,state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2 for update")
        .bind(slot.slot_id).bind(key).fetch_optional(&mut **tx).await?
        .map(|row|Ok(crate::continuous::AdaptiveCheckpoint {generation_id:row.try_get("generation_id")?,state:row.try_get("state")?})).transpose()
}
async fn authorized_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
    stage: &RejoinStage<'_>,
) -> Result<bool, DbError> {
    live::control_timeouts(tx).await?;
    if !lock_active_in(tx, slot).await? {
        return Ok(false);
    }
    validate_identity(
        tx,
        &slot.owner_id,
        slot.slot_id,
        slot.generation_id,
        slot.config_revision,
        slot.live_initialization.as_ref().unwrap().anchor_close_unix,
        stage.state.identity(),
    )
    .await?;
    let watermark: Option<i64> =
        sqlx::query_scalar("select live_watermark from continuous_slots where id=$1")
            .bind(slot.slot_id)
            .fetch_one(&mut **tx)
            .await?;
    let watermark = watermark
        .filter(|value| *value >= 0 && value % 60 == 0)
        .ok_or_else(|| invalid("rejoin_active_watermark"))?;
    Ok(stage.publication_floor_close_unix >= watermark
        && stage.expected_waiting.publication_floor_close_unix
            >= slot.live_initialization.as_ref().unwrap().anchor_close_unix)
}
async fn waiting_predecessor_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
    stage: &RejoinStage<'_>,
    entries: &[Value],
) -> Result<bool, DbError> {
    let identity = stage.state.identity();
    let key = &identity.instrument_key;
    let Some(entry) = entries.iter().find(|entry| entry["instrumentKey"] == *key) else {
        return Ok(false);
    };
    if readiness(entry)? != *stage.expected_waiting
        || progress(entries, key)?.as_ref() != stage.previous
        || projection_in(tx, slot, key).await?.is_some()
        || state::referenced_head(tx, identity, Role::Active)
            .await
            .map_err(storage)?
            .is_some()
    {
        return Ok(false);
    }
    if let Some(previous) = stage.previous {
        if state::referenced_head(tx, identity, Role::Pending)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&previous.head)
            || state::identity_for_head_in(tx, &previous.head)
                .await
                .map_err(storage)?
                != *identity
        {
            return Ok(false);
        }
    } else {
        let exists:bool=sqlx::query_scalar("select exists(select 1 from resistance_live_states where owner_id=$1 and lane_key=$2 and instrument_key=$3 and identity=$4)")
            .bind(&slot.owner_id).bind(format!("adaptive:{}",slot.slot_id)).bind(key).bind(json!(identity))
            .fetch_one(&mut **tx).await?;
        if exists {
            return Ok(false);
        }
    }
    // Absence means no current-generation body is claimed. A newer candidate's
    // independent Pending reference may exist: the birth path never deletes it.
    Ok(true)
}
async fn rehash_in(tx: &mut Transaction<'_, Postgres>, head: &Head) -> Result<bool, DbError> {
    let row=sqlx::query("select case when octet_length(payload)<=$2::bigint then payload else null end payload from resistance_live_states where id=$1 and sequence=$3 and identity_hash=$4 and checksum=$5 and next_open_unix=$6 and not retired for share")
        .bind(head.id).bind(state::MAX_CHECKPOINT_BYTES as i64).bind(head.sequence).bind(&head.identity_hash)
        .bind(&head.checksum).bind(head.next_open_unix).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(false);
    };
    let payload: Option<Vec<u8>> = row.try_get("payload")?;
    let payload = payload.ok_or_else(|| invalid("rejoin_body_resource_limit"))?;
    if payload.is_empty() || format!("{:x}", Sha256::digest(&payload)) != head.checksum {
        return Err(invalid("rejoin_body_checksum"));
    }
    Ok(true)
}

/// Owns the entire transaction so a stale/cancelled transition rolls back any
/// already-staged CAS/reference writes. The final gate must check the caller's
/// finite work permit, Stop and continued validity of its verified source stage.
pub async fn join_waiting_guarded(
    pool: &PgPool,
    slot: &ActiveAdaptiveSlot,
    stage: &RejoinStage<'_>,
    limits: state::Limits,
    can_commit: impl Fn() -> bool,
) -> Result<Option<Progress>, DbError> {
    stage.validate()?;
    if !can_commit() {
        return Ok(None);
    }
    let mut tx = pool.begin().await?;
    if !authorized_in(&mut tx, slot, stage).await? {
        return Ok(None);
    }
    let mut entries = full_readiness_in(&mut tx, slot).await?;
    if !waiting_predecessor_in(&mut tx, slot, stage, &entries).await? || !can_commit() {
        return Ok(None);
    }
    let identity = stage.state.identity();
    let Some(head) = state::compare_and_swap_in(
        &mut tx,
        stage.state,
        stage.previous.map(|old| &old.head),
        limits,
    )
    .await
    .map_err(storage)?
    else {
        return Ok(None);
    };
    let transferred = if stage.previous.is_some() {
        state::promote_references_in(&mut tx, identity, None, &head)
            .await
            .map_err(storage)?
    } else {
        state::set_reference_in(&mut tx, identity, Role::Active, None, Some(&head))
            .await
            .map_err(storage)?
    };
    if !transferred {
        return Err(invalid("rejoin_reference_cas"));
    }
    let next = Progress {
        version: 1,
        instrument_id: stage.instrument_id,
        head,
        read_token: stage.read_token.clone(),
    };
    next.validate()?;
    let entry = entries
        .iter_mut()
        .find(|entry| entry["instrumentKey"] == identity.instrument_key)
        .unwrap();
    entry["status"] = "ready".into();
    entry["reason"] = Value::Null;
    entry["publicationFloorCloseUnix"] = stage.publication_floor_close_unix.into();
    entry["nativeProgress"] = json!(next);
    if serde_json::to_vec(&entries)
        .map_err(crate::json_error)?
        .len()
        > MAX_METADATA / 2
    {
        return Err(invalid("rejoin_metadata_resource_limit"));
    }
    let checkpoint = next.checkpoint(slot.generation_id);
    if serde_json::to_vec(&checkpoint)
        .map_err(crate::json_error)?
        .len()
        > 16384
    {
        return Err(invalid("rejoin_projection_resource_limit"));
    }
    sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state) values($1,$2,$3,$4)")
        .bind(slot.slot_id).bind(&identity.instrument_key).bind(slot.generation_id).bind(checkpoint).execute(&mut *tx).await?;
    sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(slot.generation_id)
        .bind(json!(entries))
        .execute(&mut *tx)
        .await?;
    if !can_commit() {
        return Ok(None);
    }
    tx.commit().await?;
    Ok(Some(next))
}

/// Lost/replayed join ACK is resolved under the same active authority. A
/// generation, cursor, matching metadata or unreferenced body alone is not ACK.
pub async fn reconcile_waiting_join(
    pool: &PgPool,
    slot: &ActiveAdaptiveSlot,
    stage: &RejoinStage<'_>,
) -> Result<state::Reconciliation, DbError> {
    use state::Reconciliation as Outcome;
    stage.validate()?;
    let mut tx = pool.begin().await?;
    if !authorized_in(&mut tx, slot, stage).await? {
        return Ok(Outcome::Changed);
    }
    let entries = full_readiness_in(&mut tx, slot).await?;
    if waiting_predecessor_in(&mut tx, slot, stage, &entries).await? {
        if let Some(previous) = stage.previous {
            if !rehash_in(&mut tx, &previous.head).await? {
                return Ok(Outcome::Changed);
            }
        }
        tx.commit().await?;
        return Ok(Outcome::Predecessor);
    }
    let identity = stage.state.identity();
    let key = &identity.instrument_key;
    let Some(entry) = entries.iter().find(|entry| entry["instrumentKey"] == *key) else {
        return Ok(Outcome::Changed);
    };
    if entry["status"] != "ready"
        || !entry["reason"].is_null()
        || entry["publicationFloorCloseUnix"].as_i64() != Some(stage.publication_floor_close_unix)
    {
        return Ok(Outcome::Changed);
    }
    let Some(actual) = progress(&entries, key)? else {
        return Ok(Outcome::Changed);
    };
    if Some(actual.head.sequence)
        != stage
            .previous
            .map_or(Some(1), |previous| previous.head.sequence.checked_add(1))
        || actual.head.next_open_unix != stage.publication_floor_close_unix
        || actual.head.checksum != format!("{:x}", Sha256::digest(stage.state.bytes()))
        || actual.instrument_id != stage.instrument_id
        || actual.read_token != *stage.read_token
        || stage.previous.is_some_and(|old| {
            old.head.id != actual.head.id || old.head.identity_hash != actual.head.identity_hash
        })
        || state::identity_for_head_in(&mut tx, &actual.head)
            .await
            .map_err(storage)?
            != *identity
        || state::referenced_head(&mut tx, identity, Role::Active)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&actual.head)
        || state::referenced_head(&mut tx, identity, Role::Pending)
            .await
            .map_err(storage)?
            .is_some_and(|head| head.id == actual.head.id)
        || projection_in(&mut tx, slot, key)
            .await?
            .as_ref()
            .is_none_or(|checkpoint| {
                checkpoint.generation_id != slot.generation_id
                    || checkpoint.state != actual.checkpoint(slot.generation_id)
            })
        || !rehash_in(&mut tx, &actual.head).await?
    {
        return Ok(Outcome::Changed);
    }
    tx.commit().await?;
    Ok(Outcome::Successor(actual.head))
}
