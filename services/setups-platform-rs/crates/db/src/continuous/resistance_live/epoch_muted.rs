//! Unwired SAME-CURRENT-EPOCH muted successors only. Stopped admission requires
//! a distinct DB-minted sealed-member binding; never synthesize an observation.
use super::*;

fn scope(observation: &ReferencedResumeObservation) -> Result<(&str, i64, i64), DbError> {
    match observation.identity().scope {
        Scope::Adaptive {
            profile_id,
            generation_id,
        } => Ok((&observation.identity().owner_id, profile_id, generation_id)),
        _ => Err(invalid("epoch_muted_scope")),
    }
}
async fn authority_in(
    tx: &mut Transaction<'_, Postgres>,
    authority: &ReferenceAuthority<'_>,
    observation: &ReferencedResumeObservation,
) -> Result<bool, DbError> {
    if !matches!(observation.role(), Role::Pending) {
        return Err(invalid("epoch_muted_pending_role"));
    }
    let (owner, profile, generation) = scope(observation)?;
    let paid = match authority {
        ReferenceAuthority::Pending(lease) => {
            let Some(seen) = observation.paid_claim() else {
                return Ok(false);
            };
            if lease.owner_id != owner
                || lease.slot_id != profile
                || lease.generation_id != generation
                || lease.config_revision != observation.control_revision()
                || lease.algorithm_id != "resistance_short"
                || lease.worker != seen.worker
                || lease.token != seen.token
                || lease.attempt != seen.attempt
                || lease.attempt_deadline_unix != seen.attempt_deadline_unix
                || lease.initialization != *observation.initialization()
                || !pending_current_in(tx, lease).await?
            {
                return Ok(false);
            }
            true
        }
        ReferenceAuthority::Waiting(slot) => {
            if observation.paid_claim().is_some()
                || slot.owner_id != owner
                || slot.slot_id != profile
                || slot.generation_id != generation
                || slot.config_revision != observation.control_revision()
                || slot.live_initialization.as_ref() != Some(observation.initialization())
                || !lock_active_in(tx, slot).await?
            {
                return Ok(false);
            }
            false
        }
        ReferenceAuthority::Active(_) => return Err(invalid("epoch_muted_ready_active_forbidden")),
    };
    let row=sqlx::query("select native_activation,accepted_generation_id from adaptive_profiles where id=$1 and owner_id=$2 and algorithm_id='resistance_short' and desired_running and control_revision=$3 for share")
        .bind(profile).bind(owner).bind(observation.control_revision()).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(false);
    };
    let epoch = crate::continuous::profiles::native_activation::decode(
        row.try_get("native_activation")?,
        observation.control_revision(),
    )?;
    Ok(epoch.as_ref() == Some(observation.epoch())
        && (!paid || row.try_get::<i64, _>("accepted_generation_id")? == generation))
}
fn marker(entry: &Value, epoch: i64) -> bool {
    observation::epoch_member(entry, Role::Pending, epoch)
}
pub(super) fn token(identity: &Identity, previous: &ReadToken, next: &ReadToken) -> Result<(), DbError> {
    validate_read_token(identity, previous)?;
    validate_read_token(identity, next)?;
    if next.epoch != previous.epoch
        || next
            .revision
            .parse::<i64>()
            .map_err(|_| invalid("epoch_muted_token"))?
            < previous
                .revision
                .parse::<i64>()
                .map_err(|_| invalid("epoch_muted_previous_token"))?
    {
        return Err(invalid("epoch_muted_source_regression"));
    }
    Ok(())
}
pub async fn save_epoch_muted_in(
    tx: &mut Transaction<'_, Postgres>,
    authority: &ReferenceAuthority<'_>,
    observation: &ReferencedResumeObservation,
    prepared: &state::PreparedState,
    read_token: ReadToken,
    limits: state::Limits,
) -> Result<Option<Progress>, DbError> {
    let previous = observation.progress();
    previous.validate()?;
    if prepared.identity() != observation.identity()
        || prepared.next_open_unix() <= previous.head.next_open_unix
    {
        return Err(invalid("epoch_muted_not_real_successor"));
    }
    token(prepared.identity(), &previous.read_token, &read_token)?;
    if !authority_in(tx, authority, observation).await? {
        return Ok(None);
    }
    let (owner, profile, generation) = scope(observation)?;
    if !observation::accepted_binding_in(
        tx,
        owner,
        profile,
        generation,
        &prepared.identity().instrument_key,
        prepared.identity(),
        previous,
    )
    .await?
    {
        return Ok(None);
    }
    let mut entries = metadata_in(tx, generation).await?;
    if progress(&entries, &prepared.identity().instrument_key)?.as_ref() != Some(previous) {
        return Ok(None);
    }
    let Some(entry) = entries
        .iter_mut()
        .find(|entry| entry["instrumentKey"] == prepared.identity().instrument_key)
    else {
        return Ok(None);
    };
    if !marker(entry, observation.epoch().epoch_revision)
        || entry["publicationFloorCloseUnix"].as_i64() != Some(observation.publication_floor())
        || state::referenced_head(tx, prepared.identity(), Role::Pending)
            .await
            .map_err(storage)?
            .as_ref()
            != Some(&previous.head)
        || state::identity_for_head_in(tx, &previous.head)
            .await
            .map_err(storage)?
            != *prepared.identity()
    {
        return Ok(None);
    }
    let Some(head) = state::compare_and_swap_in(tx, prepared, Some(&previous.head), limits)
        .await
        .map_err(storage)?
    else {
        return Ok(None);
    };
    if head.id != previous.head.id || head.identity_hash != previous.head.identity_hash {
        return Err(invalid("epoch_muted_identity_changed"));
    }
    if !state::set_reference_in(
        tx,
        prepared.identity(),
        Role::Pending,
        Some(&head),
        Some(&head),
    )
    .await
    .map_err(storage)?
    {
        return Err(invalid("epoch_muted_reference_cas"));
    }
    let next = Progress {
        version: 1,
        instrument_id: previous.instrument_id,
        head,
        read_token,
    };
    entry["nativeProgress"] = json!(next);
    entry["nativeProgressEpochRevision"] = json!(observation.epoch().epoch_revision);
    entry["status"] = "warming".into();
    // Actual Ready annotation/frontier transition remains separately owned.
    // A real page cannot carry an old scalar Ready witness into its new head.
    entry
        .as_object_mut()
        .ok_or_else(|| invalid("epoch_muted_entry"))?
        .remove("nativeActivationEpochRevision");
    let changed = sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(generation)
        .bind(json!(entries))
        .execute(&mut **tx)
        .await?
        .rows_affected();
    if changed != 1 {
        return Err(invalid("epoch_muted_metadata_cas"));
    }
    if !authority_in(tx, authority, observation).await? {
        return Err(invalid("epoch_muted_final_authority"));
    }
    Ok(Some(next))
}
/// Strong current-authority successor confirmation only, no guessed ACK from
/// cursor/marker/heartbeat. A predecessor or expired authority returns None.
pub async fn reconcile_epoch_muted_in(
    tx: &mut Transaction<'_, Postgres>,
    authority: &ReferenceAuthority<'_>,
    observation: &ReferencedResumeObservation,
    prepared: &state::PreparedState,
    read_token: &ReadToken,
) -> Result<Option<Progress>, DbError> {
    let previous = observation.progress();
    if prepared.identity() != observation.identity()
        || prepared.next_open_unix() <= previous.head.next_open_unix
    {
        return Err(invalid("epoch_muted_ack_preparation"));
    }
    token(prepared.identity(), &previous.read_token, read_token)?;
    if !authority_in(tx, authority, observation).await? {
        return Ok(None);
    }
    let (owner, profile, generation) = scope(observation)?;
    let entries = metadata_in(tx, generation).await?;
    if !observation::accepted_binding_in(
        tx,
        owner,
        profile,
        generation,
        &prepared.identity().instrument_key,
        prepared.identity(),
        previous,
    )
    .await?
    {
        return Ok(None);
    }
    let Some(actual) = progress(&entries, &prepared.identity().instrument_key)? else {
        return Ok(None);
    };
    let entry = entries
        .iter()
        .find(|entry| entry["instrumentKey"] == prepared.identity().instrument_key)
        .ok_or_else(|| invalid("epoch_muted_ack_entry"))?;
    if !marker(entry, observation.epoch().epoch_revision)
        || entry["status"] != "warming"
        || entry["publicationFloorCloseUnix"].as_i64() != Some(observation.publication_floor())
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
    let row=sqlx::query("select case when octet_length(payload)<=$2 then payload end payload from resistance_live_states where id=$1 and sequence=$3 and identity_hash=$4 and checksum=$5 and next_open_unix=$6 and not retired for share")
        .bind(actual.head.id).bind(state::MAX_CHECKPOINT_BYTES as i64).bind(actual.head.sequence).bind(&actual.head.identity_hash).bind(&actual.head.checksum).bind(actual.head.next_open_unix).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let bytes: Option<Vec<u8>> = row.try_get("payload")?;
    let bytes = bytes.ok_or_else(|| invalid("epoch_muted_ack_resource_limit"))?;
    if bytes.is_empty() || format!("{:x}", Sha256::digest(&bytes)) != actual.head.checksum {
        return Err(invalid("epoch_muted_ack_checksum"));
    }
    drop(bytes);
    if !authority_in(tx, authority, observation).await? {
        return Ok(None);
    }
    Ok(Some(actual))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn marker_never_defaults_or_accepts_old_epoch() {
        assert!(!marker(&json!({"nativeProgress":{}}), 3));
        assert!(!marker(
            &json!({"status":"warming","nativeProgressEpochRevision":2}),
            3
        ));
        assert!(marker(
            &json!({"status":"warming","nativeProgressEpochRevision":3}),
            3
        ));
        assert!(!marker(
            &json!({"status":"ready","nativeProgressEpochRevision":3}),
            3
        ));
        assert!(marker(
            &json!({"status":"ready","nativeProgressEpochRevision":3,"nativeActivationEpochRevision":3}),
            3
        ));
    }
}
