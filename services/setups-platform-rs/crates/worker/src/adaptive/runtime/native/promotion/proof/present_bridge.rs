//! Actual present-body assessment using existing native APIs, not a Verified
//! issuer or an immutable source guard. No writer/replay/ACK credit is invoked.
use crate::adaptive::resistance as engine;
use setups_db::continuous::outbox::resistance as carrier;
use setups_db::{
    continuous::{
        self, ActiveAdaptiveSlot,
        live::{self, resistance as store},
    },
    resistance_live as state,
};
use setups_mdclient::{TailReadGuardQuery, TailReadGuardStatus, TailReadToken};
use setups_replay::CancelToken;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::time::Duration;

pub(super) enum Authority<'a> {
    Candidate {
        lease: &'a live::WarmupLease,
        slot: &'a ActiveAdaptiveSlot,
    },
    OldReady(&'a ActiveAdaptiveSlot),
    OldWaiting(&'a ActiveAdaptiveSlot),
}
impl Authority<'_> {
    fn slot(&self) -> &ActiveAdaptiveSlot {
        match self {
            Self::Candidate { slot, .. } | Self::OldReady(slot) | Self::OldWaiting(slot) => slot,
        }
    }
    fn db(&self) -> store::ReferenceAuthority<'_> {
        match self {
            Self::Candidate { lease, .. } => store::ReferenceAuthority::Pending(lease),
            Self::OldReady(slot) => store::ReferenceAuthority::Active(slot),
            Self::OldWaiting(slot) => store::ReferenceAuthority::Waiting(slot),
        }
    }
    fn muted(&self) -> Option<engine::referenced::MutedAuthority<'_>> {
        match self {
            Self::Candidate { lease, .. } => {
                Some(engine::referenced::MutedAuthority::PaidPending(lease))
            }
            Self::OldWaiting(slot) => {
                Some(engine::referenced::MutedAuthority::IncumbentWaiting(slot))
            }
            Self::OldReady(_) => None,
        }
    }
}

pub(super) enum Unavailable {
    AbsenceUnproven,
    ObservationUnavailable,
    NeedsActualCutAssessment { cursor: i64, w: i64 },
}
pub(super) enum Outcome {
    Unavailable(Unavailable),
    Assessed(ObservedAtW),
}
pub(super) enum NativeAssessment {
    Referenced(engine::referenced::RestoredReadiness),
    StrictOld {
        observation: store::ReferencedResumeObservation,
        disposition: engine::Disposition,
    },
}
impl NativeAssessment {
    pub(super) fn observation(&self) -> &store::ReferencedResumeObservation {
        match self {
            Self::Referenced(value) => value.observation(),
            Self::StrictOld { observation, .. } => observation,
        }
    }
    pub(super) fn disposition(&self) -> &engine::Disposition {
        match self {
            Self::Referenced(value) => value.disposition(),
            Self::StrictOld { disposition, .. } => disposition,
        }
    }
}
/// A successful actual query at a point in time, not an immutable lease/guard.
pub(super) struct QueriedPrefix {
    pub(super) query: TailReadGuardQuery,
    pub(super) token: TailReadToken,
}
pub(super) struct ObservedAtW {
    pub(super) native: NativeAssessment,
    pub(super) projection_digest: [u8; 32],
    pub(super) prefix: QueriedPrefix,
    pub(super) w: i64,
}
fn invalid(code: &'static str) -> engine::Error {
    engine::Error::Invalid(code)
}
fn check(cancel: Option<&CancelToken>, current: &impl Fn() -> bool) -> Result<(), engine::Error> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        return Err(engine::Error::Cancelled);
    }
    if !current() {
        return Err(invalid("present_bridge_local_authority"));
    }
    Ok(())
}
fn digest(value: &serde_json::Value) -> Result<[u8; 32], engine::Error> {
    let bytes = serde_json::to_vec(value).map_err(|_| invalid("present_bridge_projection_json"))?;
    if bytes.len() > 16384 {
        return Err(engine::Error::ResourceLimit);
    }
    Ok(Sha256::digest(bytes).into())
}
async fn projection(
    pool: &PgPool,
    authority: &Authority<'_>,
    key: &str,
    progress: &store::Progress,
) -> Result<[u8; 32], engine::Error> {
    if matches!(authority, Authority::Candidate { .. }) {
        // The incumbent has its own union target and may keep moving. Do not
        // invalidate an independent candidate proof on an old checkpoint step.
        return digest(&progress.checkpoint(authority.slot().generation_id));
    }
    let checkpoint =
        continuous::get_adaptive_checkpoint(pool, authority.slot().slot_id, key).await?;
    match (authority, checkpoint) {
        (Authority::OldReady(slot), Some(actual))
            if actual.generation_id == slot.generation_id
                && actual.state == progress.checkpoint(slot.generation_id) =>
        {
            digest(&actual.state)
        }
        (Authority::OldWaiting(_), None) => digest(&serde_json::Value::Null),
        _ => Err(invalid("present_bridge_old_projection_changed")),
    }
}
fn same_observation(
    a: &store::ReferencedResumeObservation,
    b: &store::ReferencedResumeObservation,
) -> bool {
    let claims = match (a.paid_claim(), b.paid_claim()) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.owner_id == b.owner_id
                && a.algorithm_id == b.algorithm_id
                && a.slot_id == b.slot_id
                && a.generation_id == b.generation_id
                && a.config_revision == b.config_revision
                && a.worker == b.worker
                && a.token == b.token
                && a.attempt == b.attempt
                && a.attempt_deadline_unix == b.attempt_deadline_unix
                && a.initialization == b.initialization
        }
        _ => false,
    };
    claims
        && a.control_revision() == b.control_revision()
        && a.epoch() == b.epoch()
        && a.initialization() == b.initialization()
        && a.publication_floor() == b.publication_floor()
        && a.role() == b.role()
        && a.progress() == b.progress()
        && a.identity() == b.identity()
}

/// Own at most one body. Keep the caller's actual admission/unit alive until
/// return; no detached work. Revalidation calls this same real path again.
pub(super) async fn assess_present_one<S: engine::VerifiedSource>(
    pool: &PgPool,
    source: &S,
    authority: Authority<'_>,
    expected_epoch: i64,
    instrument: carrier::Instrument,
    w: i64,
    cancel: Option<&CancelToken>,
    current: impl Fn() -> bool,
) -> Result<Outcome, engine::Error> {
    check(cancel, &current)?;
    let slot = authority.slot();
    if slot.algorithm_id != "resistance_short" || expected_epoch <= 0 || w < 60 || w % 60 != 0 {
        return Err(invalid("present_bridge_route_cut"));
    }
    if let Authority::Candidate { lease, .. } = &authority {
        if lease.owner_id != slot.owner_id
            || lease.slot_id != slot.slot_id
            || lease.generation_id != slot.generation_id
            || lease.config_revision != slot.config_revision
            || slot.live_initialization.as_ref() != Some(&lease.initialization)
        {
            return Err(invalid("present_bridge_paid_profile"));
        }
    }
    let key = format!(
        "{}/{}/{}",
        instrument.exchange, instrument.category, instrument.symbol
    );
    let profile = engine::Profile::parse(slot.clone())?;
    let Some(progress) = store::load_progress(pool, slot.generation_id, &key).await? else {
        return Ok(Outcome::Unavailable(Unavailable::AbsenceUnproven));
    };
    check(cancel, &current)?;
    let Some(observation) =
        store::observe_referenced_resume(pool, authority.db(), expected_epoch, &key, &progress)
            .await?
    else {
        return Ok(Outcome::Unavailable(Unavailable::ObservationUnavailable));
    };
    check(cancel, &current)?;
    if observation.publication_floor() > w {
        return Err(invalid("present_bridge_cut_below_floor"));
    }
    if progress.head.next_open_unix > w {
        return Err(invalid("present_bridge_cut_behind_actual_head"));
    }
    if progress.head.next_open_unix < w {
        return Ok(Outcome::Unavailable(
            Unavailable::NeedsActualCutAssessment {
                cursor: progress.head.next_open_unix,
                w,
            },
        ));
    }
    let before = projection(pool, &authority, &key, &progress).await?;
    check(cancel, &current)?;
    let origin = observation.identity().detector.source.canonical_start;
    let query = TailReadGuardQuery {
        instrument_id: progress.instrument_id,
        from_unix: origin,
        to_unix: w,
        previous: Some(TailReadToken {
            epoch: progress.read_token.epoch.clone(),
            revision: progress.read_token.revision.clone(),
        }),
    };
    let saved = state::load_head(pool, &progress.head).await?;
    observation.verify_body(&saved)?;
    check(cancel, &current)?;
    let native = if let Some(muted) = authority.muted() {
        let run = engine::referenced::ReferencedRun::restore_muted(
            profile,
            instrument,
            &muted,
            observation,
            saved,
        )?;
        NativeAssessment::Referenced(run.assess_restored(&muted, source, w, cancel).await?)
    } else {
        NativeAssessment::Referenced(
            engine::referenced::assess_referenced_active(
                profile,
                instrument,
                observation,
                saved,
                source,
                w,
                cancel,
            )
            .await?,
        )
    };
    // Both native calls consumed/dropped their full checkpoint before this point.
    check(cancel, &current)?;
    let seen = tokio::time::timeout(Duration::from_secs(2), source.observe(&query, w))
        .await
        .map_err(|_| engine::Error::SourceTimeout)??;
    check(cancel, &current)?;
    if seen.instrument_id != progress.instrument_id || seen.earliest_open != Some(origin) {
        return Err(engine::Error::SourceChanged);
    }
    if seen.guard.status == TailReadGuardStatus::Unknown {
        return Err(engine::Error::SourceUnknown);
    }
    let token = query
        .validated_token(Some(&seen.guard))
        .ok_or(engine::Error::SourceChanged)?;
    if token.epoch.len() > 512 || token.revision.len() > 512 {
        return Err(engine::Error::ResourceLimit);
    }
    let Some(after) =
        store::observe_referenced_resume(pool, authority.db(), expected_epoch, &key, &progress)
            .await?
    else {
        return Err(invalid("present_bridge_post_observation_unavailable"));
    };
    check(cancel, &current)?;
    if !same_observation(native.observation(), &after)
        || projection(pool, &authority, &key, &progress).await? != before
    {
        return Err(invalid("present_bridge_post_binding_changed"));
    }
    check(cancel, &current)?;
    drop(after);
    Ok(Outcome::Assessed(ObservedAtW {
        native,
        projection_digest: before,
        prefix: QueriedPrefix { query, token },
        w,
    }))
}
