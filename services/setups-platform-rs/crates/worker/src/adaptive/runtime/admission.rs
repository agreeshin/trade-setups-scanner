//! One ephemeral candidate union, one existing rotor and one paid Warmup lane.
//! Native rows never enter LiveProfile or scalar-history plan construction.
use super::*;
use setups_db::continuous::live::resistance::PendingSlotProjection;
use setups_domain::parameter_metadata::{AdaptiveLivePath, algorithm_registration};

pub(super) enum PendingCandidate {
    Legacy(live::PendingAdaptiveSlot),
    Native(PendingSlotProjection),
}
impl PendingCandidate {
    fn profile(&self) -> &ActiveAdaptiveSlot {
        match self {
            Self::Legacy(candidate) => &candidate.profile,
            Self::Native(candidate) => &candidate.profile.slot,
        }
    }
    pub(super) fn claim_metadata(&self) -> live::PendingAdaptiveSlot {
        match self {
            Self::Legacy(candidate) => candidate.clone(),
            Self::Native(candidate) => live::PendingAdaptiveSlot {
                profile: candidate.profile.slot.clone(),
                expected_active_generation_id: candidate.expected_active_generation_id,
                warmup_status: candidate.warmup_status.clone(),
                readiness_frontier: candidate.readiness_frontier,
            },
        }
    }
}
pub(super) fn pending_candidates(
    legacy: Vec<live::PendingAdaptiveSlot>,
    native: Vec<PendingSlotProjection>,
) -> Result<Vec<PendingCandidate>, WorkerError> {
    // Same limits as the two owning DB projections; no second roster cache.
    if legacy.len() > 256 || native.len() > 512 {
        return Err(invalid("shared pending candidate budget"));
    }
    // Unknown legacy IDs reach the per-slot claim gate, which skips them without
    // blocking the roster. A typed native projection must have a known owner.
    let path = |id: &str| algorithm_registration(id).map(|entry| entry.adaptive);
    if legacy.iter().any(|candidate| {
        !matches!(
            path(&candidate.profile.algorithm_id),
            Some(AdaptiveLivePath::Numeric) | None
        )
    }) || native.iter().any(|candidate| {
        !matches!(
            path(&candidate.profile.slot.algorithm_id),
            Some(AdaptiveLivePath::Native)
        )
    }) {
        return Err(invalid("pending candidate family projection"));
    }
    let mut candidates: Vec<_> = legacy
        .into_iter()
        .map(PendingCandidate::Legacy)
        .chain(native.into_iter().map(PendingCandidate::Native))
        .collect();
    // Both projections are for the same owner. Slot identity is global across
    // families; preserving one order lets next_pending rotate across BOTH.
    candidates.sort_by_key(|candidate| {
        (
            candidate.profile().slot_id,
            candidate.profile().generation_id,
        )
    });
    if candidates
        .windows(2)
        .any(|pair| pair[0].profile().slot_id == pair[1].profile().slot_id)
    {
        return Err(invalid("duplicate pending slot identity"));
    }
    Ok(candidates)
}
pub(super) fn candidate_index(cursor: usize, offset: usize, count: usize) -> usize {
    (cursor % count + offset) % count
}
impl AdaptiveLiveRuntime {
    pub(super) async fn native_pending_candidates(
        pool: &PgPool,
    ) -> Result<Vec<PendingSlotProjection>, WorkerError> {
        let cohort = live::resistance::slot_projections(pool, continuous::ADMIN_OWNER)
            .await
            .map_err(|error| shared_control("native_pending_projection", error))?;
        // The extra projection is needed only for a free admission lane, not
        // on each owned page. Incumbent snapshots are not retained here.
        Ok(cohort.pending)
    }
    pub(super) async fn adopt_new_native_claim(
        &mut self,
        pool: &PgPool,
        candidate: PendingSlotProjection,
        lease: &live::WarmupLease,
        stopped: &AtomicBool,
    ) -> Result<(), WorkerError> {
        if stopped.load(Ordering::SeqCst) {
            live::release_pending_warmup(pool, lease)
                .await
                .map_err(|error| shared_control("native_unadopted_release", error))?;
            return Ok(());
        }
        match self
            .adopt_native_pending_claim(pool, candidate, lease)
            .await
        {
            Ok(true) => {
                if stopped.load(Ordering::SeqCst) {
                    self.shutdown_warmup(pool).await?;
                } else {
                    let mut fields = live::warmup_diagnostic_fields(lease);
                    fields["stage"] = "native_claim_adoption".into();
                    fields["outcome"] = "adopted".into();
                    lifecycle::emit(Level::Info, "adaptive_warmup_plan_finished", fields);
                }
                Ok(())
            }
            Ok(false) => {
                // Replacement/Stop may have fenced the grant during adoption.
                // Refund only if the existing release API proves it current.
                let released = live::release_pending_warmup(pool, lease)
                    .await
                    .map_err(|error| shared_control("native_unadopted_release", error))?;
                let mut fields = live::warmup_diagnostic_fields(lease);
                fields["stage"] = "native_claim_adoption".into();
                fields["outcome"] = if released {
                    "released_and_refunded"
                } else {
                    "fenced_or_expired"
                }
                .into();
                lifecycle::emit(Level::Info, "adaptive_warmup_plan_finished", fields);
                Ok(())
            }
            Err(error) => {
                // An installed owner is cleaned up by the common tick boundary.
                if self.warmup.is_some() {
                    return Err(error);
                }
                let retryable = matches!(error, WorkerError::WarmupControl(_) | WorkerError::Db(_));
                let report = live::report_warmup_failure(
                    pool,
                    lease,
                    &json!({"code":"native_claim_adoption_failed",
                    "message":error.to_string().chars().take(240).collect::<String>()}),
                    retryable,
                )
                .await;
                // Fenced reporting is idempotent if Supervisor::start already
                // settled the same grant; never claim or reset another attempt.
                let mut fields = live::warmup_diagnostic_fields(lease);
                fields["stage"] = "native_claim_adoption".into();
                let (error, fields) = diagnostics::failure_report(error, &report, fields);
                lifecycle::emit(Level::Error, "adaptive_warmup_failure_report", fields);
                Err(error)
            }
        }
    }
}

#[cfg(test)]
#[path = "admission/tests.rs"]
mod tests;
