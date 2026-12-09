//! Unwired current-E referenced restore/muted pages. Strict Run::restore and
//! Run::new remain unchanged. A same-E observation is NEVER a stopped binding.
use super::*;

#[path = "referenced_cut.rs"]
pub mod cut_assessment;

#[cfg(test)]
#[path = "referenced_tests.rs"]
pub(in crate::adaptive) mod tests;

pub enum MutedAuthority<'a> {
    PaidPending(&'a live::WarmupLease),
    IncumbentWaiting(&'a ActiveAdaptiveSlot),
}
impl MutedAuthority<'_> {
    fn db(&self) -> store::ReferenceAuthority<'_> {
        match self {
            Self::PaidPending(lease) => store::ReferenceAuthority::Pending(lease),
            Self::IncumbentWaiting(slot) => store::ReferenceAuthority::Waiting(slot),
        }
    }
    fn check(&self, observation: &store::ReferencedResumeObservation) -> Result<(), Error> {
        let state::Scope::Adaptive {
            profile_id,
            generation_id,
        } = observation.identity().scope
        else {
            return Err(Error::Invalid("muted_authority_scope"));
        };
        let good = match self {
            Self::PaidPending(lease) => observation.paid_claim().is_some_and(|seen| {
                lease.owner_id == observation.identity().owner_id
                    && lease.slot_id == profile_id
                    && lease.generation_id == generation_id
                    && lease.config_revision == observation.control_revision()
                    && lease.algorithm_id == ALGORITHM
                    && lease.initialization == *observation.initialization()
                    && lease.worker == seen.worker
                    && lease.token == seen.token
                    && lease.attempt == seen.attempt
                    && lease.attempt_deadline_unix == seen.attempt_deadline_unix
                    && lease.lease_valid_until > std::time::Instant::now()
            }),
            Self::IncumbentWaiting(slot) => {
                observation.paid_claim().is_none()
                    && slot.owner_id == observation.identity().owner_id
                    && slot.slot_id == profile_id
                    && slot.generation_id == generation_id
                    && slot.config_revision == observation.control_revision()
                    && slot.live_initialization.as_ref() == Some(observation.initialization())
            }
        };
        if !good {
            return Err(Error::Invalid("muted_authority_binding"));
        }
        Ok(())
    }
}
pub struct ReferencedRun {
    run: Run,
    observation: store::ReferencedResumeObservation,
}
pub struct MutedPrepared {
    prepared: Prepared,
    observation: store::ReferencedResumeObservation,
}
/// No public constructor: only an ACKed COMMIT or exact current-E durable
/// successor reconciliation can mint this. It never advances the supervisor.
pub struct CommittedMutedPage {
    progress: store::Progress,
    disposition: Disposition,
}
impl CommittedMutedPage {
    pub(super) fn from_durable_successor(
        progress: store::Progress,
        disposition: Disposition,
    ) -> Self {
        Self {
            progress,
            disposition,
        }
    }
    pub fn progress(&self) -> &store::Progress {
        &self.progress
    }
    pub fn disposition(&self) -> &Disposition {
        &self.disposition
    }
}
/// Real restored science/source observation, not a page/ACK/Ready DB write.
pub struct RestoredReadiness {
    observation: store::ReferencedResumeObservation,
    disposition: Disposition,
}
impl RestoredReadiness {
    pub fn observation(&self) -> &store::ReferencedResumeObservation {
        &self.observation
    }
    pub fn disposition(&self) -> &Disposition {
        &self.disposition
    }
}
fn restore_referenced_body(
    profile: Profile,
    instrument: carrier::Instrument,
    observation: &store::ReferencedResumeObservation,
    saved: state::StoredState,
    expected_role: state::Role,
) -> Result<Run, Error> {
    observation.verify_body(&saved)?;
    let initialization = profile.initialization()?;
    let k = format!(
        "{}/{}/{}",
        instrument.exchange, instrument.category, instrument.symbol
    );
    if observation.role() != expected_role
        || profile.slot.config_revision != observation.control_revision()
        || initialization != *observation.initialization()
        || saved.identity.owner_id != profile.slot.owner_id
        || saved.identity.instrument_key != k
        || saved.identity.scope
            != (state::Scope::Adaptive {
                profile_id: profile.slot.slot_id,
                generation_id: profile.slot.generation_id,
            })
        || saved.identity.params != profile.params
        || saved.identity.algorithm_version != VERSION
        || !profile.instruments.iter().any(|row| key(row) == k)
        || saved.identity.codec_limits
            != serde_json::to_value(setups_indicators::ResistanceLimits::default())
                .map_err(|_| Error::Invalid("codec_limits_json"))?
    {
        return Err(Error::Invalid("referenced_restore_binding"));
    }
    // Full authoritative codec, original immutable consumer/source/bootstrap.
    // Never call consumer_id(current_revision,current_anchor) in this path.
    // Non-default limits fail explicitly: existing replay uses Default too.
    let detector = ResistanceShortDetector::from_checkpoint(
        &saved.payload,
        &saved.identity.detector,
        profile.params.clone(),
        saved.identity.bootstrap,
        Default::default(),
    )?;
    if detector.next_open_at() != saved.head.next_open_unix {
        return Err(Error::Invalid("referenced_restore_cursor"));
    }
    let restored_readiness = detector
        .readiness_summary()?
        .map(
            |(score, divergence_gate)| setups_replay::ResistanceReplayReadiness {
                from_open_unix: detector.next_open_at() - 60,
                to_open_unix: detector.next_open_at(),
                score,
                divergence_gate,
            },
        );
    let progress = observation.progress().clone();
    drop(detector);
    let run = Run {
        cursor: saved.head.next_open_unix,
        profile,
        initialization,
        instrument,
        instrument_id: progress.instrument_id,
        identity: saved.identity.detector,
        bootstrap: saved.identity.bootstrap,
        checkpoint: saved.payload,
        read_token: md_token(&progress.read_token),
        previous: Some(progress),
        restored_readiness,
    };
    Ok(run)
}

/// Read-only scientific assessment for an ACTUAL current-E Active observation.
/// No Run escapes and no replay/write/ACK/Ready marker is performed. This is a
/// factual assessment, not renewed authority: caller retains its actual
/// post-observation and final locked role/epoch/head/source rechecks.
pub async fn assess_referenced_active<S: VerifiedSource>(
    profile: Profile,
    instrument: carrier::Instrument,
    observation: store::ReferencedResumeObservation,
    saved: state::StoredState,
    source: &S,
    cutoff: i64,
    cancel: Option<&CancelToken>,
) -> Result<RestoredReadiness, Error> {
    cancelled(cancel)?;
    if observation.paid_claim().is_some()
        || profile.slot.algorithm_id != ALGORITHM
        || profile.slot.direction != "short"
    {
        return Err(Error::Invalid("active_reference_authority"));
    }
    let run = restore_referenced_body(
        profile,
        instrument,
        &observation,
        saved,
        state::Role::Active,
    )?;
    let disposition = run.recover_disposition(source, cutoff, cancel).await?;
    Ok(RestoredReadiness {
        observation,
        disposition,
    })
}

impl ReferencedRun {
    pub fn restore_muted(
        profile: Profile,
        instrument: carrier::Instrument,
        authority: &MutedAuthority<'_>,
        observation: store::ReferencedResumeObservation,
        saved: state::StoredState,
    ) -> Result<Self, Error> {
        authority.check(&observation)?;
        let run = restore_referenced_body(
            profile,
            instrument,
            &observation,
            saved,
            state::Role::Pending,
        )?;
        Ok(Self { run, observation })
    }
    pub async fn assess_restored<S: VerifiedSource>(
        self,
        authority: &MutedAuthority<'_>,
        source: &S,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<RestoredReadiness, Error> {
        authority.check(&self.observation)?;
        let disposition = self.run.recover_disposition(source, cutoff, cancel).await?;
        Ok(RestoredReadiness {
            observation: self.observation,
            disposition,
        })
    }
    pub async fn prepare_muted<S: VerifiedSource>(
        mut self,
        authority: &MutedAuthority<'_>,
        source: &S,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<MutedPrepared, Error> {
        authority.check(&self.observation)?;
        let k = self
            .run
            .previous
            .as_ref()
            .ok_or(Error::Invalid("referenced_predecessor"))?
            .head
            .next_open_unix;
        // This is a local publication mask, not a persisted readiness change.
        // Replay still observes all raw signals, clusters and cooldown state.
        let instrument_key = format!(
            "{}/{}/{}",
            self.run.instrument.exchange, self.run.instrument.category, self.run.instrument.symbol
        );
        self.run
            .profile
            .slot
            .live_readiness
            .retain(|row| row.instrument_key != instrument_key);
        let prepared = self.run.prepare(source, cutoff, cancel).await?;
        if prepared.to <= k {
            return Err(Error::Invalid("muted_requires_real_progress"));
        }
        if !prepared.events.is_empty() || prepared.publication_floor.is_some() {
            return Err(Error::Invalid("muted_publication_leak"));
        }
        Ok(MutedPrepared {
            prepared,
            observation: self.observation,
        })
    }
}
impl MutedPrepared {
    pub fn cursor(&self) -> i64 {
        self.prepared.to
    }
    pub fn disposition(&self) -> &Disposition {
        &self.prepared.disposition
    }
    pub async fn revalidate<S: VerifiedSource>(
        &self,
        authority: &MutedAuthority<'_>,
        source: &S,
        cancel: Option<&CancelToken>,
    ) -> Result<SourceProof, Error> {
        authority.check(&self.observation)?;
        self.prepared.revalidate(source, cancel).await
    }
    pub async fn persist_in(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        authority: &MutedAuthority<'_>,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<store::Progress>, Error> {
        authority.check(&self.observation)?;
        if self.prepared.run.previous.as_ref() != Some(self.observation.progress())
            || self.prepared.state.identity() != self.observation.identity()
            || self.prepared.to <= self.observation.progress().head.next_open_unix
            || !self.prepared.events.is_empty()
        {
            return Err(Error::Invalid("muted_stage_binding"));
        }
        let token = self.prepared.proof_token(proof, cancel)?;
        Ok(store::epoch_muted::save_epoch_muted_in(
            tx,
            &authority.db(),
            &self.observation,
            &self.prepared.state,
            token,
            Default::default(),
        )
        .await?)
    }
    pub async fn commit(
        &self,
        pool: &PgPool,
        authority: &MutedAuthority<'_>,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<CommittedMutedPage>, Error> {
        let mut tx = pool.begin().await?;
        let Some(progress) = self.persist_in(&mut tx, authority, proof, cancel).await? else {
            return Ok(None);
        };
        tx.commit().await?;
        Ok(Some(CommittedMutedPage {
            progress,
            disposition: self.prepared.disposition.clone(),
        }))
    }
    pub async fn reconcile(
        &self,
        pool: &PgPool,
        authority: &MutedAuthority<'_>,
        proof: &SourceProof,
    ) -> Result<Option<CommittedMutedPage>, Error> {
        let token = self.prepared.proof_token(proof, None)?;
        let mut tx = pool.begin().await?;
        let progress = store::epoch_muted::reconcile_epoch_muted_in(
            &mut tx,
            &authority.db(),
            &self.observation,
            &self.prepared.state,
            &token,
        )
        .await?;
        tx.commit().await?;
        Ok(progress.map(|progress| CommittedMutedPage {
            progress,
            disposition: self.prepared.disposition.clone(),
        }))
    }
}
