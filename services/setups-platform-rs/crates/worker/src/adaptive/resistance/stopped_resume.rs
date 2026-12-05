//! First stopped member continuation only. Custody binding is distinct from a
//! same-E observation. Every restore and write obtains real query-time proof.
use super::referenced::CommittedMutedPage;
use super::stopped_source::{self, SourceProtection, StoppedSourceProofs};
use super::*;
use setups_db::continuous::live::resistance::stopped_binding::{self, StoppedMemberBinding};
use setups_mdclient::MarketDataClient;

#[cfg(test)]
#[path = "stopped_resume_tests.rs"]
pub(in crate::adaptive) mod tests;

pub struct StoppedRun {
    run: Run,
    binding: StoppedMemberBinding,
    _restoration_proofs: StoppedSourceProofs,
}
pub struct FirstStoppedPage {
    prepared: Prepared,
    binding: StoppedMemberBinding,
    _restoration_proofs: StoppedSourceProofs,
}
fn claim(lease: &live::WarmupLease, binding: &StoppedMemberBinding) -> Result<(), Error> {
    let seen = binding.paid_claim();
    if lease.algorithm_id != ALGORITHM
        || lease.owner_id != seen.owner_id
        || lease.slot_id != seen.slot_id
        || lease.generation_id != seen.generation_id
        || lease.config_revision != seen.config_revision
        || lease.worker != seen.worker
        || lease.token != seen.token
        || lease.attempt != seen.attempt
        || lease.attempt_deadline_unix != seen.attempt_deadline_unix
        || lease.initialization != seen.initialization
        || lease.lease_valid_until <= std::time::Instant::now()
    {
        return Err(Error::Invalid("stopped_current_paid_claim"));
    }
    Ok(())
}
impl StoppedRun {
    pub async fn restore(
        pool: &PgPool,
        client: &MarketDataClient,
        profile: Profile,
        instrument: carrier::Instrument,
        lease: &live::WarmupLease,
        binding: StoppedMemberBinding,
        cutoff: i64,
        source_budget: Duration,
        cancel: Option<&CancelToken>,
    ) -> Result<Self, Error> {
        claim(lease, &binding)?;
        cancelled(cancel)?;
        let initialization = profile.initialization()?;
        let k = format!(
            "{}/{}/{}",
            instrument.exchange, instrument.category, instrument.symbol
        );
        if profile.slot.owner_id != lease.owner_id
            || profile.slot.slot_id != lease.slot_id
            || profile.slot.generation_id != lease.generation_id
            || profile.slot.config_revision != lease.config_revision
            || initialization != lease.initialization
            || binding.identity().instrument_key != k
            || binding.identity().params != profile.params
            || binding.identity().scope
                != (state::Scope::Adaptive {
                    profile_id: lease.slot_id,
                    generation_id: lease.generation_id,
                })
            || !profile.instruments.iter().any(|entry| key(entry) == k)
            || cutoff < initialization.anchor_close_unix
        {
            return Err(Error::Invalid("stopped_restore_context"));
        }
        // Actual original consumed prefix, never manifest's old observed token
        // as current permission, never previous:null/new source capture.
        let (observations, guards) = Box::pin(stopped_source::verify_for_stopped_seal(
            pool,
            client,
            vec![binding.source_requirement()],
            cutoff,
            SourceProtection::ExistingPrivateSourceProof,
            source_budget,
            cancel,
        ))
        .await?;
        claim(lease, &binding)?;
        if observations.len() != 1 || observations[0].state_id != binding.progress().head.id {
            return Err(Error::Invalid("stopped_restore_source_scope"));
        }
        let saved = state::load_head(pool, &binding.progress().head).await?;
        binding.verify_body(&saved)?;
        let detector = ResistanceShortDetector::from_checkpoint(
            &saved.payload,
            &saved.identity.detector,
            profile.params.clone(),
            saved.identity.bootstrap,
            Default::default(),
        )?;
        if detector.next_open_at() != saved.head.next_open_unix {
            return Err(Error::Invalid("stopped_restore_codec_cursor"));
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
        drop(detector);
        let previous = binding.progress().clone();
        // Real returned current token may cover newly appended, UNCONSUMED
        // minutes up to the new anchor. Use it only as runtime query baseline;
        // immutable birth snapshot and durable previous Progress stay unchanged.
        let read_token = md_token(&observations[0].read_token);
        let run = Run {
            cursor: saved.head.next_open_unix,
            profile,
            initialization,
            instrument,
            instrument_id: previous.instrument_id,
            identity: saved.identity.detector,
            bootstrap: saved.identity.bootstrap,
            checkpoint: saved.payload,
            previous: Some(previous),
            read_token,
            restored_readiness,
        };
        Ok(Self {
            run,
            binding,
            _restoration_proofs: guards,
        })
    }
    pub async fn prepare_muted(
        mut self,
        lease: &live::WarmupLease,
        client: &MarketDataClient,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<FirstStoppedPage, Error> {
        claim(lease, &self.binding)?;
        let k = self.binding.identity().instrument_key.clone();
        self.run
            .profile
            .slot
            .live_readiness
            .retain(|entry| entry.instrument_key != k);
        let source = source::MarketSource {
            client,
            instrument_id: self.binding.progress().instrument_id,
        };
        let prepared = Box::pin(self.run.prepare(&source, cutoff, cancel)).await?;
        if prepared.to <= self.binding.progress().head.next_open_unix
            || prepared.state.identity() != self.binding.identity()
            || !prepared.events.is_empty()
            || prepared.publication_floor.is_some()
        {
            return Err(Error::Invalid("stopped_requires_real_muted_successor"));
        }
        Ok(FirstStoppedPage {
            prepared,
            binding: self.binding,
            _restoration_proofs: self._restoration_proofs,
        })
    }
}
impl FirstStoppedPage {
    pub fn cursor(&self) -> i64 {
        self.prepared.to
    }
    pub fn disposition(&self) -> &Disposition {
        &self.prepared.disposition
    }
    pub async fn revalidate(
        &self,
        lease: &live::WarmupLease,
        client: &MarketDataClient,
        cancel: Option<&CancelToken>,
    ) -> Result<SourceProof, Error> {
        claim(lease, &self.binding)?;
        let source = source::MarketSource {
            client,
            instrument_id: self.binding.progress().instrument_id,
        };
        self.prepared.revalidate(&source, cancel).await
    }
    pub async fn persist_in(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        lease: &live::WarmupLease,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<store::Progress>, Error> {
        claim(lease, &self.binding)?;
        if self.prepared.run.previous.as_ref() != Some(self.binding.progress())
            || self.prepared.state.identity() != self.binding.identity()
            || self.prepared.to <= self.binding.progress().head.next_open_unix
            || !self.prepared.events.is_empty()
        {
            return Err(Error::Invalid("stopped_first_stage"));
        }
        let read_token = self.prepared.proof_token(proof, cancel)?;
        Ok(stopped_binding::save_first_stopped_muted_in(
            tx,
            lease,
            &self.binding,
            &self.prepared.state,
            read_token,
            Default::default(),
        )
        .await?)
    }
    pub async fn commit(
        &self,
        pool: &PgPool,
        lease: &live::WarmupLease,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<CommittedMutedPage>, Error> {
        let mut tx = pool.begin().await?;
        let Some(progress) = self.persist_in(&mut tx, lease, proof, cancel).await? else {
            return Ok(None);
        };
        cancelled(cancel)?;
        tx.commit().await?;
        Ok(Some(CommittedMutedPage::from_durable_successor(
            progress,
            self.prepared.disposition.clone(),
        )))
    }
    pub async fn reconcile(
        &self,
        pool: &PgPool,
        lease: &live::WarmupLease,
        proof: &SourceProof,
    ) -> Result<Option<CommittedMutedPage>, Error> {
        let token = self.prepared.proof_token(proof, None)?;
        let mut tx = pool.begin().await?;
        let actual = stopped_binding::reconcile_first_stopped_in(
            &mut tx,
            lease,
            &self.binding,
            &self.prepared.state,
            &token,
        )
        .await?;
        tx.commit().await?;
        Ok(actual.map(|progress| {
            CommittedMutedPage::from_durable_successor(progress, self.prepared.disposition.clone())
        }))
    }
}
