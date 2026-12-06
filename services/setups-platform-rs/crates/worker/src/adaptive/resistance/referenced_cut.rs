//! One actual present-member step, not a full-union/cut/absence certificate.
//! No loops/new controller. Caller retains its existing paid supervisor/fences.
use super::*;
use setups_mdclient::MarketDataClient;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutUnavailable {
    /// None is NOT scoped absence, catalog waiting, or proof of no data.
    CurrentBindingUnproven,
    HeadPastCut,
    /// Existing native cold replay targets its real initializer, not an
    /// invented smaller anchor. This branch cannot certify waiting at cut.
    CutBeforeInitializer,
    NoGenuineNativeProgress,
    StaleAfterAssessment,
}
pub enum CutStep {
    /// Actual native body/source assessment at EXACT durable requested cut.
    /// Still factual only; final epoch/head/role/source fences remain required.
    AtCut(RestoredReadiness),
    /// NOT durable, NOT waiting/Ready at W, NOT credit. Invoke real commit.
    Prepared(CutPage),
    Unavailable(CutUnavailable),
}
pub struct CutPage {
    prepared: MutedPrepared,
    cut: i64,
    write_proof: Option<SourceProof>,
}
impl CutPage {
    pub fn requested_cut(&self) -> i64 {
        self.cut
    }
    /// Native prepared cursor only; never use as a durable ACK or Ready proof.
    pub fn prepared_cursor(&self) -> i64 {
        self.prepared.cursor()
    }
    /// Fresh actual source proof just before the existing real muted writer.
    /// Keep this object on an error: reconcile retains the EXACT attempted
    /// proof/token rather than requerying and losing lost-reply evidence.
    pub async fn commit(
        &mut self,
        pool: &PgPool,
        authority: &MutedAuthority<'_>,
        client: &MarketDataClient,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<CommittedMutedPage>, Error> {
        if self.write_proof.is_some() {
            return Err(Error::Invalid("cut_reconcile_before_new_attempt"));
        }
        let source = MarketSource {
            client,
            instrument_id: self.prepared.observation.progress().instrument_id,
        };
        let proof = self.prepared.revalidate(authority, &source, cancel).await?;
        self.write_proof = Some(proof);
        self.prepared
            .commit(
                pool,
                authority,
                self.write_proof
                    .as_ref()
                    .ok_or(Error::Invalid("cut_write_proof"))?,
                cancel,
            )
            .await
    }
    pub async fn reconcile(
        &self,
        pool: &PgPool,
        authority: &MutedAuthority<'_>,
    ) -> Result<Option<CommittedMutedPage>, Error> {
        let proof = self
            .write_proof
            .as_ref()
            .ok_or(Error::Invalid("cut_no_write_attempt"))?;
        self.prepared.reconcile(pool, authority, proof).await
    }
}
fn same_fact(
    a: &store::ReferencedResumeObservation,
    b: &store::ReferencedResumeObservation,
) -> bool {
    let claim = match (a.paid_claim(), b.paid_claim()) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.owner_id == b.owner_id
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
    claim
        && a.control_revision() == b.control_revision()
        && a.epoch() == b.epoch()
        && a.initialization() == b.initialization()
        && a.publication_floor() == b.publication_floor()
        && a.role() == b.role()
        && a.progress() == b.progress()
        && a.identity() == b.identity()
}
/// Supported authority is deliberately existing MutedAuthority only. Active
/// ready keys are never routed through Waiting; absent keys cannot supply a
/// real expected Progress. Those branches require their separately owned proof.
pub async fn prepare_cut_step(
    pool: &PgPool,
    profile: Profile,
    instrument: carrier::Instrument,
    authority: &MutedAuthority<'_>,
    epoch: i64,
    expected: &store::Progress,
    client: &MarketDataClient,
    cut: i64,
    cancel: Option<&CancelToken>,
) -> Result<CutStep, Error> {
    cancelled(cancel)?;
    expected.validate()?;
    if epoch <= 0 || cut < 60 || cut % 60 != 0 {
        return Err(Error::Invalid("cut_request"));
    }
    let key = format!(
        "{}/{}/{}",
        instrument.exchange, instrument.category, instrument.symbol
    );
    let observed =
        store::observe_referenced_resume(pool, authority.db(), epoch, &key, expected).await?;
    let Some(observation) = observed else {
        return Ok(CutStep::Unavailable(CutUnavailable::CurrentBindingUnproven));
    };
    authority.check(&observation)?;
    if expected.head.next_open_unix > cut {
        return Ok(CutStep::Unavailable(CutUnavailable::HeadPastCut));
    }
    if cut < profile.initialization()?.anchor_close_unix {
        return Ok(CutStep::Unavailable(CutUnavailable::CutBeforeInitializer));
    }
    let source = MarketSource {
        client,
        instrument_id: observation.progress().instrument_id,
    };
    let saved = state::load_head(pool, &observation.progress().head).await?;
    let restored =
        ReferencedRun::restore_muted(profile, instrument, authority, observation, saved)?;
    if expected.head.next_open_unix == cut {
        let assessed = restored
            .assess_restored(authority, &source, cut, cancel)
            .await?;
        let post =
            store::observe_referenced_resume(pool, authority.db(), epoch, &key, expected).await?;
        cancelled(cancel)?;
        if !post
            .as_ref()
            .is_some_and(|post| same_fact(assessed.observation(), post))
        {
            return Ok(CutStep::Unavailable(CutUnavailable::StaleAfterAssessment));
        }
        return Ok(CutStep::AtCut(assessed));
    }
    let prepared = match restored
        .prepare_muted(authority, &source, cut, cancel)
        .await
    {
        Err(Error::Invalid("muted_requires_real_progress")) => {
            return Ok(CutStep::Unavailable(
                CutUnavailable::NoGenuineNativeProgress,
            ));
        }
        other => other?,
    };
    if prepared.cursor() <= expected.head.next_open_unix || prepared.cursor() > cut {
        return Err(Error::Invalid("cut_actual_page_bound"));
    }
    // Cold target may be the real anchor below W. Even a native Ready at that
    // intermediate target is NOT a through-W assessment. Commit and revisit.
    Ok(CutStep::Prepared(CutPage {
        prepared,
        cut,
        write_proof: None,
    }))
}
