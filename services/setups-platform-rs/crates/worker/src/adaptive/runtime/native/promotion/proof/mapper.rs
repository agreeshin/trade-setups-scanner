//! Actual query-time native verifier. Never the locked final writer permission.
#[path = "mapper/hot_handoff.rs"]
pub(in crate::adaptive::runtime::native::promotion) mod hot_handoff;
use super::*;
use super::{absence_bridge as absent, present_bridge as present};
use crate::adaptive::resistance as engine;
use crate::adaptive::runtime::supervision;
use engine::VerifiedSource;
use setups_db::continuous::outbox::resistance::Instrument;
use setups_db::continuous::profiles::native_activation::NativeActivationEpoch;
use setups_db::{
    continuous::{
        ActiveAdaptiveSlot,
        live::{self, resistance as store},
    },
    resistance_live as state,
};
use setups_mdclient::{MarketDataClient, TailReadGuardQuery, TailReadGuardStatus, TailReadToken};
use setups_replay::CancelToken;
use sha2::{Digest as _, Sha256};
use sqlx::{PgPool, Row};
use std::time::Duration;

fn invalid(code: &'static str) -> engine::Error {
    engine::Error::Invalid(code)
}
fn hash(value: &serde_json::Value) -> Result<Digest, engine::Error> {
    let bytes = serde_json::to_vec(value).map_err(|_| invalid("mapper_binding_json"))?;
    if bytes.len() > 8 * 1024 * 1024 {
        return Err(engine::Error::ResourceLimit);
    }
    Ok(Sha256::digest(bytes).into())
}
pub(in crate::adaptive::runtime::native::promotion) struct Capture {
    lease: live::WarmupLease,
    old: ActiveAdaptiveSlot,
    candidate: ActiveAdaptiveSlot,
    old_keys: BTreeSet<String>,
    new_keys: BTreeSet<String>,
    epoch: i64,
    epoch_hash: Digest,
    binding: Binding,
}
async fn epoch_value(
    pool: &PgPool,
    lease: &live::WarmupLease,
    expected: i64,
) -> Result<serde_json::Value, engine::Error> {
    let row=sqlx::query("select case when octet_length(native_activation::text)<=2048 then native_activation end epoch from adaptive_profiles where id=$1 and owner_id=$2 and algorithm_id='resistance_short' and desired_running and control_revision=$3 and accepted_generation_id=$4")
        .bind(lease.slot_id).bind(&lease.owner_id).bind(lease.config_revision).bind(lease.generation_id).fetch_optional(pool).await?
        .ok_or(invalid("mapper_epoch_unavailable"))?;
    let raw = row
        .try_get::<Option<serde_json::Value>, _>("epoch")?
        .ok_or(invalid("mapper_epoch_missing_or_oversized"))?;
    let epoch: NativeActivationEpoch =
        serde_json::from_value(raw.clone()).map_err(|_| invalid("mapper_epoch_decode"))?;
    epoch
        .validate(lease.config_revision)
        .map_err(|_| invalid("mapper_epoch_binding"))?;
    if epoch.epoch_revision != expected {
        return Err(invalid("mapper_epoch_changed"));
    }
    Ok(raw)
}
fn keys(slot: &ActiveAdaptiveSlot) -> Result<BTreeSet<String>, engine::Error> {
    let parsed = engine::Profile::parse(slot.clone())?;
    scope(
        parsed
            .instruments
            .into_iter()
            .map(|i| format!("{}/{}/{}", i.exchange, i.category, i.symbol)),
    )
    .map_err(|_| engine::Error::ResourceLimit)
}
impl Capture {
    pub(in crate::adaptive::runtime::native::promotion) async fn load(
        pool: &PgPool,
        lease: live::WarmupLease,
        old_id: i64,
        epoch: i64,
        w: i64,
    ) -> Result<Self, engine::Error> {
        let f = lease.initialization.anchor_close_unix;
        if f < 60
            || !minute(f)
            || !minute(w)
            || w < f
            || epoch <= 0
            || !store::pending_lease_current(pool, &lease).await?
        {
            return Err(invalid("mapper_actual_paid_capture"));
        }
        let raw = epoch_value(pool, &lease, epoch).await?;
        let cohort = store::slot_projections(pool, &lease.owner_id).await?;
        let pending = cohort
            .pending
            .into_iter()
            .find(|p| {
                p.profile.slot.slot_id == lease.slot_id
                    && p.profile.slot.generation_id == lease.generation_id
            })
            .ok_or(invalid("mapper_pending_pointer"))?;
        let old = cohort
            .active
            .into_iter()
            .find(|p| p.slot.slot_id == lease.slot_id && p.slot.generation_id == old_id)
            .ok_or(invalid("mapper_old_pointer"))?
            .slot;
        let candidate = pending.profile.slot;
        if pending.expected_active_generation_id != Some(old_id)
            || old_id == lease.generation_id
            || old.config_revision != lease.config_revision
            || candidate.config_revision != lease.config_revision
            || old.live_initialization.is_none()
            || candidate.live_initialization.as_ref() != Some(&lease.initialization)
        {
            return Err(invalid("mapper_original_cohort_binding"));
        }
        let old_keys = keys(&old)?;
        let new_keys = keys(&candidate)?;
        if old_keys.is_empty() || new_keys.is_empty() {
            return Err(invalid("mapper_empty_hot_scope"));
        }
        let initializer = hash(&serde_json::json!([
            old.live_initialization,
            candidate.live_initialization
        ]))?;
        let scope = hash(
            &serde_json::json!({"v":1,"old":[old.generation_id,old.spec,old.result],
            "candidate":[candidate.generation_id,candidate.spec,candidate.result]}),
        )?;
        let authority = hash(
            &serde_json::json!({"v":1,"owner":lease.owner_id,"profile":lease.slot_id,
            "old":old_id,"candidate":lease.generation_id,"revision":lease.config_revision,
            "epoch":raw,"worker":lease.worker,"token":lease.token,"attempt":lease.attempt,
            "deadline":lease.attempt_deadline_unix}),
        )?;
        if raw != epoch_value(pool, &lease, epoch).await?
            || !store::pending_lease_current(pool, &lease).await?
        {
            return Err(invalid("mapper_capture_changed"));
        }
        Ok(Self {
            lease,
            old,
            candidate,
            old_keys,
            new_keys,
            epoch,
            epoch_hash: hash(&raw)?,
            binding: Binding {
                authority,
                initializer,
                scope,
                f,
                w,
            },
        })
    }
    pub(in crate::adaptive::runtime::native::promotion) fn accumulator(
        &self,
        bytes: usize,
    ) -> Result<Accumulator, Error> {
        Accumulator::new(
            self.binding,
            self.old_keys.iter().cloned(),
            self.new_keys.iter().cloned(),
            bytes,
        )
    }
    async fn current(&self, pool: &PgPool) -> Result<(), engine::Error> {
        // This method never renews authority or pays for another attempt.
        if !store::pending_lease_current(pool, &self.lease).await?
            || hash(&epoch_value(pool, &self.lease, self.epoch).await?)? != self.epoch_hash
        {
            return Err(invalid("mapper_actual_authority_changed"));
        }
        Ok(())
    }
    pub(in crate::adaptive::runtime::native::promotion) fn check_accumulator(&self, accumulator: &Accumulator) -> Result<(), Error> {
        accumulator.check_binding(self.binding)
    }
    async fn refresh(&self, pool: &PgPool) -> Result<Self, engine::Error> {
        let next = Self::load(
            pool,
            self.lease.clone(),
            self.old.generation_id,
            self.epoch,
            self.binding.w,
        )
        .await?;
        if next.binding != self.binding {
            return Err(invalid("mapper_scope_or_initializer_changed"));
        }
        Ok(next)
    }
}
#[derive(Debug)]
pub(in crate::adaptive::runtime::native::promotion) enum Failure {
    Native(engine::Error),
    Proof(Error),
    Missing(&'static str),
}
impl From<engine::Error> for Failure {
    fn from(e: engine::Error) -> Self {
        Self::Native(e)
    }
}
pub(in crate::adaptive::runtime::native::promotion) struct Mapper<'a, F: Fn() -> bool> {
    pub(in crate::adaptive::runtime::native::promotion) capture: Capture,
    pool: &'a PgPool,
    client: &'a MarketDataClient,
    cancel: Option<&'a CancelToken>,
    current: F,
    lease_owner: Option<supervision::Permit>,
    checked_round: Option<(u64, u64)>,
}
impl<'a, F: Fn() -> bool> Mapper<'a, F> {
    pub(in crate::adaptive::runtime::native::promotion) fn new(
        capture: Capture,
        pool: &'a PgPool,
        client: &'a MarketDataClient,
        cancel: Option<&'a CancelToken>,
        current: F,
    ) -> Self {
        Self {
            capture,
            pool,
            client,
            cancel,
            current,
            lease_owner: None,
            checked_round: None,
        }
    }
    pub(in crate::adaptive::runtime::native::promotion) fn with_lease_owner(
        mut self, owner: supervision::Permit,
    ) -> Result<Self, Failure> {
        owner.confirmed_lease(&self.capture.lease).map_err(|_| Failure::Proof(Error::Authority))?;
        self.lease_owner = Some(owner);
        Ok(self)
    }
    fn paid_lease(&self) -> Result<live::WarmupLease, Failure> {
        match &self.lease_owner {
            Some(owner) => owner.confirmed_lease(&self.capture.lease)
                .map_err(|_| Failure::Proof(Error::Authority)),
            None => Ok(self.capture.lease.clone()),
        }
    }
    fn check(&self) -> Result<(), Failure> {
        if self.cancel.is_some_and(CancelToken::is_cancelled) {
            return Err(engine::Error::Cancelled.into());
        }
        if !(self.current)() {
            return Err(invalid("mapper_local_owner").into());
        }
        Ok(())
    }
    pub(in crate::adaptive::runtime::native::promotion) async fn checked_coverage<'b>(
        &mut self,
        a: &'b Accumulator,
    ) -> Result<Coverage<'b>, Failure> {
        self.check()?;
        self.capture = self.capture.refresh(self.pool).await?;
        self.check()?;
        a.check_binding(self.capture.binding)
            .map_err(Failure::Proof)?;
        a.coverage().map_err(Failure::Proof)
    }
    /// Accept an actual renewed lease from the existing owner, never renew here.
    /// A changed paid identity requires a new accumulator binding.
    pub(in crate::adaptive::runtime::native::promotion) async fn refresh_paid(
        &mut self,
        lease: live::WarmupLease,
    ) -> Result<(), Failure> {
        self.check()?;
        let next = Capture::load(
            self.pool,
            lease,
            self.capture.old.generation_id,
            self.capture.epoch,
            self.capture.binding.w,
        )
        .await?;
        if next.binding != self.capture.binding {
            return Err(Failure::Proof(Error::Authority));
        }
        self.capture = next;
        self.checked_round = None;
        Ok(())
    }
    async fn clauses(&self, previous: &Metadata) -> Result<(), Failure> {
        for clause in previous.source.iter() {
            self.check()?;
            let source = engine::MarketSource {
                client: self.client,
                instrument_id: clause.instrument_id,
            };
            let q = TailReadGuardQuery {
                instrument_id: clause.instrument_id,
                from_unix: clause.from,
                to_unix: clause.through,
                previous: Some(TailReadToken {
                    epoch: clause.epoch.to_string(),
                    revision: clause.revision.to_string(),
                }),
            };
            let seen = tokio::time::timeout(
                Duration::from_secs(2),
                source.observe(&q, self.capture.binding.w),
            )
            .await
            .map_err(|_| engine::Error::SourceTimeout)??;
            self.check()?;
            if seen.instrument_id != clause.instrument_id
                || seen.earliest_open != Some(clause.canonical_start)
                || seen.guard.status == TailReadGuardStatus::Unknown
                || q.validated_token(Some(&seen.guard)).is_none()
            {
                return Err(engine::Error::SourceChanged.into());
            }
        }
        Ok(())
    }
    async fn absent(&self, request: &Request<'_>) -> Result<Metadata, Failure> {
        let lease = self.paid_lease()?;
        let side = match request.side {
            Side::Incumbent => store::scoped_absence::Side::Incumbent,
            Side::Candidate => store::scoped_absence::Side::Candidate,
        };
        let first = absent::begin(
            self.pool,
            &lease,
            &self.capture.old,
            self.capture.epoch,
            request.key,
            side,
            self.cancel,
            &self.current,
        )
        .await?;
        let absent::Outcome::OldNonmemberAbsence(first) = first else {
            return Err(Failure::Missing(
                "declared_missing_needs_real_catalog_source_or_conflicting_state",
            ));
        };
        let next = absent::recheck(
            self.pool,
            &lease,
            &self.capture.old,
            self.capture.epoch,
            &first,
            self.cancel,
            &self.current,
        )
        .await?;
        if !matches!(next, absent::Outcome::OldNonmemberAbsence(_))
            || request.old_member
            || request.side != Side::Incumbent
        {
            return Err(Failure::Missing("absence_not_exact_old_nonmember"));
        }
        let fingerprint = hash(&serde_json::json!([
            "factual-old-nonmember-v1",
            self.capture.binding.authority,
            self.capture.binding.scope,
            self.capture.binding.initializer,
            request.key
        ]))?;
        Ok(Metadata {
            projection: fingerprint,
            head: None,
            role: None,
            kind: Kind::OldAbsent,
            reason: None,
            absence: Some(fingerprint),
            source: Vec::new().into_boxed_slice(),
        })
    }
    async fn run(&mut self, request: &Request<'_>) -> Result<Verified, Failure> {
        self.check()?;
        if self.checked_round != Some((request.stamp.cycle, request.stamp.round)) {
            self.capture = self.capture.refresh(self.pool).await?;
            self.checked_round = Some((request.stamp.cycle, request.stamp.round));
        }
        if request.binding != self.capture.binding
            || request.old_member != self.capture.old_keys.contains(request.key)
            || !self.capture.old_keys.contains(request.key)
                && !self.capture.new_keys.contains(request.key)
            || request.side == Side::Candidate && !self.capture.new_keys.contains(request.key)
        {
            return Err(Failure::Proof(Error::Scope));
        }
        self.capture.current(self.pool).await?;
        let generation = if request.side == Side::Incumbent {
            self.capture.old.generation_id
        } else {
            self.capture.candidate.generation_id
        };
        let progress = store::load_progress(self.pool, generation, request.key)
            .await
            .map_err(engine::Error::from)?;
        let metadata =
            if progress.is_none() || request.side == Side::Incumbent && !request.old_member {
                self.absent(request).await?
            } else {
                let progress = progress.ok_or(Failure::Missing("progress_unavailable"))?;
                let parts: Vec<_> = request.key.split('/').collect();
                let instrument = || Instrument {
                    exchange: parts[0].into(),
                    category: parts[1].into(),
                    symbol: parts[2].into(),
                };
                let source = engine::MarketSource {
                    client: self.client,
                    instrument_id: progress.instrument_id,
                };
                let lease = self.paid_lease()?;
                let authority = if request.side == Side::Candidate {
                    present::Authority::Candidate {
                        lease: &lease,
                        slot: &self.capture.candidate,
                    }
                } else {
                    present::Authority::OldReady(&self.capture.old)
                };
                let mut observed = present::assess_present_one(
                    self.pool,
                    &source,
                    authority,
                    self.capture.epoch,
                    instrument(),
                    self.capture.binding.w,
                    self.cancel,
                    &self.current,
                )
                .await?;
                if request.side == Side::Incumbent
                    && matches!(
                        observed,
                        present::Outcome::Unavailable(present::Unavailable::ObservationUnavailable)
                    )
                {
                    observed = present::assess_present_one(
                        self.pool,
                        &source,
                        present::Authority::OldWaiting(&self.capture.old),
                        self.capture.epoch,
                        instrument(),
                        self.capture.binding.w,
                        self.cancel,
                        &self.current,
                    )
                    .await?;
                }
                let present::Outcome::Assessed(observed) = observed else {
                    return Err(Failure::Missing(
                        "actual_waiting_at_cut_or_real_muted_catchup_required",
                    ));
                };
                let observation = observed.native.observation();
                let (kind, reason) = match (
                    request.side,
                    observation.role(),
                    observed.native.disposition(),
                ) {
                    (
                        Side::Incumbent,
                        state::Role::Active,
                        engine::Disposition::Ready | engine::Disposition::Waiting { .. },
                    ) => (Kind::OldThroughW, None),
                    (Side::Candidate, state::Role::Pending, engine::Disposition::Ready) => {
                        (Kind::ReadyAtW, None)
                    }
                    (
                        Side::Candidate,
                        state::Role::Pending,
                        engine::Disposition::Waiting {
                            score,
                            divergence_gate,
                        },
                    ) => (
                        Kind::Waiting,
                        Some(format!("native:{score:?}:{divergence_gate:?}").into_boxed_str()),
                    ),
                    (
                        Side::Incumbent,
                        state::Role::Pending,
                        engine::Disposition::Waiting {
                            score,
                            divergence_gate,
                        },
                    ) => (
                        Kind::OldWaiting,
                        Some(format!("native:{score:?}:{divergence_gate:?}").into_boxed_str()),
                    ),
                    _ => {
                        return Err(Failure::Missing(
                            "unobserved_or_old_pending_awaiting_actual_join",
                        ));
                    }
                };
                let head = &observation.progress().head;
                Metadata {
                    projection: observed.projection_digest,
                    head: Some(Head {
                        id: head.id,
                        sequence: head.sequence,
                        identity: hex(&head.identity_hash)?,
                        checksum: hex(&head.checksum)?,
                        next_open: head.next_open_unix,
                    }),
                    role: Some(if observation.role() == state::Role::Active {
                        Role::Active
                    } else {
                        Role::Pending
                    }),
                    kind,
                    reason,
                    absence: None,
                    source: vec![SourceClause {
                        purpose: Purpose::ConsumedPrefix,
                        instrument_id: observed.prefix.query.instrument_id,
                        canonical_start: observed.prefix.query.from_unix,
                        from: observed.prefix.query.from_unix,
                        through: observed.prefix.query.to_unix,
                        epoch: observed.prefix.token.epoch.into_boxed_str(),
                        revision: observed.prefix.token.revision.into_boxed_str(),
                    }]
                    .into_boxed_slice(),
                }
            };
        self.capture.current(self.pool).await?;
        self.check()?;
        metadata
            .validate(request.side, request.old_member, request.binding.w)
            .map_err(Failure::Proof)?;
        Ok(Verified {
            stamp: request.stamp,
            metadata,
        })
    }
}
fn hex(value: &str) -> Result<Digest, engine::Error> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid("mapper_head_digest"));
    }
    let mut out = [0; 32];
    for (n, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[n * 2..n * 2 + 2], 16)
            .map_err(|_| invalid("mapper_head_digest"))?;
    }
    Ok(out)
}
impl<F: Fn() -> bool> Authoritative for Mapper<'_, F> {
    type Failure = Failure;
    async fn verify(&mut self, request: &Request<'_>) -> Result<Verified, Failure> {
        self.run(request).await
    }
    async fn revalidate(
        &mut self,
        request: &Request<'_>,
        previous: &Metadata,
    ) -> Result<Verified, Failure> {
        self.check()?;
        if request.binding != self.capture.binding {
            return Err(Failure::Proof(Error::Authority));
        }
        self.capture.current(self.pool).await?;
        self.clauses(previous).await?;
        self.run(request).await
    }
}
