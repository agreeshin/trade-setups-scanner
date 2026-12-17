//! One native pending work item inside the existing Warmup owner. Full frames
//! die with a turn; only declared keys and confirmed heads survive (<=1000).
use super::*;
use supervision::same_claim;

// Dormant ledger only; real proof/resource adapter and F/W wiring are not ready.
#[allow(dead_code)]
mod frontier_schedule;

pub(in crate::adaptive::runtime) struct Pending {
    scope: BTreeSet<String>,
    last: Option<String>,
    credited: BTreeMap<String, state::Head>,
    credited_pages: u64,
    // One small scientific witness per declared key, minted only by the
    // existing strong durable successor ACK. No checkpoint body is retained.
    confirmed_dispositions: BTreeMap<String, (state::Head, engine::Disposition)>,
    // One retained intent may be attempted once. Ambiguity is a read-only hold,
    // not input to the legacy persist() automatic predecessor retry.
    pub(super) hot_attempted: bool,
    // At most one <=16 MiB metadata ledger; dropped with this paid owner.
    pub(super) hot_preparation: Option<super::promotion::HotPreparation>,
    #[cfg(test)]
    pub(super) promotion_fixture: Arc<super::promotion::Fixture>,
    #[cfg(test)]
    fixture: FixtureHooks,
}
#[cfg(test)]
#[derive(Default)]
struct FixtureHooks {
    discard_next_commit_reply: bool,
    discarded_commit_replies: usize,
    last_ack: Option<Ack>,
    discard_owner_acks: bool,
    discarded_owner_acks: usize,
}
// Non-Clone, private construction: only the strong commit/ACK boundary below
// can mint credit, and the same exact frame can never earn credit twice.
struct Ack {
    lease: live::WarmupLease,
    key: String,
    origin: i64,
    previous: Option<state::Head>,
    head: state::Head,
    disposition: engine::Disposition,
    #[cfg(test)]
    discarded_commit_reply: bool,
}
#[cfg(test)]
impl Ack {
    fn fixture_replay(&self) -> Self {
        Self { lease: self.lease.clone(), key: self.key.clone(), origin: self.origin,
            previous: self.previous.clone(), head: self.head.clone(),
            disposition: self.disposition.clone(),
            discarded_commit_reply: self.discarded_commit_reply }
    }
}
impl Pending {
    fn new(keys: impl Iterator<Item = String>) -> Result<Self, WorkerError> {
        let mut scope = BTreeSet::new();
        let mut bytes = 0usize;
        for key in keys {
            if key.is_empty() || key.len() > 400 || !scope.insert(key.clone()) {
                return Err(invalid("native pending scope identity"));
            }
            bytes = bytes
                .checked_add(key.len())
                .ok_or_else(|| invalid("native pending scope overflow"))?;
            if scope.len() > 1000 || bytes > 400_000 {
                return Err(invalid("native pending scope budget"));
            }
        }
        if scope.is_empty() {
            return Err(invalid("native pending empty scope"));
        }
        Ok(Self {
            scope,
            last: None,
            credited: BTreeMap::new(),
            credited_pages: 0,
            confirmed_dispositions: BTreeMap::new(),
            hot_attempted: false,
            hot_preparation: None,
            #[cfg(test)]
            promotion_fixture: Arc::default(),
            #[cfg(test)]
            fixture: FixtureHooks::default(),
        })
    }
    fn choose(&mut self) -> String {
        let next = self
            .scope
            .iter()
            .find(|key| self.last.as_ref().is_none_or(|old| *key > old))
            .or_else(|| self.scope.first())
            .expect("validated nonempty native pending scope")
            .clone();
        self.last = Some(next.clone());
        next
    }
    fn acknowledge(&mut self, lease: &live::WarmupLease, ack: Ack) -> Result<bool, WorkerError> {
        if !same_claim(lease, &ack.lease) || !self.scope.contains(&ack.key) {
            return Err(invalid("native ACK owner binding"));
        }
        if let Some(latest) = self.credited.get(&ack.key) {
            if latest == &ack.head {
                return Ok(false);
            }
            if latest.id != ack.head.id || latest.identity_hash != ack.head.identity_hash {
                return Err(invalid("native ACK source changed"));
            }
            if ack.head.sequence <= latest.sequence {
                return Ok(false);
            }
            let Some(previous) = &ack.previous else {
                return Err(invalid("native ACK predecessor missing"));
            };
            // An earlier ACK reread may have been unavailable after a real
            // commit. A later sealed ACK may bridge that durable gap, but not
            // change source, regress or contradict an already confirmed head.
            if previous.id != latest.id
                || previous.identity_hash != latest.identity_hash
                || previous.sequence < latest.sequence
                || previous.next_open_unix < latest.next_open_unix
                || (previous.sequence == latest.sequence && previous != latest)
            {
                return Err(invalid("native ACK predecessor changed"));
            }
        }
        let previous = ack
            .previous
            .as_ref()
            .map_or(ack.origin, |head| head.next_open_unix);
        if ack.head.next_open_unix < previous {
            return Err(invalid("native ACK cursor regression"));
        }
        let advanced = ack.head.next_open_unix > previous;
        self.confirmed_dispositions.insert(ack.key.clone(), (ack.head.clone(), ack.disposition));
        self.credited.insert(ack.key, ack.head);
        if advanced {
            self.credited_pages = self.credited_pages.saturating_add(1);
        }
        Ok(advanced)
    }
    pub(super) fn confirmed_disposition(&self, key: &str) -> Option<(&state::Head, &engine::Disposition)> {
        self.confirmed_dispositions.get(key).map(|(head, disposition)| (head, disposition))
    }
    pub(in crate::adaptive::runtime) fn fields(&self) -> Value {
        // Diagnostics do not confer readiness or extend the progress permit.
        json!({"native_pending":true,"declared_instruments":self.scope.len(),
            "confirmed_instruments":self.credited.len(),"confirmed_progress_pages":self.credited_pages,
            "cursor_min_unix":self.credited.values().map(|head|head.next_open_unix).min(),
            "cursor_max_unix":self.credited.values().map(|head|head.next_open_unix).max()})
    }
}
impl PendingControl<'_> {
    async fn commit(
        &self,
        pool: &PgPool,
        prepared: &engine::Prepared,
        proof: &engine::SourceProof,
        stopped: &AtomicBool,
        #[cfg(test)] discard_successful_reply: bool,
    ) -> Result<Option<Ack>, WorkerError> {
        self.permit.check()?;
        if stopped.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let stage = self.stage(prepared, proof)?;
        let key = stage.state.identity().instrument_key.clone();
        let origin = stage.state.identity().detector.source.canonical_start;
        let previous = stage.previous.map(|old| old.head.clone());
        let mut tx = pool.begin().await?;
        sqlx::query("select set_config('statement_timeout','2000',true),set_config('lock_timeout','1000',true)").execute(&mut *tx).await?;
        let Some(_saved) = prepared
            .persist_pending_in(&mut tx, self.lease, proof, None)
            .await?
        else {
            tx.rollback().await?;
            return Err(WorkerError::WarmupControl(
                WarmupControlOutcome::RenewalRejected,
            ));
        };
        self.permit.check()?;
        if stopped.load(Ordering::SeqCst) {
            tx.rollback().await?;
            return Ok(None);
        }
        let commit_error = tx.commit().await.err();
        #[cfg(test)]
        let discarded_commit_reply = discard_successful_reply && commit_error.is_none();
        #[cfg(test)]
        let commit_error = if discarded_commit_reply {
            Some(sqlx::Error::Protocol("fixture discarded successful COMMIT reply".into()))
        } else { commit_error };
        // Even a normal ACK is re-bound to the actual live claim. A lost ACK
        // never falls back to the old weak body+metadata observation.
        let durable = match prepared.reconcile_pending(pool, self.lease, proof).await {
            Ok(durable) => durable,
            Err(error)
                if matches!(
                    &error,
                    engine::Error::Sqlx(_) | engine::Error::Database(setups_db::DbError::Sqlx(_))
                ) =>
            {
                return Err(shared_control(
                    "native_pending_ack",
                    WorkerError::from(error),
                ));
            }
            Err(error) => return Err(error.into()),
        };
        self.permit.check()?;
        match durable {
            state::Reconciliation::Successor(head) => Ok(Some(Ack {
                lease: self.lease.clone(),
                key,
                origin,
                previous,
                head,
                disposition: prepared.disposition.clone(),
                #[cfg(test)]
                discarded_commit_reply,
            })),
            state::Reconciliation::Predecessor => Err(commit_error
                .map(WorkerError::from)
                .unwrap_or_else(|| invalid("native pending successful ACK lacks successor"))),
            state::Reconciliation::Changed | state::Reconciliation::Retired => Err(
                WorkerError::WarmupControl(WarmupControlOutcome::RenewalRejected),
            ),
        }
    }
}
impl AdaptiveLiveRuntime {
    /// Internal adoption of an ALREADY CLAIMED native candidate. No selector,
    /// public handoff/registry switch, claim or second supervisor is introduced.
    /// Caller retains the borrowed claim until true; cancellation before the
    /// synchronous ownership transfer cannot orphan its descriptor.
    pub(in crate::adaptive::runtime) async fn adopt_native_pending_claim(
        &mut self,
        pool: &PgPool,
        mut candidate: native_store::PendingSlotProjection,
        lease: &live::WarmupLease,
    ) -> Result<bool, WorkerError> {
        if self.warmup.is_some() {
            return Ok(false);
        }
        if lease.worker != self.worker {
            return Err(invalid("native claim belongs to another runtime"));
        }
        if !native_store::pending_lease_current(pool, &lease).await? {
            return Ok(false);
        }
        let slot = &mut candidate.profile.slot;
        if slot.owner_id != lease.owner_id
            || slot.algorithm_id != lease.algorithm_id
            || slot.slot_id != lease.slot_id
            || slot.generation_id != lease.generation_id
            || slot.config_revision != lease.config_revision
        {
            return Err(invalid("native pending claimed snapshot"));
        }
        // Exactly the initializer returned by the real claim, never research.
        slot.live_initialization = Some(lease.initialization.clone());
        let profile = engine::Profile::parse(slot.clone())?;
        let native = Pending::new(
            profile
                .instruments
                .iter()
                .map(|item| format!("{}/{}/{}", item.exchange, item.category, item.symbol)),
        )?;
        drop(profile);
        // This shared DTO contains authority/snapshot metadata only. It is
        // NEVER passed through LiveProfile/AlgorithmParams or scalar staging.
        let pending = live::PendingAdaptiveSlot {
            profile: candidate.profile.slot,
            expected_active_generation_id: candidate.expected_active_generation_id,
            warmup_status: candidate.warmup_status,
            readiness_frontier: candidate.readiness_frontier,
        };
        let supervisor = match supervision::Supervisor::start(pool, &lease) {
            Ok(supervisor) => supervisor,
            Err(error) => {
                let report = live::report_warmup_failure(
                    pool,
                    &lease,
                    &json!({"code":"native_supervisor_start_failed"}),
                    true,
                )
                .await;
                let (error, fields) = diagnostics::failure_report(
                    error,
                    &report,
                    live::warmup_diagnostic_fields(&lease),
                );
                lifecycle::emit(Level::Error, "adaptive_warmup_failure_report", fields);
                return Err(error);
            }
        };
        let started = Instant::now();
        self.warmup = Some(Warmup {
            candidate_key: json!([
                lease.owner_id,
                lease.algorithm_id,
                lease.slot_id,
                lease.generation_id,
                lease.config_revision
            ])
            .to_string(),
            pending,
            lease: lease.clone(),
            supervisor,
            native: Some(native),
            directional: None,
            plans: Vec::new(),
            cohort: BTreeSet::new(),
            barrier_attempts: 0,
            waiting: BTreeMap::new(),
            retired: BTreeMap::new(),
            started,
            progress_reported_at: started,
        });
        Ok(true)
    }
    pub(in crate::adaptive::runtime) async fn native_pending_tick(
        &mut self,
        pool: &PgPool,
        client: &MarketDataClient,
        catalog: &[CatalogInstrument],
        target: i64,
        stopped: &AtomicBool,
    ) -> Result<(), WorkerError> {
        if let Some(owner) = self.warmup.as_mut().filter(|owner| owner.native.is_some()) {
            owner
                .native_step(pool, client, catalog, target, stopped)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn lease() -> live::WarmupLease {
        live::WarmupLease {
            owner_id: "owner".into(),
            algorithm_id: "resistance_short".into(),
            slot_id: 1,
            generation_id: 2,
            config_revision: 3,
            worker: "fixture".into(),
            token: 4,
            attempt: 1,
            attempt_deadline_unix: 10_000,
            initialization: live::LiveInitialization {
                version: 1,
                anchor_close_unix: 120,
                detector_from_open_unix: 0,
                emit_from_close_unix: 180,
            },
            lease_valid_until: Instant::now() + Duration::from_secs(30),
        }
    }
    fn head(sequence: i64, cursor: i64) -> state::Head {
        state::Head {
            id: 1,
            identity_hash: "1".repeat(64),
            sequence,
            next_open_unix: cursor,
            checksum: "2".repeat(64),
        }
    }
    fn ack(lease: &live::WarmupLease, previous: Option<state::Head>, next: state::Head) -> Ack {
        Ack {
            lease: lease.clone(),
            key: "bybit/linear/TEST".into(),
            origin: 0,
            previous,
            head: next,
            disposition: engine::Disposition::Unobserved,
            discarded_commit_reply: false,
        }
    }
    #[test]
    fn native_paid_credit_requires_cursor_advance_and_deduplicates_confirmed_heads() {
        let lease = lease();
        let mut pending = Pending::new(std::iter::once("bybit/linear/TEST".into())).unwrap();
        assert!(
            pending
                .acknowledge(&lease, ack(&lease, None, head(1, 60)))
                .unwrap()
        );
        for _ in 0..10_000 {
            assert!(
                !pending
                    .acknowledge(&lease, ack(&lease, None, head(1, 60)))
                    .unwrap()
            );
        }
        assert!(
            !pending
                .acknowledge(&lease, ack(&lease, Some(head(1, 60)), head(2, 60)))
                .unwrap()
        );
        assert!(
            pending
                .acknowledge(&lease, ack(&lease, Some(head(2, 60)), head(3, 120)))
                .unwrap()
        );
        assert_eq!(pending.credited.len(), 1);
        assert_eq!(pending.credited_pages, 2);
    }
    #[test]
    fn native_paid_credit_rejects_foreign_claim_source_and_regression_but_allows_lost_ack_gap() {
        let lease = lease();
        let mut pending = Pending::new(std::iter::once("bybit/linear/TEST".into())).unwrap();
        let mut foreign = lease.clone();
        foreign.token += 1;
        assert!(
            pending
                .acknowledge(&lease, ack(&foreign, None, head(1, 60)))
                .is_err()
        );
        assert!(
            pending
                .acknowledge(&lease, ack(&lease, None, head(1, 60)))
                .unwrap()
        );
        let mut changed = head(2, 120);
        changed.identity_hash = "3".repeat(64);
        assert!(
            pending
                .acknowledge(&lease, ack(&lease, Some(head(1, 60)), changed))
                .is_err()
        );
        assert!(
            pending
                .acknowledge(&lease, ack(&lease, Some(head(0, 0)), head(3, 120)))
                .is_err()
        );
        assert!(
            pending
                .acknowledge(&lease, ack(&lease, Some(head(2, 120)), head(3, 180)))
                .unwrap()
        );
        assert_eq!(
            pending.credited_pages, 2,
            "only the newly confirmed page earns credit, not the missing ACK"
        );
    }
    #[test]
    fn native_pending_scope_is_bounded_and_fair() {
        assert!(Pending::new((0..1001).map(|id| format!("bybit/linear/T{id}"))).is_err());
        assert!(Pending::new(std::iter::once("X".repeat(401))).is_err());
        let mut pending =
            Pending::new(["bybit/linear/A".into(), "bybit/linear/B".into()].into_iter()).unwrap();
        for index in 0..10_000 {
            assert_eq!(
                pending.choose(),
                if index % 2 == 0 {
                    "bybit/linear/A"
                } else {
                    "bybit/linear/B"
                }
            );
        }
        assert!(pending.credited.is_empty());
    }
}
impl Warmup {
    // Both the real page driver and sealed-ACK replay use this same boundary.
    fn accept_native_ack(&mut self, ack: Ack) -> Result<bool, WorkerError> {
        self.supervisor.permit().check()?;
        let advanced = self.native.as_mut().expect("native ACK belongs to native work")
            .acknowledge(&self.lease, ack)?;
        if advanced { self.supervisor.permit().progress(); }
        Ok(advanced)
    }
    async fn native_step(
        &mut self,
        pool: &PgPool,
        client: &MarketDataClient,
        catalog: &[CatalogInstrument],
        target: i64,
        stopped: &AtomicBool,
    ) -> Result<(), WorkerError> {
        self.supervisor.permit().check()?;
        if stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.lease = self.supervisor.permit().confirmed_lease(&self.lease)?;
        let profile = engine::Profile::parse(self.pending.profile.clone())?;
        let key = self
            .native
            .as_mut()
            .expect("native work dispatched by family")
            .choose();
        let scoped = profile
            .instruments
            .iter()
            .find(|item| format!("{}/{}/{}", item.exchange, item.category, item.symbol) == key)
            .ok_or_else(|| invalid("native owned scope changed"))?;
        let mut listing = catalog.iter().filter(|item| {
            item.exchange == scoped.exchange
                && item.category == scoped.category
                && item.symbol == scoped.symbol
        });
        let item = listing.next();
        if listing.next().is_some() {
            return Err(invalid("ambiguous native pending catalog"));
        }
        let Some(item) = item.filter(|item| item.status == "active") else {
            return Ok(());
        };
        let instrument = setups_db::continuous::outbox::resistance::Instrument {
            exchange: scoped.exchange.clone(),
            category: scoped.category.clone(),
            symbol: scoped.symbol.clone(),
        };
        let previous = native_store::load_progress(pool, self.lease.generation_id, &key).await?;
        if previous
            .as_ref()
            .is_some_and(|old| old.head.next_open_unix >= target)
        {
            return Ok(());
        }
        let source = engine::MarketSource {
            client,
            instrument_id: item.id,
        };
        let run = if let Some(previous) = previous {
            if previous.instrument_id != item.id {
                return Err(engine::Error::SourceChanged.into());
            }
            let saved = state::load_head(pool, &previous.head)
                .await
                .map_err(engine::Error::from)?;
            engine::Run::restore(profile, instrument, previous, saved)?
        } else {
            engine::Run::new(profile, instrument, item.id, &source, target, None).await?
        };
        let prepared = run.prepare(&source, target, None).await?;
        self.supervisor.permit().check()?;
        if stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        let proof = prepared.revalidate(&source, None).await?;
        self.lease = self.supervisor.permit().confirmed_lease(&self.lease)?;
        #[cfg(test)]
        let discard_successful_reply = std::mem::take(&mut self.native.as_mut().unwrap().fixture.discard_next_commit_reply);
        let ack = PendingControl::checked(self)?
            .commit(pool, &prepared, &proof, stopped, #[cfg(test)] discard_successful_reply)
            .await?;
        if let Some(ack) = ack {
            #[cfg(test)]
            {
                let fixture = &mut self.native.as_mut().unwrap().fixture;
                fixture.discarded_commit_replies += usize::from(ack.discarded_commit_reply);
                if fixture.discard_owner_acks {
                    fixture.discarded_owner_acks += 1;
                    return Ok(());
                }
                fixture.last_ack = Some(ack.fixture_replay());
            }
            self.accept_native_ack(ack)?;
        }
        // No Run/Prepared/HTTP buffers survive the turn, on any outcome.
        Ok(())
    }
}

#[cfg(test)]
#[path = "pending/owner_tests.rs"]
mod owner_tests;
