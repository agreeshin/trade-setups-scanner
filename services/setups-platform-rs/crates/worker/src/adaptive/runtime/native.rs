//! Native work owns no scalar history or second supervisor. A refresh owns its
//! typed cohort; one bounded operation owns its full Run/Prepared checkpoint.
//! Only the fair traversal key survives ACK/error/cancellation between ticks.
use super::*;
use crate::adaptive::resistance as engine;
use setups_db::{continuous::live::resistance as native_store, resistance_live as state};
mod pending;
mod promotion;
pub(super) use pending::Pending;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    owner: String,
    profile: i64,
    generation: i64,
    revision: i64,
    instrument: String,
}
fn next_key(keys: impl Iterator<Item = Key>, after: Option<&Key>) -> Option<Key> {
    let mut first: Option<Key> = None;
    let mut next: Option<Key> = None;
    for key in keys {
        if first.as_ref().is_none_or(|old| key < *old) {
            first = Some(key.clone());
        }
        if after.is_none_or(|old| key > *old) && next.as_ref().is_none_or(|old| key < *old) {
            next = Some(key);
        }
    }
    next.or(first)
}
#[derive(Default)]
pub(super) struct Active {
    last: Option<Key>,
    blocked_pending: usize,
}
impl Active {
    pub fn clear(&mut self) {
        *self = Self::default();
    }
    pub fn context(&self) -> Value {
        self.last.as_ref().map_or_else(
            || json!({}),
            |key| {
                json!({
            "native_profile_id":key.profile,"native_generation_id":key.generation,
            "native_control_revision":key.revision,"instrument_key":key.instrument})
            },
        )
    }
    pub fn block_pending(&mut self, count: usize) {
        if count != self.blocked_pending {
            self.blocked_pending = count;
            lifecycle::emit(
                if count > 0 { Level::Warn } else { Level::Info },
                "native_adaptive_pending_waiting",
                json!({"pending_profiles":count,"claim_policy":"shared_paid_lane","public_admission_enabled":false}),
            );
        }
    }
    fn choose(&mut self, slots: &[native_store::SlotProjection]) -> Option<Key> {
        // Metadata is already bounded by the native cohort projection. Do not
        // allocate a second instrument roster or retain old profile payloads.
        let keys = slots.iter().flat_map(|projected| {
            projected
                .slot
                .live_readiness
                .iter()
                .filter(|v| v.status == "ready")
                .map(move |ready| Key {
                    owner: projected.slot.owner_id.clone(),
                    profile: projected.slot.slot_id,
                    generation: projected.slot.generation_id,
                    revision: projected.slot.config_revision,
                    instrument: ready.instrument_key.clone(),
                })
        });
        let selected = next_key(keys, self.last.as_ref());
        self.last = selected.clone();
        selected
    }
    pub async fn tick(
        &mut self,
        pool: &PgPool,
        client: &MarketDataClient,
        catalog: &[CatalogInstrument],
        mut slots: Vec<native_store::SlotProjection>,
        target: i64,
        stopped: &AtomicBool,
    ) -> Result<Outcome, WorkerError> {
        if stopped.load(Ordering::SeqCst) {
            return Ok(Outcome::Stopped);
        }
        if target < 60 || target % 60 != 0 {
            return Err(invalid(
                "native observation cutoff must be a positive closed minute",
            ));
        }
        let Some(key) = self.choose(&slots) else {
            return Ok(Outcome::Idle);
        };
        // Rotate before IO, including unavailable/error outcomes. One bad
        // ready instrument cannot monopolize every native turn.
        let index = slots
            .iter()
            .position(|p| {
                p.slot.owner_id == key.owner
                    && p.slot.slot_id == key.profile
                    && p.slot.generation_id == key.generation
                    && p.slot.config_revision == key.revision
            })
            .ok_or_else(|| invalid("native selected profile disappeared"))?;
        let projection = slots.swap_remove(index);
        drop(slots);
        let profile = engine::Profile::parse(projection.slot)?;
        let scoped = profile
            .instruments
            .iter()
            .find(|v| format!("{}/{}/{}", v.exchange, v.category, v.symbol) == key.instrument)
            .ok_or_else(|| invalid("native ready key outside frozen scope"))?;
        let mut listing = catalog.iter().filter(|v| {
            v.exchange == scoped.exchange
                && v.category == scoped.category
                && v.symbol == scoped.symbol
        });
        let item = listing.next();
        if listing.next().is_some() {
            return Err(invalid("ambiguous native catalog identity"));
        }
        let Some(item) = item.filter(|item| item.status == "active") else {
            return Ok(Outcome::Unavailable("not_listed"));
        };
        let instrument = setups_db::continuous::outbox::resistance::Instrument {
            exchange: scoped.exchange.clone(),
            category: scoped.category.clone(),
            symbol: scoped.symbol.clone(),
        };
        let progress =
            native_store::load_progress(pool, profile.slot.generation_id, &key.instrument)
                .await?
                .ok_or_else(|| invalid("native ready instrument lacks durable progress"))?;
        if progress.instrument_id != item.id {
            return Err(engine::Error::SourceChanged.into());
        }
        if progress.head.next_open_unix >= target {
            return Ok(Outcome::Current);
        }
        let saved = state::load_head(pool, &progress.head)
            .await
            .map_err(engine::Error::from)?;
        let source = engine::MarketSource {
            client,
            instrument_id: item.id,
        };
        let run = engine::Run::restore(profile, instrument, progress.clone(), saved)?;
        let prepared = run.prepare(&source, target, None).await?;
        if stopped.load(Ordering::SeqCst) {
            return Ok(Outcome::Stopped);
        }
        if prepared.cursor() <= progress.head.next_open_unix {
            return Ok(Outcome::Unavailable("source_no_progress"));
        }
        let proof = prepared.revalidate(&source, None).await?;
        commit(pool, &prepared, &proof, stopped).await
    }
}
pub(in crate::adaptive) async fn commit(
    pool: &PgPool,
    prepared: &engine::Prepared,
    proof: &engine::SourceProof,
    stopped: &AtomicBool,
) -> Result<Outcome, WorkerError> {
    if stopped.load(Ordering::SeqCst) {
        return Ok(Outcome::Stopped);
    }
    let disposition = match &prepared.disposition {
        engine::Disposition::Ready => "ready",
        engine::Disposition::CatchingUp { .. } => "catching_up",
        engine::Disposition::Waiting { .. } => "waiting",
        engine::Disposition::Unobserved => "unobserved",
    };
    let mut tx = pool.begin().await?;
    sqlx::query(
        "select set_config('statement_timeout','2000',true),set_config('lock_timeout','1000',true)",
    )
    .execute(&mut *tx)
    .await?;
    let Some(progress) = prepared.persist_active_in(&mut tx, proof, None).await? else {
        tx.rollback().await?;
        return Ok(Outcome::Stale);
    };
    if stopped.load(Ordering::SeqCst) {
        tx.rollback().await?;
        return Ok(Outcome::Stopped);
    }
    match tx.commit().await {
        Ok(()) => Ok(Outcome::Committed {
            next_open_unix: progress.head.next_open_unix,
            disposition,
        }),
        Err(error) => match prepared.reconcile_active(pool, proof).await? {
            state::Reconciliation::Successor(head) => Ok(Outcome::Committed {
                next_open_unix: head.next_open_unix,
                disposition,
            }),
            state::Reconciliation::Predecessor => Err(error.into()),
            state::Reconciliation::Changed | state::Reconciliation::Retired => Ok(Outcome::Stale),
        },
    }
    // The frame is never adopted into a RAM cursor/cache, on any outcome.
    // The next turn restores the exact authoritative durable checkpoint.
}
#[derive(Debug, PartialEq, Eq)]
pub(in crate::adaptive) enum Outcome {
    Idle,
    Current,
    Unavailable(&'static str),
    Stopped,
    Stale,
    Committed {
        next_open_unix: i64,
        disposition: &'static str,
    },
}

/// Borrows the one existing lane owner, keeping its real lease/permit paired.
/// It never claims admission or starts a supervisor. Native pending work stays
/// blocked until the single Warmup owner supports the native family.
pub(super) struct PendingControl<'a> {
    lease: &'a live::WarmupLease,
    permit: &'a supervision::Permit,
}
impl<'a> PendingControl<'a> {
    pub fn checked(
        owner: &'a Warmup,
    ) -> Result<Self, WorkerError> {
        let lease = &owner.lease;
        let permit = owner.supervisor.permit();
        permit.check()?;
        let slot = &owner.pending.profile;
        if owner.native.is_none() || lease.algorithm_id != "resistance_short"
            || slot.algorithm_id != lease.algorithm_id
            || slot.owner_id != lease.owner_id
            || slot.slot_id != lease.slot_id
            || slot.generation_id != lease.generation_id
            || slot.config_revision != lease.config_revision
            || slot
                .live_initialization
                .as_ref()
                .is_some_and(|init| *init != lease.initialization)
        {
            return Err(invalid("native pending lease/control binding"));
        }
        Ok(Self { lease, permit })
    }
    pub fn stage<'b>(
        &'b self,
        prepared: &'b engine::Prepared,
        proof: &engine::SourceProof,
    ) -> Result<engine::PendingStage<'b>, WorkerError> {
        self.permit.check()?;
        Ok(prepared.stage_pending(self.lease, proof, None)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(profile: i64, instrument: &str) -> Key {
        Key {
            owner: "owner".into(),
            profile,
            generation: 1,
            revision: 1,
            instrument: instrument.into(),
        }
    }
    #[test]
    fn native_rotation_is_order_independent_fair_and_keeps_only_one_key() {
        let a = key(1, "bybit/linear/A");
        let b = key(1, "bybit/linear/B");
        let c = key(2, "bybit/linear/A");
        let mut last = None;
        for index in 0..10_000 {
            let next =
                next_key([c.clone(), a.clone(), b.clone()].into_iter(), last.as_ref()).unwrap();
            assert_eq!(next, [a.clone(), b.clone(), c.clone()][index % 3]);
            last = Some(next);
        }
        assert_eq!(next_key(std::iter::empty(), last.as_ref()), None);
        let mut owner = Active {
            last,
            blocked_pending: 3,
        };
        owner.clear();
        assert!(owner.last.is_none());
        assert_eq!(owner.blocked_pending, 0);
    }
    #[test]
    fn native_rotation_drops_departed_keys_and_observes_new_control_revision() {
        let old = key(1, "bybit/linear/A");
        let mut fresh = old.clone();
        fresh.revision += 1;
        assert_eq!(
            next_key(std::iter::once(fresh.clone()), Some(&old)),
            Some(fresh)
        );
        let sibling = key(2, "bybit/linear/B");
        assert_eq!(
            next_key(std::iter::once(sibling.clone()), Some(&old)),
            Some(sibling)
        );
    }
    #[test]
    fn native_active_error_keeps_typed_cause_in_neutral_control_boundary() {
        let error = shared_control(
            "native_active",
            WorkerError::from(engine::Error::SourceChanged),
        );
        assert!(std::error::Error::source(&error).is_some());
        match error {
            WorkerError::LiveControl { stage, cause } => {
                assert_eq!(stage, "native_active");
                assert!(
                    matches!(cause.as_ref(),WorkerError::NativeAdaptive(error) if matches!(error.as_ref(),engine::Error::SourceChanged))
                );
            }
            _ => panic!("native incumbent failure must not become a paid candidate failure"),
        }
    }
}
