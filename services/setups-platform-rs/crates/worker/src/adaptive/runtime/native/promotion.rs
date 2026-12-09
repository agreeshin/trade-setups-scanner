//! Native promotion uses sealed scientific dispositions and exact durable
//! bodies/references, never RAM cursors. No frame survives this bounded turn.
use super::*;
use crate::adaptive::runtime::promotion as guarded;
use engine::VerifiedSource;
use guarded::PromotionStore;

mod proof;
mod hot_runtime;
pub(super) use hot_runtime::HotPreparation;

#[cfg(test)]
#[path = "promotion/combined_tests.rs"]
pub(in crate::adaptive) mod combined_tests;

#[cfg(test)]
#[path = "promotion/strong_tests.rs"]
pub(in crate::adaptive) mod strong_tests;

#[cfg(test)]
#[derive(Default)]
pub(super) struct Fixture {
    pub(super) discard_successful_reply: AtomicBool,
    pub(super) attempts: std::sync::atomic::AtomicUsize,
    pub(super) committed: std::sync::atomic::AtomicUsize,
    pub(super) rereads: std::sync::atomic::AtomicUsize,
    pub(super) after_hot_attempt: std::sync::Mutex<Option<std::pin::Pin<Box<dyn std::future::Future<Output=()> + Send>>>>,
    pub(super) hot_reconciled: std::sync::Mutex<Option<setups_db::continuous::live::native_hot::commit_identity::Reconciled>>,
    pub(super) hot_error: std::sync::Mutex<Option<&'static str>>,
    pub(super) hot_preparation_timeout: AtomicBool,
}

struct Barrier {
    expected: Vec<live::CheckpointExpectation>,
    initial: Vec<live::InitialAdaptiveCheckpoint>,
    waiting: Vec<live::WaitingInstrument>,
    retired: Vec<live::WaitingInstrument>,
}
fn keys(profile: &engine::Profile) -> BTreeSet<String> {
    profile
        .instruments
        .iter()
        .map(|item| format!("{}/{}/{}", item.exchange, item.category, item.symbol))
        .collect()
}
async fn reference(
    pool: &PgPool,
    slot: &ActiveAdaptiveSlot,
    params: &setups_domain::ResistanceShortParams,
    key: &str,
    progress: &native_store::Progress,
    role: &str,
) -> Result<state::StoredState, WorkerError> {
    let saved = state::load_head(pool, &progress.head)
        .await
        .map_err(engine::Error::from)?;
    if saved.identity.owner_id != slot.owner_id
        || saved.identity.params != *params
        || saved.identity.scope
            != (state::Scope::Adaptive {
                profile_id: slot.slot_id,
                generation_id: slot.generation_id,
            })
        || saved.identity.instrument_key != key
    {
        return Err(invalid("native promotion durable body binding"));
    }
    let current:bool=sqlx::query_scalar("select exists(select 1 from resistance_live_references r join resistance_live_states s on s.id=r.state_id where r.owner_id=$1 and r.lane_key=$2 and r.instrument_key=$3 and r.role=$4 and s.id=$5 and s.sequence=$6 and s.identity_hash=$7 and s.checksum=$8 and s.next_open_unix=$9 and not s.retired)")
        .bind(&slot.owner_id).bind(format!("adaptive:{}",slot.slot_id)).bind(key).bind(role)
        .bind(progress.head.id).bind(progress.head.sequence).bind(&progress.head.identity_hash)
        .bind(&progress.head.checksum).bind(progress.head.next_open_unix).fetch_one(pool).await?;
    if !current {
        return Err(invalid("native promotion durable reference changed"));
    }
    Ok(saved)
}
async fn barrier(
    owner: &Warmup,
    pool: &PgPool,
    data_pool: &PgPool,
    client: &MarketDataClient,
    catalog: &[CatalogInstrument],
    frontier: i64,
    stopped: &AtomicBool,
) -> Result<Option<Barrier>, WorkerError> {
    let candidate = engine::Profile::parse(owner.pending.profile.clone())?;
    let new_scope = keys(&candidate);
    let cohort = native_store::slot_projections(pool, &owner.lease.owner_id)
        .await
        .map_err(|error| shared_control("native_promotion_projection", error))?;
    let current = cohort
        .pending
        .iter()
        .find(|pending| {
            pending.profile.slot.slot_id == owner.lease.slot_id
                && pending.profile.slot.generation_id == owner.lease.generation_id
        })
        .ok_or(WorkerError::WarmupControl(
            WarmupControlOutcome::RenewalRejected,
        ))?;
    if current.profile.slot.spec != candidate.slot.spec
        || current.profile.slot.result != candidate.slot.result
        || current.profile.slot.live_initialization.as_ref() != Some(&owner.lease.initialization)
    {
        return Err(invalid("native promotion captured candidate changed"));
    }
    let old = cohort
        .active
        .into_iter()
        .find(|old| old.slot.slot_id == owner.lease.slot_id);
    if old.as_ref().map(|old| old.slot.generation_id) != owner.pending.expected_active_generation_id
    {
        return Err(WorkerError::WarmupControl(
            WarmupControlOutcome::RenewalRejected,
        ));
    }
    drop(cohort.pending);
    let old = old
        .map(|old| engine::Profile::parse(old.slot))
        .transpose()
        .map_err(|error| shared_control("native_incumbent_promotion_profile", error))?;
    let old_scope = old.as_ref().map(keys).unwrap_or_default();
    let scope: BTreeSet<_> = old_scope.union(&new_scope).cloned().collect();
    if scope.len() > 2000 {
        return Err(invalid("native promotion scope budget"));
    }
    let mut result = Barrier {
        expected: Vec::new(),
        initial: Vec::new(),
        waiting: Vec::new(),
        retired: Vec::new(),
    };
    for key in scope {
        owner.supervisor.permit().check()?;
        if stopped.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let parts: Vec<_> = key.split('/').collect();
        let mut listing = catalog.iter().filter(|item| {
            item.exchange == parts[0] && item.category == parts[1] && item.symbol == parts[2]
        });
        let listed = listing.next();
        if listing.next().is_some() {
            return Err(invalid("native promotion ambiguous catalog"));
        }
        let listed = listed.filter(|item| item.status == "active");
        let checkpoint = continuous::get_adaptive_checkpoint(data_pool, owner.lease.slot_id, &key)
            .await
            .map_err(|error| shared_control("native_promotion_expectation", error))?;
        if let Some(checkpoint) = &checkpoint {
            let old = old
                .as_ref()
                .filter(|old| {
                    old_scope.contains(&key) && checkpoint.generation_id == old.slot.generation_id
                })
                .ok_or_else(|| invalid("native promotion incumbent outside declared scope"))?;
            let progress =
                native_store::Progress::from_checkpoint(&checkpoint.state, old.slot.generation_id)
                    .map_err(|error| {
                        shared_control("native_incumbent_promotion_progress", error)
                    })?;
            if native_store::load_progress(data_pool, old.slot.generation_id, &key)
                .await
                .map_err(|error| shared_control("native_incumbent_promotion_progress", error))?
                .as_ref()
                != Some(&progress)
            {
                return Ok(None);
            }
            // Validate and immediately release this full incumbent body before
            // loading any candidate body. Never rebuild or reseed the incumbent.
            drop(
                reference(data_pool, &old.slot, &old.params, &key, &progress, "active")
                    .await
                    .map_err(|error| shared_control("native_incumbent_promotion_proof", error))?,
            );
        }
        let mut waiting = false;
        if new_scope.contains(&key) {
            if let Some(listed) = listed {
                let Some(progress) =
                    native_store::load_progress(data_pool, owner.lease.generation_id, &key).await?
                else {
                    return Ok(None);
                };
                if progress.head.next_open_unix != frontier || progress.instrument_id != listed.id {
                    return Ok(None);
                }
                let saved = reference(
                    data_pool,
                    &candidate.slot,
                    &candidate.params,
                    &key,
                    &progress,
                    "pending",
                )
                .await?;
                let identity = &saved.identity.detector;
                if identity.consumer
                    != native_store::consumer_id(
                        &owner.lease.owner_id,
                        owner.lease.slot_id,
                        owner.lease.generation_id,
                        owner.lease.config_revision,
                        owner.lease.initialization.anchor_close_unix,
                        identity,
                    )?
                {
                    return Err(invalid("native promotion captured source binding"));
                }
                let query = setups_mdclient::TailReadGuardQuery {
                    instrument_id: listed.id,
                    from_unix: identity.source.canonical_start,
                    to_unix: frontier,
                    previous: Some(setups_mdclient::TailReadToken {
                        epoch: progress.read_token.epoch.clone(),
                        revision: progress.read_token.revision.clone(),
                    }),
                };
                let source = engine::MarketSource {
                    client,
                    instrument_id: listed.id,
                };
                let sealed = owner.native.as_ref().unwrap().confirmed_disposition(&key)
                    .filter(|(head, _)| **head == progress.head).map(|(_, disposition)| disposition.clone());
                let disposition = if let Some(disposition) = sealed {
                    let seen = source.observe(&query, frontier).await?;
                    if seen.earliest_open != Some(identity.source.canonical_start)
                        || query.validated_token(Some(&seen.guard)).is_none() {
                        return Err(engine::Error::SourceChanged.into());
                    }
                    drop(saved);
                    disposition
                } else {
                    let instrument = setups_db::continuous::outbox::resistance::Instrument {
                        exchange: parts[0].into(), category: parts[1].into(), symbol: parts[2].into(),
                    };
                    // This turn owns one full restore, never a new ACK/witness.
                    let run = engine::Run::restore(engine::Profile::parse(candidate.slot.clone())?, instrument, progress.clone(), saved)?;
                    run.recover_disposition(&source, frontier, None).await?
                };
                owner.supervisor.permit().check()?;
                if stopped.load(Ordering::SeqCst) { return Ok(None); }
                let ready = match disposition {
                    engine::Disposition::Ready => true,
                    engine::Disposition::Waiting { .. } => false,
                    engine::Disposition::CatchingUp { .. } | engine::Disposition::Unobserved => return Ok(None),
                };
                if ready {
                    result.initial.push(live::InitialAdaptiveCheckpoint {
                        instrument_key: key.clone(),
                        state: progress.checkpoint(owner.lease.generation_id),
                    });
                } else {
                    waiting = true;
                    result.waiting.push(live::WaitingInstrument {
                        instrument_key: key.clone(),
                        reason: "native_quality_not_ready".into(),
                    });
                }
            } else {
                waiting = true;
                result.waiting.push(live::WaitingInstrument {
                    instrument_key: key.clone(),
                    reason: "not_listed".into(),
                });
            }
        } else if listed.is_none() {
            waiting = true;
            result.retired.push(live::WaitingInstrument {
                instrument_key: key.clone(),
                reason: "not_listed".into(),
            });
        }
        if checkpoint.as_ref().is_some_and(|checkpoint| {
            let next = checkpoint.state["nextOpenUnix"].as_i64();
            if waiting {
                next.is_none_or(|next| next > frontier)
            } else {
                next != Some(frontier)
            }
        }) {
            return Ok(None);
        }
        result.expected.push(live::CheckpointExpectation {
            instrument_key: key,
            checkpoint,
        });
    }
    if result.initial.is_empty() {
        return Ok(None);
    }
    Ok(Some(result))
}

#[cfg(test)]
pub(super) async fn fixture_barrier_counts(owner:&Warmup,pool:&PgPool,client:&MarketDataClient,catalog:&[CatalogInstrument],frontier:i64,stopped:&AtomicBool)->(usize,usize,usize,usize,usize) {
    let proof=barrier(owner,pool,pool,client,catalog,frontier,stopped).await.unwrap().unwrap();
    (proof.expected.len(),proof.expected.iter().filter(|v|v.checkpoint.is_none()).count(),proof.initial.len(),proof.waiting.len(),proof.retired.len())
}

// The generic coherent slot/checkpoint reread remains authoritative. Native
// recovery additionally verifies real active/pending references and body hashes
// so weak metadata alone cannot acknowledge a lost promotion COMMIT reply.
struct NativePromotion<'a> {
    pg: guarded::PgPromotion<'a>,
    data_pool: &'a PgPool,
    stopped: &'a AtomicBool,
    #[cfg(test)]
    fixture: Arc<Fixture>,
}
impl PromotionStore for NativePromotion<'_> {
    async fn attempt(&self) -> Result<bool, WorkerError> {
        // Keep the existing guarded writer, with shutdown also checked at its
        // final synchronous gate after any contended DB locks were acquired.
        #[cfg(test)]
        self.fixture.attempts.fetch_add(1, Ordering::SeqCst);
        let committed = live::promote_pending_with_dispositions_guarded(
            self.pg.pool,
            self.pg.lease,
            self.pg.predecessor,
            self.pg.expected,
            self.pg.frontier,
            self.pg.initial,
            self.pg.waiting,
            self.pg.retired,
            || {
                !self.stopped.load(Ordering::SeqCst)
                    && self.pg.supervision.is_none_or(supervision::Permit::current)
            },
        )
        .await?;
        #[cfg(test)]
        if committed {
            self.fixture.committed.fetch_add(1, Ordering::SeqCst);
            if self.fixture.discard_successful_reply.swap(false, Ordering::SeqCst) {
                return Err(sqlx::Error::Protocol("fixture discarded reply AFTER actual native promotion COMMIT".into()).into());
            }
        }
        Ok(committed)
    }
    async fn reread(&self) -> Result<guarded::Durable, WorkerError> {
        #[cfg(test)]
        self.fixture.rereads.fetch_add(1, Ordering::SeqCst);
        let outcome = self.pg.reread().await?;
        if !matches!(
            outcome,
            guarded::Durable::Successor | guarded::Durable::Advanced
        ) {
            return Ok(outcome);
        }
        let cohort = native_store::slot_projections(self.pg.pool, &self.pg.lease.owner_id).await?;
        let Some(active) = cohort.active.into_iter().find(|active| {
            active.slot.slot_id == self.pg.lease.slot_id
                && active.slot.generation_id == self.pg.lease.generation_id
        }) else {
            return Ok(guarded::Durable::Lost);
        };
        let profile = engine::Profile::parse(active.slot)?;
        let declared = keys(&profile);
        let readiness: BTreeSet<_> = profile
            .slot
            .live_readiness
            .iter()
            .map(|ready| ready.instrument_key.clone())
            .collect();
        if readiness != declared
            || readiness.len() != profile.slot.live_readiness.len()
            || !profile
                .slot
                .live_readiness
                .iter()
                .any(|ready| ready.status == "ready")
            || profile
                .slot
                .live_readiness
                .iter()
                .any(|ready| !matches!(ready.status.as_str(), "ready" | "waiting"))
            || profile.slot.live_initialization.as_ref() != Some(&self.pg.lease.initialization)
        {
            return Err(invalid("native promotion successor full-scope readiness"));
        }
        for ready in &profile.slot.live_readiness {
            let progress = native_store::load_progress(
                self.data_pool,
                profile.slot.generation_id,
                &ready.instrument_key,
            )
            .await?;
            if ready.status == "ready" {
                let progress = progress
                    .ok_or_else(|| invalid("native promotion successor progress missing"))?;
                let checkpoint = continuous::get_adaptive_checkpoint(
                    self.data_pool,
                    profile.slot.slot_id,
                    &ready.instrument_key,
                )
                .await?;
                if checkpoint.as_ref().is_none_or(|checkpoint| {
                    checkpoint.generation_id != profile.slot.generation_id
                        || checkpoint.state != progress.checkpoint(profile.slot.generation_id)
                }) {
                    return Err(invalid("native promotion successor projection changed"));
                }
                drop(
                    reference(
                        self.data_pool,
                        &profile.slot,
                        &profile.params,
                        &ready.instrument_key,
                        &progress,
                        "active",
                    )
                    .await?,
                );
            } else if let Some(progress) = progress {
                drop(
                    reference(
                        self.data_pool,
                        &profile.slot,
                        &profile.params,
                        &ready.instrument_key,
                        &progress,
                        "pending",
                    )
                    .await?,
                );
            }
        }
        Ok(outcome)
    }
}
impl AdaptiveLiveRuntime {
    pub(in crate::adaptive::runtime) async fn native_promotion_tick(
        &mut self,
        pool: &PgPool,
        data_pool: &PgPool,
        client: &MarketDataClient,
        catalog: &[CatalogInstrument],
        frontier: i64,
        stopped: &AtomicBool,
    ) -> Result<(), WorkerError> {
        if self.native_hot_promotion_tick(pool, data_pool, client, frontier, stopped).await? {
            return Ok(());
        }
        let Some(owner) = self.warmup.as_mut().filter(|owner| owner.native.is_some()) else {
            return Ok(());
        };
        if stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        owner.supervisor.permit().check()?;
        owner.lease = owner.supervisor.permit().confirmed_lease(&owner.lease)?;
        // Full scope or no promotion. Large/slow scopes fail closed instead of
        // promoting a prefix. TODO: incremental verified scan before widening
        // capacity acceptance; it must retain metadata only, never full frames.
        let Some(barrier) = (match tokio::time::timeout(
            WARMUP_TIME_SLICE,
            barrier(owner, pool, data_pool, client, catalog, frontier, stopped),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => return Ok(()),
        }) else {
            return Ok(());
        };
        owner.supervisor.permit().check()?;
        if stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        if !native_store::pending_lease_current(pool, &owner.lease)
            .await
            .map_err(|error| shared_control("native_promotion_fence", error))?
            || !live::report_warmup(pool, &owner.lease, "ready", Some(frontier), None).await?
        {
            return Err(WorkerError::WarmupControl(
                WarmupControlOutcome::RenewalRejected,
            ));
        }
        let store = NativePromotion {
            pg: guarded::PgPromotion {
                pool,
                lease: &owner.lease,
                predecessor: owner.pending.expected_active_generation_id,
                expected: &barrier.expected,
                frontier,
                initial: &barrier.initial,
                waiting: &barrier.waiting,
                retired: &barrier.retired,
                supervision: Some(owner.supervisor.permit()),
            },
            data_pool,
            stopped,
            #[cfg(test)]
            fixture: owner.native.as_ref().unwrap().promotion_fixture.clone(),
        };
        let result = guarded::persist(&store).await;
        let mut fields = live::warmup_diagnostic_fields(&owner.lease);
        fields["stage"] = "native_promotion".into();
        fields["frontier"] = frontier.into();
        fields["ready_instruments"] = barrier.initial.len().into();
        fields["outcome"] = match &result {
            Ok(guarded::Outcome::Adopt) => "adopted",
            Ok(guarded::Outcome::Rebuild) => "committed_rebuild",
            Ok(guarded::Outcome::Lost) => "lost",
            Ok(guarded::Outcome::Retry) => "retry",
            Err(_) => "error",
        }
        .into();
        if let Err(error) = &result {
            fields["error_code"] = diagnostics::error_code(error).into();
        }
        lifecycle::emit(
            if result.is_err() {
                Level::Error
            } else {
                Level::Info
            },
            "adaptive_native_promotion_finished",
            fields,
        );
        if !matches!(
            &result,
            Ok(guarded::Outcome::Adopt | guarded::Outcome::Rebuild)
        ) {
            self.check_supervision()?;
        }
        match result? {
            guarded::Outcome::Adopt | guarded::Outcome::Rebuild => {
                // Native Active holds only traversal metadata. Next tick loads
                // the same promoted durable bodies; no detector is reseeded.
                let mut owner = self.warmup.take().unwrap();
                owner.supervisor.stop().await?;
                self.native.clear();
            }
            guarded::Outcome::Lost => self.discard_warmup("native_promotion_fenced").await?,
            guarded::Outcome::Retry => {
                let owner = self.warmup.as_mut().unwrap();
                owner.barrier_attempts += 1;
                if owner.barrier_attempts >= 3 {
                    live::release_pending_warmup(pool, &owner.lease)
                        .await
                        .map_err(|error| shared_control("native_promotion_yield", error))?;
                    self.discard_warmup("native_promotion_barrier_retry_limit")
                        .await?;
                }
            }
        }
        Ok(())
    }
}
