//! Epoch-native production caller. The legacy controller/validator is untouched.
use super::*;
use setups_db::continuous::live::native_hot::{CommitOutcome, commit_identity::Reconciled};

/// Warmup-owned metadata only, never native bodies, remote leases or credit.
/// One fixed W and explicit two-pass verification; teardown drops the ledger.
pub(in crate::adaptive::runtime::native) struct HotPreparation {
    accumulator: proof::Accumulator,
    revalidating: bool,
    w: i64,
}

/// Exactly one write attempt, followed only by scientific read-only recovery.
/// In particular PredecessorCurrent is never passed to guarded::persist().
async fn commit_once<F: Fn() -> bool + Send + Sync>(
    handoff: &proof::Handoff<'_, '_, F>,
    #[cfg(test)] fixture: &Fixture,
) -> Result<Reconciled, WorkerError> {
    #[cfg(test)]
    fixture.attempts.fetch_add(1, Ordering::SeqCst);
    let outcome = handoff.commit().await;
    #[cfg(test)]
    let outcome = {
        let callback = fixture.after_hot_attempt.lock().unwrap().take();
        if let Some(callback) = callback {
            callback.await;
        }
        if matches!(outcome, CommitOutcome::Committed) {
            fixture.committed.fetch_add(1, Ordering::SeqCst);
            if fixture
                .discard_successful_reply
                .swap(false, Ordering::SeqCst)
            {
                CommitOutcome::NeedsStrongReread(
                    sqlx::Error::Protocol("fixture discarded real hot COMMIT response".into())
                        .into(),
                )
            } else {
                outcome
            }
        } else {
            outcome
        }
    };
    match outcome {
        CommitOutcome::Committed => Ok(Reconciled::ExactSuccessor),
        CommitOutcome::Rejected => Ok(Reconciled::Conflict),
        CommitOutcome::Unverified(error) => {
            Err(invalid(&format!("native_hot_unverified:{error:?}")))
        }
        CommitOutcome::NeedsStrongReread(_) => {
            #[cfg(test)]
            fixture.rereads.fetch_add(1, Ordering::SeqCst);
            handoff.reconcile_no_retry().await
        }
    }
}
impl AdaptiveLiveRuntime {
    pub(super) async fn native_hot_promotion_tick(
        &mut self,
        pool: &PgPool,
        data_pool: &PgPool,
        client: &MarketDataClient,
        w: i64,
        stopped: &AtomicBool,
    ) -> Result<bool, WorkerError> {
        let Some(owner) = self.warmup.as_mut().filter(|o| o.native.is_some()) else {
            return Ok(false);
        };
        if owner.native.as_ref().unwrap().hot_attempted {
            return Ok(true);
        }
        if stopped.load(Ordering::SeqCst) {
            return Ok(true);
        }
        let raw:Option<Value>=sqlx::query_scalar("select native_activation from adaptive_profiles where id=$1 and owner_id=$2 and control_revision=$3")
            .bind(owner.lease.slot_id).bind(&owner.lease.owner_id).bind(owner.lease.config_revision).fetch_optional(pool).await?.flatten();
        let Some(raw) = raw else { return Ok(false) };
        let epoch: continuous::profiles::native_activation::NativeActivationEpoch =
            serde_json::from_value(raw).map_err(|e| invalid(&format!("native_hot_epoch:{e}")))?;
        epoch
            .validate(owner.lease.config_revision)
            .map_err(|_| invalid("native_hot_epoch_binding"))?;
        // This adapter owns hot replacement only. An original cold first
        // admission still uses the unchanged existing controller; it cannot
        // construct this hot Handoff or gain v2 reread authority.
        let Some(old) = owner.pending.expected_active_generation_id else {
            return Ok(false);
        };
        owner.supervisor.permit().check()?;
        owner.lease = owner.supervisor.permit().confirmed_lease(&owner.lease)?;
        let permit = owner.supervisor.permit();
        let previous = owner.native.as_mut().unwrap().hot_preparation.take();
        let w = previous.as_ref().map_or(w, |p| p.w);
        let capture =
            proof::Capture::load(data_pool, owner.lease.clone(), old, epoch.epoch_revision, w)
                .await?;
        let mut preparation = match previous {
            Some(p) => {
                capture
                    .check_accumulator(&p.accumulator)
                    .map_err(|e| invalid(&format!("native_hot_binding:{e:?}")))?;
                p
            }
            None => HotPreparation {
                accumulator: capture
                    .accumulator(16 * 1024 * 1024)
                    .map_err(|e| invalid(&format!("native_hot_budget:{e:?}")))?,
                revalidating: false,
                w,
            },
        };
        let mut mapper = proof::Mapper::new(capture, data_pool, client, None, || {
            !stopped.load(Ordering::SeqCst) && permit.current()
        }).with_lease_owner(permit.clone())
            .map_err(|e| invalid(&format!("native_hot_owner:{e:?}")))?;
        let started = Instant::now();
        let mut complete = false;
        for _ in 0..IO_CONCURRENCY {
            permit.check()?;
            let left = WARMUP_TIME_SLICE.saturating_sub(started.elapsed());
            if left.is_zero() {
                break;
            }
            let finished = {
                let unit = preparation.accumulator.next();
                if let Some(unit) = unit {
                    match tokio::time::timeout(left, proof::verify_one(unit, &mut mapper)).await {
                        Ok(result) => {
                            result.map_err(|e| invalid(&format!("native_hot_unit:{e:?}")))?
                        }
                        Err(_) => {
                            #[cfg(test)]
                            owner
                                .native
                                .as_ref()
                                .unwrap()
                                .promotion_fixture
                                .hot_preparation_timeout
                                .store(true, Ordering::SeqCst);
                            break;
                        }
                    }
                    false
                } else {
                    true
                }
            };
            if finished && preparation.revalidating {
                complete = true;
                break;
            } else if finished {
                preparation
                    .accumulator
                    .begin_revalidation()
                    .map_err(|e| invalid(&format!("native_hot_revalidation:{e:?}")))?;
                preparation.revalidating = true;
            }
        }
        if !complete {
            owner.native.as_mut().unwrap().hot_preparation = Some(preparation);
            return Ok(true);
        }
        let accumulator = preparation.accumulator;
        let handoff = mapper
            .handoff(&accumulator)
            .await
            .map_err(|e| invalid(&format!("native_hot_handoff:{e:?}")))?;
        owner.native.as_mut().unwrap().hot_attempted = true;
        let result = commit_once(
            &handoff,
            #[cfg(test)]
            &owner.native.as_ref().unwrap().promotion_fixture,
        )
        .await;
        #[cfg(test)]
        if let Ok(value) = &result {
            *owner
                .native
                .as_ref()
                .unwrap()
                .promotion_fixture
                .hot_reconciled
                .lock()
                .unwrap() = Some(*value);
        }
        let mut fields = live::warmup_diagnostic_fields(&owner.lease);
        fields["stage"] = "native_hot_reconcile".into();
        fields["outcome"] = match &result {
            Ok(v) => format!("{v:?}"),
            Err(_) => "unverified_held_no_retry".into(),
        }
        .into();
        if let Err(error) = &result {
            fields["error_code"] = diagnostics::error_code(error).into();
            // Keep the invariant code, never the serialized payload or driver message.
            let reason = match error {
                WorkerError::NativeAdaptive(native) => match native.as_ref() {
                    engine::Error::Invalid(code) => *code,
                    engine::Error::SourceChanged => "source_changed",
                    engine::Error::Sqlx(sqlx::Error::PoolTimedOut) => "pool_timeout",
                    engine::Error::State(_) => "native_state",
                    engine::Error::Detector(_) => "native_detector",
                    engine::Error::Replay(_) => "native_replay",
                    engine::Error::Market(_) => "native_market",
                    engine::Error::Carrier(_) => "native_carrier",
                    _ => diagnostics::error_code(error),
                },
                WorkerError::Json(message) if message.starts_with("strong_reread_") => {
                    message.split(':').next().unwrap_or("strong_reread_invalid")
                }
                _ => diagnostics::error_code(error),
            };
            fields["reason"] = reason.into();
            #[cfg(test)]
            {
                let fixture = &owner.native.as_ref().unwrap().promotion_fixture;
                *fixture.hot_error.lock().unwrap() = Some(reason.to_owned());
            }
        }
        lifecycle::emit(
            if result.is_err() {
                Level::Warn
            } else {
                Level::Info
            },
            "adaptive_native_hot_promotion_finished",
            fields,
        );
        drop(handoff);
        drop(mapper);
        drop(accumulator);
        match result {
            Ok(Reconciled::ExactSuccessor | Reconciled::AdvancedSuccessor) => {
                let mut owner = self.warmup.take().unwrap();
                owner.supervisor.stop().await?;
                self.native.clear();
            }
            Ok(Reconciled::Lost) => self.discard_warmup("native_hot_reconcile_lost").await?,
            // Both are observations, not retry/credit permission. The warmup
            // owns this one-bit hold until its existing lifecycle releases it.
            Ok(Reconciled::PredecessorCurrent | Reconciled::Conflict) | Err(_) => {}
        }
        Ok(true)
    }
}
