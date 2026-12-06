//! Read-only native reconciliation; never calls persist(), attempt() or COMMIT.
//! Durable identity proves attribution only. Real source/body evidence is required.
use super::*;
use crate::{WorkerError, adaptive::runtime::promotion::Durable};
use std::collections::BTreeMap;
#[path = "../../../../../promotion/native_hot.rs"]
mod contract;

fn invalid(code: &str) -> WorkerError {
    WorkerError::Json(code.into())
}
fn failure(error: Failure) -> WorkerError {
    match error {
        Failure::Native(e) => e.into(),
        Failure::Proof(e) => invalid(&format!("strong_reread_proof:{e:?}")),
        Failure::Missing(code) => invalid(code),
    }
}
use writer::commit_identity::Reconciled;
fn comparable(mut value: Value, successor: bool) -> Value {
    // A committed claim is consumed, not renewed. Other slots may use the lane.
    // The durable exact identity, not the current global lane, binds its paid grant.
    if successor {
        value.as_object_mut().unwrap().remove("lane");
    }
    value
}
impl<F: Fn() -> bool + Send + Sync> Handoff<'_, '_, F> {
    fn check_intent(&self, i: &contract::Intent<'_>) -> Result<(), WorkerError> {
        if !std::ptr::eq(i.lease, &self.mapper.capture.lease)
            || i.predecessor != self.mapper.capture.old.generation_id
            || i.preparation != self.cut.preparation
            || i.watermark != self.cut.publication
            || i.prior_watermark != self.cut.prior_watermark
            || !std::ptr::eq(i.expected, self.expected.as_slice())
            || !std::ptr::eq(i.initial, self.initial.as_slice())
            || !std::ptr::eq(i.waiting, self.waiting.as_slice())
            || i.candidate_scope != &self.mapper.capture.new_keys
        {
            return Err(invalid("strong_reread_unrelated_intent"));
        }
        Ok(())
    }
    fn authority(&self, s: &Value) -> Result<bool, WorkerError> {
        let c = &self.mapper.capture;
        let scope = hash(
            &json!({"v":1,"old":[c.old.generation_id,s["old"]["spec"],s["old"]["result"]],
            "candidate":[c.lease.generation_id,s["candidate"]["spec"],s["candidate"]["result"]]}),
        )
        .map_err(WorkerError::from)?;
        // Capture hashes the typed initializer, not JSONB's object ordering.
        let initialization: [Option<live::LiveInitialization>; 2] =
            serde_json::from_value(json!([
                s["old"]["live_initialization"],
                s["candidate"]["live_initialization"]
            ]))
            .map_err(|e| invalid(&format!("strong_reread_initializer:{e}")))?;
        let init = hash(&json!(initialization)).map_err(WorkerError::from)?;
        let cohort = writer::commit_identity::hash(&json!([
            c.old.generation_id,
            s["old"]["study_id"],
            c.lease.generation_id,
            s["candidate"]["study_id"]
        ]))?;
        let original = writer::ActualEvidence::commit_bindings(self)?;
        Ok((self.mapper.current)()
            && !self.mapper.cancel.is_some_and(CancelToken::is_cancelled)
            && s["profile"]["id"] == c.lease.slot_id
            && s["profile"]["owner_id"] == c.lease.owner_id
            && s["profile"]["algorithm_id"] == "resistance_short"
            && s["profile"]["desired_running"] == true
            && s["profile"]["control_revision"] == c.lease.config_revision
            && s["control"]["desired_running"] == true
            && s["control"]["config_revision"] == c.lease.config_revision
            && s["control"]["config"]["adaptiveEnabled"] == true
            && s["liveEnabled"] == true
            && s["candidate"]["accepted"] == true
            && s["candidate"]["status"] == "completed"
            && s["candidate"]["live_init_attempts"] == c.lease.attempt
            && scope == original.scope
            && init == original.initializer
            && cohort == original.cohort
            && hash(&s["profile"]["native_activation"]).map_err(WorkerError::from)? == c.epoch_hash)
    }
    async fn assess_current(
        &self,
        slot: &ActiveAdaptiveSlot,
        key: &str,
        p: &store::Progress,
        authority: present::Authority<'_>,
        closed: i64,
    ) -> Result<present::ObservedAtW, WorkerError> {
        if p.head.next_open_unix < self.cut.publication || p.head.next_open_unix > closed {
            return Err(invalid("strong_reread_cursor_cut"));
        }
        let parts: Vec<_> = key.split('/').collect();
        if parts.len() != 3 {
            return Err(invalid("strong_reread_key"));
        }
        let instrument = Instrument {
            exchange: parts[0].into(),
            category: parts[1].into(),
            symbol: parts[2].into(),
        };
        let source = engine::MarketSource {
            client: self.mapper.client,
            instrument_id: p.instrument_id,
        };
        let observed = present::assess_present_one(
            self.mapper.pool,
            &source,
            authority,
            self.mapper.capture.epoch,
            instrument,
            p.head.next_open_unix,
            self.mapper.cancel,
            &self.mapper.current,
        )
        .await
        .map_err(WorkerError::from)?;
        let present::Outcome::Assessed(observed) = observed else {
            return Err(invalid(
                "strong_reread_actual_native_assessment_unavailable",
            ));
        };
        if observed.native.observation().progress() != p
            || observed.w != p.head.next_open_unix
            || slot.generation_id <= 0
        {
            return Err(invalid("strong_reread_native_progress_changed"));
        }
        Ok(observed)
    }
    async fn prove_predecessor(&self, s: &contract::Snapshot) -> Result<(), WorkerError> {
        if !s.native_facts["receipt"].is_null() || s.native_facts != self.snapshot {
            return Err(invalid("strong_reread_predecessor_not_exact"));
        }
        self.mapper
            .capture
            .current(self.mapper.pool)
            .await
            .map_err(WorkerError::from)?;
        for (key, side, m) in self.coverage.receipts() {
            let lease = self.mapper.paid_lease().map_err(failure)?;
            match (side, m.kind) {
                (Side::Incumbent, Kind::OldAbsent) => {
                    match store::scoped_absence::observe_scoped_absence(
                        self.mapper.pool,
                        &lease,
                        &self.mapper.capture.old,
                        self.mapper.capture.epoch,
                        key,
                        store::scoped_absence::Side::Incumbent,
                    )
                    .await?
                    {
                        store::scoped_absence::Read::Observed(fact)
                            if !fact.old_member() && fact.new_member() => {}
                        _ => return Err(invalid("strong_reread_actual_old_absence")),
                    }
                }
                (Side::Incumbent, Kind::OldThroughW)
                | (Side::Candidate, Kind::ReadyAtW | Kind::Waiting) => {
                    let old = side == Side::Incumbent;
                    let slot = if old {
                        &self.mapper.capture.old
                    } else {
                        &self.mapper.capture.candidate
                    };
                    let p = progress(&s.native_facts[if old { "old" } else { "candidate" }], key)
                        .map_err(failure)?
                        .ok_or_else(|| invalid("strong_reread_present_progress_missing"))?;
                    if !matches_head(m, &p).map_err(failure)?
                        || p.head.next_open_unix != self.cut.publication
                    {
                        return Err(invalid("strong_reread_cached_head_mismatch"));
                    }
                    let authority = if old {
                        present::Authority::OldReady(slot)
                    } else {
                        present::Authority::Candidate {
                            lease: &lease,
                            slot,
                        }
                    };
                    let observed = self
                        .assess_current(slot, key, &p, authority, s.closed_minute)
                        .await?;
                    match (m.kind, observed.native.disposition()) {
                        (
                            Kind::OldThroughW,
                            engine::Disposition::Ready | engine::Disposition::Waiting { .. },
                        )
                        | (Kind::ReadyAtW, engine::Disposition::Ready) => {}
                        (
                            Kind::Waiting,
                            engine::Disposition::Waiting {
                                score,
                                divergence_gate,
                            },
                        ) if m.reason.as_deref()
                            == Some(format!("native:{score:?}:{divergence_gate:?}").as_str()) => {}
                        _ => return Err(invalid("strong_reread_predecessor_science_changed")),
                    }
                }
                _ => {
                    return Err(invalid(
                        "strong_reread_old_waiting_or_first_admission_unsupported",
                    ));
                }
            }
        }
        self.mapper
            .capture
            .current(self.mapper.pool)
            .await
            .map_err(WorkerError::from)?;
        Ok(())
    }
    async fn prove_successor(
        &self,
        s: &contract::Snapshot,
        exact: bool,
    ) -> Result<(), WorkerError> {
        let c = &self.mapper.capture;
        let expected = writer::commit_identity::expected(
            &writer::ActualEvidence::intent(self),
            &self.snapshot["profile"]["native_activation"],
            writer::ActualEvidence::commit_bindings(self)?,
        )?;
        if s.native_facts["receipt"] != expected {
            return Err(invalid(
                "strong_reread_exact_committed_identity_missing_or_other_attempt",
            ));
        }
        if s.native_facts["candidate"]["live_init_status"] != "active"
            || !s.native_facts["candidate"]["live_init_deadline"].is_null()
            || s.native_facts["lane"]["generation_id"] == c.lease.generation_id
        {
            return Err(invalid("strong_reread_successor_not_active_or_reclaimed"));
        }
        let cohort = store::slot_projections(self.mapper.pool, &c.lease.owner_id).await?;
        let slot = cohort
            .active
            .into_iter()
            .find(|p| {
                p.slot.slot_id == c.lease.slot_id && p.slot.generation_id == c.lease.generation_id
            })
            .ok_or_else(|| invalid("strong_reread_actual_successor_cohort_missing"))?
            .slot;
        if slot.config_revision != c.lease.config_revision
            || slot.live_initialization.as_ref() != Some(&c.lease.initialization)
            || keys(&slot).map_err(WorkerError::from)? != c.new_keys
        {
            return Err(invalid("strong_reread_actual_successor_binding"));
        }
        let mut wanted_refs = BTreeSet::new();
        for r in &s.readiness {
            let p = progress(&s.native_facts["candidate"], &r.instrument_key)
                .map_err(failure)?
                .ok_or_else(|| invalid("strong_reread_waiting_absence_not_proof"))?;
            let ready = r.status == "ready";
            let role = if ready { "active" } else { "pending" };
            if !referenced(
                &s.native_facts,
                &r.instrument_key,
                role,
                c.lease.generation_id,
                &p,
            ) || p.head.next_open_unix < r.publication_floor_close_unix
            {
                return Err(invalid("strong_reread_actual_successor_ref_floor"));
            }
            let authority = if ready {
                present::Authority::OldReady(&slot)
            } else {
                present::Authority::OldWaiting(&slot)
            };
            let observed = self
                .assess_current(&slot, &r.instrument_key, &p, authority, s.closed_minute)
                .await?;
            match observed.native.disposition() {
                engine::Disposition::Ready => {
                    if exact && !ready {
                        return Err(invalid("strong_reread_exact_waiting_changed"));
                    }
                }
                engine::Disposition::Waiting {
                    score,
                    divergence_gate,
                } => {
                    if exact
                        && (ready
                            || r.reason.as_deref()
                                != Some(format!("native:{score:?}:{divergence_gate:?}").as_str()))
                    {
                        return Err(invalid("strong_reread_exact_science_changed"));
                    }
                }
                _ => return Err(invalid("strong_reread_unobserved_or_catchup_unsupported")),
            }
            wanted_refs.insert((r.instrument_key.clone(), role.to_string(), p.head.id));
        }
        let refs = s.native_facts["refs"]
            .as_array()
            .ok_or_else(|| invalid("strong_reread_refs_shape"))?;
        if refs.len() != wanted_refs.len()
            || refs.iter().any(|r| {
                !wanted_refs.contains(&(
                    r["instrument_key"].as_str().unwrap_or("").into(),
                    r["role"].as_str().unwrap_or("").into(),
                    r["state_id"].as_i64().unwrap_or(-1),
                ))
            })
        {
            return Err(invalid("strong_reread_unrelated_or_old_references"));
        }
        Ok(())
    }
    /// Observation only. PredecessorCurrent is deliberately not Durable::Predecessor
    /// at this boundary, so it cannot drive persist()'s automatic second attempt.
    pub(in crate::adaptive::runtime::native::promotion) async fn reconcile_no_retry(
        &self,
    ) -> Result<Reconciled, WorkerError> {
        let c = &self.mapper.capture;
        let i = contract::Intent {
            lease: &c.lease,
            predecessor: c.old.generation_id,
            preparation: self.cut.preparation,
            watermark: self.cut.publication,
            prior_watermark: self.cut.prior_watermark,
            candidate_scope: &c.new_keys,
            expected: &self.expected,
            initial: &self.initial,
            waiting: &self.waiting,
        };
        Ok(match contract::reread(self, &i).await? {
            Durable::Successor => Reconciled::ExactSuccessor,
            Durable::Advanced => Reconciled::AdvancedSuccessor,
            Durable::Predecessor => Reconciled::PredecessorCurrent,
            Durable::Lost => Reconciled::Lost,
            Durable::Conflict => Reconciled::Conflict,
        })
    }
}
impl<F: Fn() -> bool + Send + Sync> contract::NativeFacts for Handoff<'_, '_, F> {
    async fn read_actual(
        &self,
        i: &contract::Intent<'_>,
    ) -> Result<contract::Snapshot, WorkerError> {
        self.check_intent(i)?;
        let read = snapshot(self.mapper.pool, &self.mapper.capture)
            .await
            .map_err(WorkerError::from)?;
        let s = &read.body;
        let c = &self.mapper.capture;
        let current = self.authority(s)?;
        let paid = s["lane"]["slot_id"] == c.lease.slot_id
            && s["lane"]["generation_id"] == c.lease.generation_id
            && s["lane"]["lease_owner"] == c.lease.worker
            && s["lane"]["lease_token"] == c.lease.token
            && s["lane"]["lease_alive"] == true
            && s["candidate"]["live_init_attempts"] == c.lease.attempt
            && s["candidate"]["deadline_unix"] == c.lease.attempt_deadline_unix
            && s["candidate"]["deadline_alive"] == true
            && s["candidate"]["live_init_status"] == "running";
        let readiness = serde_json::from_value(s["candidate"]["live_readiness"].clone())
            .map_err(|e| invalid(&format!("strong_reread_readiness:{e}")))?;
        let initialization = if s["candidate"]["live_initialization"].is_null() {
            None
        } else {
            Some(
                serde_json::from_value(s["candidate"]["live_initialization"].clone())
                    .map_err(|e| invalid(&format!("strong_reread_initializer:{e}")))?,
            )
        };
        let mut checkpoints = BTreeMap::new();
        for r in s["checkpoints"]
            .as_array()
            .ok_or_else(|| invalid("strong_reread_checkpoints_shape"))?
        {
            let key = r["instrument_key"]
                .as_str()
                .ok_or_else(|| invalid("strong_reread_checkpoint_key"))?
                .to_string();
            let row = setups_db::continuous::AdaptiveCheckpoint {
                generation_id: r["generation_id"]
                    .as_i64()
                    .ok_or_else(|| invalid("strong_reread_checkpoint_generation"))?,
                state: r["state"].clone(),
            };
            if checkpoints.insert(key, row).is_some() {
                return Err(invalid("strong_reread_duplicate_checkpoint"));
            }
        }
        Ok(contract::Snapshot {
            controller_current: current,
            paid_predecessor_current: paid,
            active: s["slot"]["active_generation_id"].as_i64(),
            pending: s["slot"]["pending_generation_id"].as_i64(),
            watermark: s["slot"]["live_watermark"].as_i64(),
            initialization,
            candidate_scope: c.new_keys.clone(),
            readiness,
            checkpoints,
            native_facts: read.body,
            closed_minute: read.closed,
        })
    }
    async fn verify_actual(
        &self,
        i: &contract::Intent<'_>,
        s: &contract::Snapshot,
        shape: contract::Shape,
    ) -> Result<(), WorkerError> {
        self.check_intent(i)?;
        if !self.authority(&s.native_facts)? || contract::inspect_shape(i, s)? != shape {
            return Err(invalid("strong_reread_authority_or_shape_changed"));
        }
        for (_, _, m) in self.coverage.receipts() {
            self.mapper.clauses(m).await.map_err(failure)?;
        }
        let successor = match shape {
            contract::Shape::NeedsExactSuccessorProof => {
                self.prove_successor(s, true).await?;
                true
            }
            contract::Shape::NeedsAdvancedSuccessorProof => {
                self.prove_successor(s, false).await?;
                true
            }
            contract::Shape::NeedsExactPredecessorProof => {
                self.prove_predecessor(s).await?;
                false
            }
            _ => return Err(invalid("strong_reread_invalid_proof_request")),
        };
        let after = snapshot(self.mapper.pool, &self.mapper.capture)
            .await
            .map_err(WorkerError::from)?;
        if !self.authority(&after.body)?
            || comparable(after.body, successor) != comparable(s.native_facts.clone(), successor)
        {
            return Err(invalid(
                "strong_reread_actual_facts_changed_during_verification",
            ));
        }
        Ok(())
    }
}
