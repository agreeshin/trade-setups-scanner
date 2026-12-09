//! Supported hot-only bridge. Opaque native coverage is NOT write/ACK authority.
//! Source RPCs occur before locks; final locked check is exact local facts only.
#[path = "hot_handoff/strong_reread.rs"]
mod strong_reread;
use super::super::Coverage;
use super::*;
use serde_json::{Value, json};
use setups_db::continuous::live::native_hot as writer;
use sqlx::{Postgres, Transaction};
use std::{future::Future, pin::Pin};

struct Snapshot {
    body: Value,
    closed: i64,
}
async fn snapshot_in(
    tx: &mut Transaction<'_, Postgres>,
    c: &Capture,
) -> Result<Snapshot, setups_db::DbError> {
    let row=sqlx::query(r#"
    select jsonb_build_object(
      'profile',(select to_jsonb(x) from (select id,owner_id,algorithm_id,desired_running,control_revision,accepted_generation_id,
        case when octet_length(native_activation::text)<=2048 then native_activation end native_activation
        from adaptive_profiles where id=$2 and owner_id=$1) x),
      'control',(select to_jsonb(x) from (select id,desired_running,config_revision,
        case when octet_length(config::text)<=4096 then config end config from adaptive_live_controls where id=$2 and owner_id=$1) x),
      'slot',(select to_jsonb(x) from (select id,active_generation_id,pending_generation_id,pending_status,readiness_frontier,live_watermark
        from continuous_slots where id=$2 and owner_id=$1 and algorithm_id='resistance_short') x),
      'old',(select to_jsonb(x) from (select id,study_id,accepted,status,live_init_status,live_initialization,
        case when octet_length(spec::text)+coalesce(octet_length(result::text),0)+octet_length(live_readiness::text)<=16777216 then spec end spec,
        case when octet_length(spec::text)+coalesce(octet_length(result::text),0)+octet_length(live_readiness::text)<=16777216 then result end result,
        case when octet_length(live_readiness::text)<=4194304 then live_readiness end live_readiness
        from continuous_generations where id=$3 and owner_id=$1 and slot_id=$2 and algorithm_id='resistance_short') x),
      'candidate',(select to_jsonb(x) from (select id,study_id,accepted,status,live_init_status,live_init_attempts,live_init_deadline,live_initialization,
        extract(epoch from live_init_deadline)::bigint deadline_unix,live_init_deadline>clock_timestamp() deadline_alive,
        case when octet_length(spec::text)+coalesce(octet_length(result::text),0)+octet_length(live_readiness::text)<=16777216 then spec end spec,
        case when octet_length(spec::text)+coalesce(octet_length(result::text),0)+octet_length(live_readiness::text)<=16777216 then result end result,
        case when octet_length(live_readiness::text)<=4194304 then live_readiness end live_readiness
        from continuous_generations where id=$4 and owner_id=$1 and slot_id=$2 and algorithm_id='resistance_short') x),
      'checkpoints',coalesce((select jsonb_agg(to_jsonb(x)) from (select instrument_key,generation_id,
        case when octet_length(state::text)<=16384 then state end state from adaptive_live_checkpoints
        where slot_id=$2 order by instrument_key limit 2001) x),'[]'::jsonb),
      'heads',coalesce((select jsonb_agg(to_jsonb(x)) from (select id,sequence,identity_hash,checksum,next_open_unix,instrument_key,generation_key
        from resistance_live_states where owner_id=$1 and lane_key='adaptive:'||$2::text and not retired
        and generation_key in ('adaptive:'||$3::text,'adaptive:'||$4::text) order by id limit 3001) x),'[]'::jsonb),
      'refs',coalesce((select jsonb_agg(to_jsonb(x)) from (select instrument_key,role,state_id from resistance_live_references
        where owner_id=$1 and lane_key='adaptive:'||$2::text order by instrument_key,role limit 4001) x),'[]'::jsonb),
      'receipt',(select to_jsonb(r) from adaptive_native_hot_commit_identity r where r.generation_id=$4),
      'lane',(select to_jsonb(x) from (select slot_id,generation_id,lease_owner,lease_token,lease_until>clock_timestamp() lease_alive from adaptive_live_warmup_lane where id=1) x),
      'liveEnabled',(select value->'enabled' from settings where key='live')
    ) body, (floor(extract(epoch from clock_timestamp())/60)::bigint*60)::bigint closed
    "#).bind(&c.lease.owner_id).bind(c.lease.slot_id).bind(c.old.generation_id).bind(c.lease.generation_id).fetch_one(&mut **tx).await?;
    let body: Value = row.try_get("body")?;
    if serde_json::to_vec(&body)
        .map_err(|e| setups_db::DbError::Json(format!("hot_handoff_snapshot_json: {e}")))?
        .len()
        > 16 * 1024 * 1024
    {
        return Err(setups_db::DbError::Json(
            "hot_handoff_snapshot_budget".into(),
        ));
    }
    for (field, limit) in [("checkpoints", 2000), ("heads", 3000), ("refs", 4000)] {
        if body[field].as_array().is_none_or(|a| a.len() > limit) {
            return Err(setups_db::DbError::Json("hot_handoff_snapshot_rows".into()));
        }
    }
    Ok(Snapshot {
        body,
        closed: row.try_get("closed")?,
    })
}
async fn snapshot(pool: &PgPool, c: &Capture) -> Result<Snapshot, engine::Error> {
    let mut tx = pool.begin().await?;
    let result = snapshot_in(&mut tx, c).await.map_err(engine::Error::from)?;
    tx.commit().await?;
    Ok(result)
}
fn need(code: &'static str) -> Failure {
    Failure::Missing(code)
}
fn progress(g: &Value, key: &str) -> Result<Option<store::Progress>, Failure> {
    let entries = g["live_readiness"]
        .as_array()
        .ok_or_else(|| need("hot_handoff_metadata_unavailable"))?;
    let rows: Vec<_> = entries
        .iter()
        .filter(|e| e["instrumentKey"] == key)
        .collect();
    if rows.len() > 1 {
        return Err(need("hot_handoff_duplicate_member"));
    }
    let Some(value) = rows
        .first()
        .and_then(|e| e.get("nativeProgress"))
        .filter(|v| !v.is_null())
    else {
        return Ok(None);
    };
    let p: store::Progress =
        serde_json::from_value(value.clone()).map_err(|_| invalid("hot_handoff_progress"))?;
    p.validate().map_err(engine::Error::from)?;
    Ok(Some(p))
}
fn matches_head(m: &Metadata, p: &store::Progress) -> Result<bool, Failure> {
    let Some(h) = &m.head else {
        return Ok(false);
    };
    Ok(h.id == p.head.id
        && h.sequence == p.head.sequence
        && h.next_open == p.head.next_open_unix
        && h.identity == hex(&p.head.identity_hash)?
        && h.checksum == hex(&p.head.checksum)?)
}
fn referenced(s: &Value, key: &str, role: &str, generation: i64, p: &store::Progress) -> bool {
    s["refs"].as_array().is_some_and(|r| {
        r.iter()
            .any(|r| r["instrument_key"] == key && r["role"] == role && r["state_id"] == p.head.id)
    }) && s["heads"].as_array().is_some_and(|h| {
        h.iter().any(|h| {
            h["instrument_key"] == key
                && h["generation_key"] == format!("adaptive:{generation}")
                && h["id"] == p.head.id
                && h["sequence"] == p.head.sequence
                && h["identity_hash"] == p.head.identity_hash
                && h["checksum"] == p.head.checksum
                && h["next_open_unix"] == p.head.next_open_unix
        })
    })
}

pub(in crate::adaptive::runtime::native::promotion) struct Handoff<'a, 'env, F: Fn() -> bool> {
    mapper: &'a Mapper<'env, F>,
    coverage: Coverage<'a>,
    snapshot: Value,
    cut: writer::Cut,
    expected: Vec<live::CheckpointExpectation>,
    initial: Vec<live::InitialAdaptiveCheckpoint>,
    waiting: Vec<live::WaitingInstrument>,
    retired: Vec<live::WaitingInstrument>,
}
impl<'env, F: Fn() -> bool + Send + Sync> Mapper<'env, F> {
    pub(in crate::adaptive::runtime::native::promotion) async fn handoff<'a>(
        &'a mut self,
        a: &'a Accumulator,
    ) -> Result<Handoff<'a, 'env, F>, Failure> {
        let coverage = self.checked_coverage(a).await?;
        self.check()?;
        let read = snapshot(self.pool, &self.capture).await?;
        let s = &read.body;
        let c = &self.capture;
        let expected_scope = hash(
            &json!({"v":1,"old":[c.old.generation_id,s["old"]["spec"],s["old"]["result"]],
            "candidate":[c.lease.generation_id,s["candidate"]["spec"],s["candidate"]["result"]]}),
        )?;
        if expected_scope != c.binding.scope {
            return Err(need("hot_handoff_actual_scope_changed"));
        }
        // Match Capture's typed projection; JSONB has a different object order.
        let actual_initialization: [Option<live::LiveInitialization>; 2] =
            serde_json::from_value(json!([
                s["old"]["live_initialization"],
                s["candidate"]["live_initialization"]
            ]))
            .map_err(|_| invalid("hot_handoff_initializer_decode"))?;
        if hash(&json!(actual_initialization))? != c.binding.initializer {
            return Err(need("hot_handoff_actual_initializer_changed"));
        }
        if hash(&s["profile"]["native_activation"])? != c.epoch_hash {
            return Err(need("hot_handoff_actual_epoch_changed"));
        }
        if s["profile"]["control_revision"] != c.lease.config_revision
            || s["profile"]["accepted_generation_id"] != c.lease.generation_id
            || s["profile"]["desired_running"] != true
            || s["control"]["desired_running"] != true
            || s["control"]["config_revision"] != c.lease.config_revision
            || s["control"]["config"]["adaptiveEnabled"] != true
            || s["slot"]["active_generation_id"] != c.old.generation_id
            || s["slot"]["pending_generation_id"] != c.lease.generation_id
            || s["slot"]["pending_status"] != "ready"
            || s["slot"]["readiness_frontier"] != c.binding.f
            || s["old"]["live_init_status"] != "active"
            || s["candidate"]["live_init_status"] != "running"
            || s["liveEnabled"] != true
        {
            return Err(need("hot_handoff_actual_owner_cohort_changed"));
        }
        let epoch: NativeActivationEpoch =
            serde_json::from_value(s["profile"]["native_activation"].clone())
                .map_err(|_| invalid("hot_handoff_epoch"))?;
        epoch
            .validate(c.lease.config_revision)
            .map_err(|_| invalid("hot_handoff_epoch"))?;
        let prior = s["slot"]["live_watermark"]
            .as_i64()
            .ok_or_else(|| need("hot_handoff_first_admission_unsupported"))?;
        let cut = writer::Cut {
            preparation: c.binding.f,
            publication: c.binding.w,
            activation_floor: epoch.publication_floor_close_unix,
            prior_watermark: prior,
            verified_closed_minute: read.closed,
        };
        if cut.publication < prior
            || cut.publication < cut.activation_floor
            || cut.publication > read.closed
        {
            return Err(need("hot_handoff_invalid_actual_cut"));
        }
        let mut expected = Vec::new();
        let mut initial = Vec::new();
        let mut waiting = Vec::new();
        let mut retired = Vec::new();
        let mut seen_refs = BTreeSet::new();
        let mut seen_checkpoints = BTreeSet::new();
        for (key, side, m) in coverage.receipts() {
            let checkpoint = s["checkpoints"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["instrument_key"] == key);
            match (side, m.kind) {
                (Side::Incumbent, Kind::OldAbsent) => {
                    if c.old_keys.contains(key)
                        || !c.new_keys.contains(key)
                        || checkpoint.is_some()
                        || s["old"]["live_readiness"]
                            .as_array()
                            .ok_or_else(|| need("hot_handoff_old_metadata"))?
                            .iter()
                            .any(|e| e["instrumentKey"] == key)
                        || s["heads"].as_array().unwrap().iter().any(|h| {
                            h["instrument_key"] == key
                                && h["generation_key"]
                                    == format!("adaptive:{}", c.old.generation_id)
                        })
                    {
                        return Err(need("hot_handoff_old_nonmember_conflict"));
                    }
                    expected.push(live::CheckpointExpectation {
                        instrument_key: key.into(),
                        checkpoint: None,
                    });
                    match store::scoped_absence::observe_scoped_absence(
                        self.pool,
                        &c.lease,
                        &c.old,
                        c.epoch,
                        key,
                        store::scoped_absence::Side::Incumbent,
                    )
                    .await
                    .map_err(engine::Error::from)?
                    {
                        store::scoped_absence::Read::Observed(fact)
                            if !fact.old_member() && fact.new_member() => {}
                        _ => return Err(need("hot_handoff_actual_old_absence_unavailable")),
                    }
                }
                (Side::Incumbent, Kind::OldThroughW) => {
                    let p = progress(&s["old"], key)?
                        .ok_or_else(|| need("hot_handoff_old_progress_missing"))?;
                    let row =
                        checkpoint.ok_or_else(|| need("hot_handoff_old_projection_missing"))?;
                    if !matches_head(m, &p)?
                        || p.head.next_open_unix != c.binding.w
                        || !referenced(s, key, "active", c.old.generation_id, &p)
                        || row["generation_id"] != c.old.generation_id
                        || row["state"] != p.checkpoint(c.old.generation_id)
                        || hash(&row["state"])? != m.projection
                    {
                        return Err(need("hot_handoff_old_exact_binding"));
                    }
                    if store::observe_referenced_resume(
                        self.pool,
                        store::ReferenceAuthority::Active(&c.old),
                        c.epoch,
                        key,
                        &p,
                    )
                    .await
                    .map_err(engine::Error::from)?
                    .is_none()
                    {
                        return Err(need("hot_handoff_actual_old_observation_unavailable"));
                    }
                    seen_checkpoints.insert(key.to_string());
                    seen_refs.insert((key.to_string(), "active".to_string(), p.head.id));
                    expected.push(live::CheckpointExpectation {
                        instrument_key: key.into(),
                        checkpoint: Some(setups_db::continuous::AdaptiveCheckpoint {
                            generation_id: c.old.generation_id,
                            state: row["state"].clone(),
                        }),
                    });
                    if !c.new_keys.contains(key) {
                        retired.push(live::WaitingInstrument {
                            instrument_key: key.into(),
                            reason: "not_in_candidate_scope".into(),
                        });
                    }
                }
                (Side::Candidate, Kind::ReadyAtW | Kind::Waiting) => {
                    let p = progress(&s["candidate"], key)?
                        .ok_or_else(|| need("hot_handoff_candidate_progress_missing"))?;
                    if !matches_head(m, &p)?
                        || p.head.next_open_unix != c.binding.w
                        || !referenced(s, key, "pending", c.lease.generation_id, &p)
                        || hash(&p.checkpoint(c.lease.generation_id))? != m.projection
                    {
                        return Err(need("hot_handoff_candidate_exact_binding"));
                    }
                    if store::observe_referenced_resume(
                        self.pool,
                        store::ReferenceAuthority::Pending(&c.lease),
                        c.epoch,
                        key,
                        &p,
                    )
                    .await
                    .map_err(engine::Error::from)?
                    .is_none()
                    {
                        return Err(need("hot_handoff_actual_candidate_observation_unavailable"));
                    }
                    seen_refs.insert((key.to_string(), "pending".to_string(), p.head.id));
                    if m.kind == Kind::ReadyAtW {
                        initial.push(live::InitialAdaptiveCheckpoint {
                            instrument_key: key.into(),
                            state: p.checkpoint(c.lease.generation_id),
                        });
                    } else {
                        waiting.push(live::WaitingInstrument {
                            instrument_key: key.into(),
                            reason: m
                                .reason
                                .as_ref()
                                .ok_or_else(|| need("hot_handoff_actual_waiting_reason"))?
                                .to_string(),
                        });
                    }
                }
                _ => return Err(need("hot_handoff_unsupported_old_waiting_or_missing_cut")),
            }
        }
        if initial.is_empty()
            || initial.len() + waiting.len() != c.new_keys.len()
            || expected.len() != c.old_keys.union(&c.new_keys).count()
            || s["checkpoints"].as_array().unwrap().len() != seen_checkpoints.len()
            || s["refs"].as_array().unwrap().len() != seen_refs.len()
            || s["refs"].as_array().unwrap().iter().any(|r| {
                !seen_refs.contains(&(
                    r["instrument_key"].as_str().unwrap_or("").into(),
                    r["role"].as_str().unwrap_or("").into(),
                    r["state_id"].as_i64().unwrap_or(-1),
                ))
            })
        {
            return Err(need("hot_handoff_full_union_mismatch"));
        }
        if snapshot(self.pool, &self.capture).await?.body != read.body {
            return Err(need("hot_handoff_snapshot_changed_during_fact_binding"));
        }
        self.capture.current(self.pool).await?;
        self.check()?;
        Ok(Handoff {
            mapper: self,
            coverage,
            snapshot: read.body,
            cut,
            expected,
            initial,
            waiting,
            retired,
        })
    }
}
impl<F: Fn() -> bool + Send + Sync> writer::ActualEvidence for Handoff<'_, '_, F> {
    type Failure = Failure;
    fn epoch_revision(&self) -> i64 {
        self.mapper.capture.epoch
    }
    fn commit_bindings(&self) -> Result<writer::commit_identity::Bindings, setups_db::DbError> {
        let c = &self.mapper.capture;
        Ok(writer::commit_identity::Bindings {
            scope: c.binding.scope,
            initializer: c.binding.initializer,
            cohort: writer::commit_identity::hash(&json!([
                c.old.generation_id,
                self.snapshot["old"]["study_id"],
                c.lease.generation_id,
                self.snapshot["candidate"]["study_id"]
            ]))?,
        })
    }
    fn intent(&self) -> writer::Intent<'_> {
        writer::Intent {
            fence: &self.mapper.capture.lease,
            predecessor: self.mapper.capture.old.generation_id,
            cut: self.cut,
            expected: &self.expected,
            initial: &self.initial,
            waiting: &self.waiting,
            retired: &self.retired,
        }
    }
    fn revalidate_unlocked<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<(), Failure>> + Send + 'a>> {
        Box::pin(async move {
            self.mapper.check()?;
            self.mapper.capture.current(self.mapper.pool).await?;
            if snapshot(self.mapper.pool, &self.mapper.capture).await?.body != self.snapshot {
                return Err(need("hot_handoff_local_facts_changed_before_source"));
            }
            for (_, _, m) in self.coverage.receipts() {
                self.mapper.clauses(m).await?;
            }
            self.mapper.check()?;
            self.mapper.capture.current(self.mapper.pool).await?;
            if snapshot(self.mapper.pool, &self.mapper.capture).await?.body != self.snapshot {
                return Err(need("hot_handoff_local_facts_changed_after_source"));
            }
            Ok(())
        })
    }
}
impl<F: Fn() -> bool + Send + Sync> writer::LockedEvidence for Handoff<'_, '_, F> {
    fn check<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        i: &'a writer::Intent<'_>,
    ) -> Pin<Box<dyn Future<Output = Result<bool, setups_db::DbError>> + Send + 'a>>
    where
        'db: 'a,
    {
        Box::pin(async move {
            if !(self.mapper.current)()
                || self.mapper.cancel.is_some_and(CancelToken::is_cancelled)
                || !std::ptr::eq(i.fence, &self.mapper.capture.lease)
                || !std::ptr::eq(i.expected, self.expected.as_slice())
                || !std::ptr::eq(i.initial, self.initial.as_slice())
                || !std::ptr::eq(i.waiting, self.waiting.as_slice())
                || !std::ptr::eq(i.retired, self.retired.as_slice())
            {
                return Ok(false);
            }
            let current = snapshot_in(tx, &self.mapper.capture).await?;
            Ok(current.closed >= i.cut.publication && current.body == self.snapshot)
        })
    }
}
impl<F: Fn() -> bool + Send + Sync> Handoff<'_, '_, F> {
    pub(in crate::adaptive::runtime::native::promotion) async fn commit(
        &self,
    ) -> writer::CommitOutcome<Failure> {
        writer::commit_actual(self.mapper.pool, self, || (self.mapper.current)()).await
    }
}
