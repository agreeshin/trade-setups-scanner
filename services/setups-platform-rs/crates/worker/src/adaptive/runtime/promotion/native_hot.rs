//! Dormant W-aware reread seam. Metadata inspection NEVER mints adoption proof.
//! The existing PromotionStore/persist controller stays unchanged.
use super::{Durable, WorkerError, invalid};
use setups_db::continuous::{AdaptiveCheckpoint, live};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Intent<'a> {
    pub(super) lease: &'a live::WarmupLease,
    pub(super) predecessor: i64,
    pub(super) preparation: i64,
    pub(super) watermark: i64,
    pub(super) prior_watermark: i64,
    pub(super) candidate_scope: &'a BTreeSet<String>,
    pub(super) expected: &'a [live::CheckpointExpectation],
    pub(super) initial: &'a [live::InitialAdaptiveCheckpoint],
    pub(super) waiting: &'a [live::WaitingInstrument],
}

/// A bounded coherent DB snapshot, not body/ref/source/Ready evidence.
/// The missing adapter must use one actual repeatable-read snapshot and exact
/// controller/epoch/initializer/spec bindings. Do not stitch different reads.
pub(super) struct Snapshot {
    /// One actual coherent native snapshot; still metadata, never a proof.
    pub(super) native_facts: serde_json::Value,
    pub(super) closed_minute: i64,
    pub(super) controller_current: bool,
    pub(super) paid_predecessor_current: bool,
    pub(super) active: Option<i64>,
    pub(super) pending: Option<i64>,
    pub(super) watermark: Option<i64>,
    pub(super) initialization: Option<live::LiveInitialization>,
    pub(super) candidate_scope: BTreeSet<String>,
    pub(super) readiness: Vec<live::LiveInstrumentReadiness>,
    pub(super) checkpoints: BTreeMap<String, AdaptiveCheckpoint>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    Lost,
    Conflict,
    NeedsExactSuccessorProof,
    NeedsAdvancedSuccessorProof,
    NeedsExactPredecessorProof,
}

/// No production constructor. This seal must be minted by the separately
/// accepted adapter after full native body/codec/ref/source/readiness checks.
pub(super) struct StrongReread {
    shape: Shape,
}

#[allow(async_fn_in_trait)]
pub(super) trait Adapter {
    async fn coherent_snapshot(&self, intent: &Intent<'_>) -> Result<Snapshot, WorkerError>;
    async fn verify_strong(
        &self,
        intent: &Intent<'_>,
        snapshot: &Snapshot,
        shape: Shape,
    ) -> Result<StrongReread, WorkerError>;
}

/// Internal concrete native implementation must requery source and restore
/// actual current bodies before this module may construct its private seal.
#[allow(async_fn_in_trait)]
pub(super) trait NativeFacts {
    async fn read_actual(&self, intent: &Intent<'_>) -> Result<Snapshot, WorkerError>;
    async fn verify_actual(
        &self,
        intent: &Intent<'_>,
        snapshot: &Snapshot,
        shape: Shape,
    ) -> Result<(), WorkerError>;
}
impl<T: NativeFacts> Adapter for T {
    async fn coherent_snapshot(&self, i: &Intent<'_>) -> Result<Snapshot, WorkerError> {
        self.read_actual(i).await
    }
    async fn verify_strong(
        &self,
        i: &Intent<'_>,
        s: &Snapshot,
        shape: Shape,
    ) -> Result<StrongReread, WorkerError> {
        self.verify_actual(i, s, shape).await?;
        Ok(StrongReread { shape })
    }
}

/// Called only by a future PromotionStore adapter. No retry loop or controller
/// is duplicated; persist() still maps Successor/Advanced/Predecessor outcomes.
pub(super) async fn reread(
    adapter: &impl Adapter,
    intent: &Intent<'_>,
) -> Result<Durable, WorkerError> {
    let snapshot = adapter.coherent_snapshot(intent).await?;
    let shape = inspect_shape(intent, &snapshot)?;
    match shape {
        Shape::Lost => return Ok(Durable::Lost),
        Shape::Conflict => return Ok(Durable::Conflict),
        _ => {}
    }
    let evidence = adapter.verify_strong(intent, &snapshot, shape).await?;
    if evidence.shape != shape {
        return Err(invalid("native_hot_reread_seal_binding"));
    }
    Ok(match shape {
        Shape::NeedsExactSuccessorProof => Durable::Successor,
        Shape::NeedsAdvancedSuccessorProof => Durable::Advanced,
        Shape::NeedsExactPredecessorProof => Durable::Predecessor,
        Shape::Lost | Shape::Conflict => return Err(invalid("native_hot_reread_invalid_seal")),
    })
}

pub(super) fn inspect_shape(i: &Intent<'_>, s: &Snapshot) -> Result<Shape, WorkerError> {
    if i.predecessor <= 0
        || i.predecessor == i.lease.generation_id
        || i.lease.algorithm_id != "resistance_short"
        || i.preparation != i.lease.initialization.anchor_close_unix
        || i.preparation < 60
        || i.watermark < i.preparation
        || [i.preparation, i.watermark, i.prior_watermark]
            .into_iter()
            .any(|v| v < 0 || v % 60 != 0)
        || i.prior_watermark > i.watermark
        || i.initial.is_empty()
        || i.candidate_scope.is_empty()
        || i.candidate_scope.len() > 1000
        || i.expected.len() > 2000
        || s.checkpoints.len() > 2000
        || s.readiness.len() > 1000
    {
        return Err(invalid("native_hot_reread_input_shape"));
    }
    if !s.controller_current {
        return Ok(Shape::Lost);
    }
    if s.active == Some(i.lease.generation_id) {
        if s.initialization.as_ref() != Some(&i.lease.initialization)
            || s.candidate_scope != *i.candidate_scope
            || s.watermark.is_none_or(|v| v < i.watermark || v % 60 != 0)
            || s.pending == Some(i.lease.generation_id)
        {
            return Err(invalid("native_hot_successor_binding"));
        }
        let mut keys = BTreeSet::new();
        let mut ready = BTreeSet::new();
        for r in &s.readiness {
            if !keys.insert(r.instrument_key.as_str())
                || !i.candidate_scope.contains(&r.instrument_key)
                || r.publication_floor_close_unix < i.watermark
                || r.publication_floor_close_unix % 60 != 0
            {
                return Err(invalid("native_hot_successor_readiness_scope_floor"));
            }
            match r.status.as_str() {
                "ready" => {
                    let row = s
                        .checkpoints
                        .get(&r.instrument_key)
                        .ok_or_else(|| invalid("native_hot_successor_cursor_missing"))?;
                    let cursor = row.state["nextOpenUnix"]
                        .as_i64()
                        .ok_or_else(|| invalid("native_hot_successor_cursor"))?;
                    if row.generation_id != i.lease.generation_id
                        || cursor < r.publication_floor_close_unix
                        || cursor % 60 != 0
                        || row.state.to_string().len() > 16384
                        || r.reason.is_some()
                    {
                        return Err(invalid("native_hot_successor_cursor_floor"));
                    }
                    ready.insert(r.instrument_key.as_str());
                }
                "waiting"
                    if r.reason.as_ref().is_some_and(|reason| {
                        !reason.is_empty()
                            && reason.len() <= 240
                            && !reason.chars().any(char::is_control)
                    }) => {}
                _ => return Err(invalid("native_hot_successor_disposition")),
            }
        }
        if keys.len() != i.candidate_scope.len()
            || ready.is_empty()
            || ready.len() != s.checkpoints.len()
            || s.checkpoints
                .keys()
                .any(|key| !ready.contains(key.as_str()))
        {
            return Err(invalid("native_hot_successor_full_union"));
        }
        let exact = s.pending.is_none()
            && s.watermark == Some(i.watermark)
            && s.checkpoints.len() == i.initial.len()
            && s.readiness.len() == i.initial.len() + i.waiting.len()
            && i.initial.iter().all(|entry| {
                s.checkpoints.get(&entry.instrument_key).is_some_and(|row| {
                    row.generation_id == i.lease.generation_id && row.state == entry.state
                }) && s.readiness.iter().any(|r| {
                    r.instrument_key == entry.instrument_key
                        && r.status == "ready"
                        && r.publication_floor_close_unix == i.watermark
                })
            })
            && i.waiting.iter().all(|entry| {
                s.readiness.iter().any(|r| {
                    r.instrument_key == entry.instrument_key
                        && r.status == "waiting"
                        && r.reason.as_ref() == Some(&entry.reason)
                        && r.publication_floor_close_unix == i.watermark
                })
            });
        return Ok(if exact {
            Shape::NeedsExactSuccessorProof
        } else {
            Shape::NeedsAdvancedSuccessorProof
        });
    }
    if s.active != Some(i.predecessor)
        || s.pending != Some(i.lease.generation_id)
        || !s.paid_predecessor_current
    {
        return Ok(Shape::Lost);
    }
    let exact = s.watermark == Some(i.prior_watermark)
        && s.checkpoints.len() == i.expected.iter().filter(|e| e.checkpoint.is_some()).count()
        && i.expected
            .iter()
            .all(|e| s.checkpoints.get(&e.instrument_key) == e.checkpoint.as_ref());
    Ok(if exact {
        Shape::NeedsExactPredecessorProof
    } else {
        Shape::Conflict
    })
}
