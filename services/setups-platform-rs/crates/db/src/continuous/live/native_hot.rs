//! Dormant hot replacement only. Shape validation is never scientific proof.
//! No production constructor for VerifiedHotCommit is supplied in this draft.
use super::*;
use std::{future::Future, pin::Pin};
#[path = "native_hot/commit_identity.rs"]
pub mod commit_identity;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cut {
    pub preparation: i64,
    pub publication: i64,
    pub activation_floor: i64,
    pub prior_watermark: i64,
    pub verified_closed_minute: i64,
}
impl Cut {
    fn validate(self, fence: &WarmupLease) -> Result<(), DbError> {
        let aligned = |value: i64| value >= 0 && value % 60 == 0;
        if self.preparation < 60
            || self.preparation != fence.initialization.anchor_close_unix
            || [
                self.preparation,
                self.publication,
                self.activation_floor,
                self.prior_watermark,
                self.verified_closed_minute,
            ]
            .into_iter()
            .any(|v| !aligned(v))
            || self.publication < self.preparation
            || self.publication < self.activation_floor
            || self.publication < self.prior_watermark
            || self.publication > self.verified_closed_minute
        {
            return Err(bad("native_hot_cut"));
        }
        Ok(())
    }
}

/// Borrowed bounded metadata, not evidence. No body is retained here.
pub struct Intent<'a> {
    pub fence: &'a WarmupLease,
    pub predecessor: i64,
    pub cut: Cut,
    pub expected: &'a [CheckpointExpectation],
    pub initial: &'a [InitialAdaptiveCheckpoint],
    pub waiting: &'a [WaitingInstrument],
    pub retired: &'a [WaitingInstrument],
}

/// Missing adapter seam, NOT an implementation or a metadata-derived receipt.
/// It must bind preverified codec/body/ref/source/Ready-or-waiting receipts to
/// this entire intent and recheck exact progress, epochs, waiting refs/absence
/// and authority under this transaction. No network/codec work under locks.
pub trait LockedEvidence: Send + Sync {
    fn check<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        intent: &'a Intent<'_>,
    ) -> Pin<Box<dyn Future<Output = Result<bool, DbError>> + Send + 'a>>
    where
        'db: 'a;
}

/// Internal trusted Rust adapter, not request JSON or a metadata constructor.
/// The concrete worker adapter owns opaque, complete native proof coverage.
/// Its mandatory method queries real source clauses BEFORE any controller lock.
pub trait ActualEvidence: LockedEvidence {
    type Failure: Send;
    fn intent(&self) -> Intent<'_>;
    fn epoch_revision(&self) -> i64;
    fn commit_bindings(&self) -> Result<commit_identity::Bindings, DbError>;
    fn revalidate_unlocked<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Failure>> + Send + 'a>>;
}
pub enum CommitOutcome<E> {
    Committed,
    Rejected,
    Unverified(E),
    /// Do not infer success, failure, duplicate or retry permission from this.
    NeedsStrongReread(DbError),
}
pub async fn commit_actual<E: ActualEvidence>(
    pool: &PgPool,
    evidence: &E,
    can_commit: impl Fn() -> bool,
) -> CommitOutcome<E::Failure> {
    if let Err(error) = evidence.revalidate_unlocked().await {
        return CommitOutcome::Unverified(error);
    }
    let intent = evidence.intent();
    if let Err(error) = validate_shape(&intent) {
        return CommitOutcome::NeedsStrongReread(error);
    }
    let bindings = match evidence.commit_bindings() {
        Ok(bindings) => bindings,
        Err(error) => return CommitOutcome::NeedsStrongReread(error),
    };
    let proof = VerifiedHotCommit {
        intent,
        locked: evidence,
        epoch: evidence.epoch_revision(),
        bindings,
    };
    match commit_verified(pool, proof, can_commit).await {
        Ok(true) => CommitOutcome::Committed,
        Ok(false) => CommitOutcome::Rejected,
        Err(error) => CommitOutcome::NeedsStrongReread(error),
    }
}

/// No Clone, serde, public fields or production constructor. A future approved
/// adapter must mint this only after exact full-union body/source validation.
/// Consume it once; promotion::persist's second attempt needs fresh evidence.
pub(super) struct VerifiedHotCommit<'a> {
    intent: Intent<'a>,
    locked: &'a dyn LockedEvidence,
    epoch: i64,
    bindings: commit_identity::Bindings,
}

impl VerifiedHotCommit<'_> {
    pub(super) fn watermark(&self) -> i64 {
        self.intent.cut.publication
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn validate_inputs(
        &self,
        fence: &WarmupLease,
        predecessor: Option<i64>,
        expected: &[CheckpointExpectation],
        frontier: i64,
        initial: &[InitialAdaptiveCheckpoint],
        waiting: &[WaitingInstrument],
        retired: &[WaitingInstrument],
    ) -> Result<(), DbError> {
        let i = &self.intent;
        // Identity checks prevent accidentally applying a seal to other slices.
        // They are not a substitute for the missing scientific/source adapter.
        if !std::ptr::eq(fence, i.fence)
            || predecessor != Some(i.predecessor)
            || frontier != i.cut.preparation
            || !std::ptr::eq(expected, i.expected)
            || !std::ptr::eq(initial, i.initial)
            || !std::ptr::eq(waiting, i.waiting)
            || !std::ptr::eq(retired, i.retired)
        {
            return Err(bad("native_hot_intent_binding"));
        }
        validate_shape(i)
    }

    pub(super) async fn check_locked(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<bool, DbError> {
        let i = &self.intent;
        let row=sqlx::query("select s.active_generation_id,s.live_watermark,g.live_init_status from continuous_slots s join continuous_generations g on g.id=s.active_generation_id where s.id=$1")
            .bind(i.fence.slot_id).fetch_one(&mut **tx).await?;
        if row
            .try_get::<Option<String>, _>("live_init_status")?
            .as_deref()
            != Some("active")
            || row.try_get::<Option<i64>, _>("active_generation_id")? != Some(i.predecessor)
            || row.try_get::<Option<i64>, _>("live_watermark")? != Some(i.cut.prior_watermark)
        {
            return Ok(false);
        }
        if !self.locked.check(tx, i).await? {
            return Ok(false);
        }
        // Existing controller/CAS locks are held. No remote query or codec here.
        let raw:Option<Value>=sqlx::query_scalar("select native_activation from adaptive_profiles where id=$1 and owner_id=$2 and control_revision=$3 for share")
            .bind(i.fence.slot_id).bind(&i.fence.owner_id).bind(i.fence.config_revision).fetch_optional(&mut **tx).await?.flatten();
        let epoch = crate::continuous::profiles::native_activation::decode(
            raw.clone(),
            i.fence.config_revision,
        )?
        .ok_or_else(|| bad("native_hot_epoch_unavailable"))?;
        if epoch.epoch_revision != self.epoch
            || epoch.publication_floor_close_unix != i.cut.activation_floor
        {
            return Ok(false);
        }
        let row=sqlx::query("select octet_length(live_readiness::text)::bigint bytes,case when octet_length(live_readiness::text)<=4194304 then live_readiness end entries from continuous_generations where id=$1 for update")
            .bind(i.fence.generation_id).fetch_one(&mut **tx).await?;
        if row.try_get::<i64, _>("bytes")? > 4194304 {
            return Err(bad("native_hot_metadata_budget"));
        }
        let mut entries: Vec<Value> = serde_json::from_value(row.try_get::<Value, _>("entries")?)
            .map_err(crate::json_error)?;
        if entries.len() > 1000 {
            return Err(bad("native_hot_metadata_scope"));
        }
        for entry in &mut entries {
            let key = entry["instrumentKey"]
                .as_str()
                .ok_or_else(|| bad("native_hot_member_key"))?;
            if i.initial.iter().any(|r| r.instrument_key == key) {
                if entry["nativeProgress"].is_null()
                    || entry["nativeProgressEpochRevision"] != self.epoch
                {
                    return Err(bad("native_hot_progress_epoch"));
                }
                entry["nativeActivationEpochRevision"] = json!(self.epoch);
            } else if i.waiting.iter().any(|r| r.instrument_key == key) {
                entry
                    .as_object_mut()
                    .ok_or_else(|| bad("native_hot_member_object"))?
                    .remove("nativeActivationEpochRevision");
            } else {
                return Err(bad("native_hot_unexpected_member"));
            }
        }
        sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
            .bind(i.fence.generation_id)
            .bind(json!(entries))
            .execute(&mut **tx)
            .await?;
        commit_identity::insert_locked(
            tx,
            i,
            raw.as_ref()
                .ok_or_else(|| bad("native_hot_receipt_epoch_missing"))?,
            self.bindings,
        )
        .await?;
        Ok(true)
    }
}

/// Private, dormant and uncallable from current worker/API routes. Shared
/// controller/CAS/ref transitions remain in the existing promotion writer.
pub(super) async fn commit_verified(
    pool: &PgPool,
    proof: VerifiedHotCommit<'_>,
    can_commit: impl Fn() -> bool,
) -> Result<bool, DbError> {
    let i = &proof.intent;
    super::promote_pending_inner_guarded(
        pool,
        i.fence,
        Some(i.predecessor),
        i.expected,
        i.cut.preparation,
        i.initial,
        i.waiting,
        i.retired,
        can_commit,
        Some(&proof),
    )
    .await
}

fn bad(code: &'static str) -> DbError {
    DbError::Json(code.into())
}

fn validate_shape(i: &Intent<'_>) -> Result<(), DbError> {
    i.cut.validate(i.fence)?;
    if i.fence.algorithm_id != "resistance_short"
        || i.fence.token <= 0
        || i.fence.attempt <= 0
        || i.predecessor <= 0
        || i.predecessor == i.fence.generation_id
        || i.initial.is_empty()
        || i.initial.len() + i.waiting.len() > MAX_PROMOTION_INSTRUMENTS
        || i.expected.len() > MAX_PROMOTION_INSTRUMENTS * 2
        || i.retired.len() > MAX_PROMOTION_INSTRUMENTS
    {
        return Err(bad("native_hot_scope_or_claim"));
    }
    let mut candidate = BTreeSet::new();
    for entry in i.initial {
        if !valid_instrument_key(&entry.instrument_key)
            || !candidate.insert(entry.instrument_key.as_str())
            || entry.state.to_string().len() > 16384
            || resistance::Progress::from_checkpoint(&entry.state, i.fence.generation_id)?
                .head
                .next_open_unix
                != i.cut.publication
        {
            return Err(bad("native_hot_ready_cursor"));
        }
    }
    let mut dispositions = BTreeSet::new();
    for entry in i.waiting.iter().chain(i.retired) {
        if !valid_instrument_key(&entry.instrument_key)
            || candidate.contains(entry.instrument_key.as_str())
            || !dispositions.insert(entry.instrument_key.as_str())
            || entry.reason.is_empty()
            || entry.reason.len() > 240
            || entry.reason.chars().any(char::is_control)
        {
            return Err(bad("native_hot_disposition_shape"));
        }
    }
    let mut expected = BTreeSet::new();
    for entry in i.expected {
        if !valid_instrument_key(&entry.instrument_key)
            || !expected.insert(entry.instrument_key.as_str())
        {
            return Err(bad("native_hot_expected_shape"));
        }
        if let Some(old) = &entry.checkpoint {
            if old.generation_id != i.predecessor
                || old.state.to_string().len() > 16384
                || resistance::Progress::from_checkpoint(&old.state, i.predecessor)?
                    .head
                    .next_open_unix
                    > i.cut.publication
            {
                return Err(bad("native_hot_predecessor_cursor"));
            }
        }
    }
    if i.initial
        .iter()
        .any(|e| !expected.contains(e.instrument_key.as_str()))
        || i.waiting
            .iter()
            .any(|e| !expected.contains(e.instrument_key.as_str()))
    {
        return Err(bad("native_hot_missing_candidate_cas"));
    }
    // The existing writer reconstructs the exact old/new union and candidate
    // partition from durable specs. The adapter verifies factual waiting,
    // absence, original source, body and current-E references for every key.
    Ok(())
}
