//! Durable transaction attribution, NOT readiness or source evidence.
use super::*;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::io::{self, Write};

/// Read-only observation, never write/retry permission or paid credit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reconciled {
    ExactSuccessor,
    AdvancedSuccessor,
    PredecessorCurrent,
    Lost,
    Conflict,
}

#[derive(Clone, Copy)]
pub struct Bindings {
    pub scope: [u8; 32],
    pub initializer: [u8; 32],
    pub cohort: [u8; 32],
}
pub fn hash(value: &impl Serialize) -> Result<[u8; 32], DbError> {
    struct Sink {
        hash: Sha256,
        bytes: usize,
    }
    impl Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.bytes = self
                .bytes
                .checked_add(bytes.len())
                .ok_or_else(|| io::Error::other("commit identity budget"))?;
            if self.bytes > 64 * 1024 * 1024 {
                return Err(io::Error::other("commit identity budget"));
            }
            self.hash.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Sink {
        hash: Sha256::new(),
        bytes: 0,
    };
    serde_json::to_writer(&mut sink, value).map_err(crate::json_error)?;
    Ok(sink.hash.finalize().into())
}
fn hex(hash: [u8; 32]) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}
/// Computing this expected identity does not assert that a COMMIT happened.
pub fn expected(i: &Intent<'_>, epoch: &Value, b: Bindings) -> Result<Value, DbError> {
    let revision = crate::continuous::profiles::native_activation::decode(
        Some(epoch.clone()),
        i.fence.config_revision,
    )?
    .ok_or_else(|| bad("native_hot_receipt_epoch_missing"))?
    .epoch_revision;
    let mut expected: Vec<_> = i
        .expected
        .iter()
        .map(|e| {
            (
                &e.instrument_key,
                e.checkpoint.as_ref().map(|p| (p.generation_id, &p.state)),
            )
        })
        .collect();
    expected.sort_by(|a, b| a.0.cmp(b.0));
    let mut initial: Vec<_> = i
        .initial
        .iter()
        .map(|e| (&e.instrument_key, &e.state))
        .collect();
    initial.sort_by(|a, b| a.0.cmp(b.0));
    let mut waiting: Vec<_> = i
        .waiting
        .iter()
        .map(|e| (&e.instrument_key, &e.reason))
        .collect();
    waiting.sort();
    let mut retired: Vec<_> = i
        .retired
        .iter()
        .map(|e| (&e.instrument_key, &e.reason))
        .collect();
    retired.sort();
    let intent = hash(&(
        "native-hot-commit-v2",
        (
            &i.fence.owner_id,
            i.fence.slot_id,
            i.predecessor,
            i.fence.generation_id,
            i.fence.config_revision,
            &i.fence.algorithm_id,
        ),
        (
            &i.fence.worker,
            i.fence.token,
            i.fence.attempt,
            i.fence.attempt_deadline_unix,
            &i.fence.initialization,
        ),
        [
            i.cut.preparation,
            i.cut.publication,
            i.cut.activation_floor,
            i.cut.prior_watermark,
            i.cut.verified_closed_minute,
        ],
        (
            hex(hash(epoch)?),
            hex(b.scope),
            hex(b.initializer),
            hex(b.cohort),
        ),
        (expected, initial, waiting, retired),
    ))?;
    Ok(
        json!({"generation_id":i.fence.generation_id,"owner_id":i.fence.owner_id,"slot_id":i.fence.slot_id,
        "predecessor_id":i.predecessor,"control_revision":i.fence.config_revision,"epoch_revision":revision,
        "paid_token":i.fence.token,"paid_attempt":i.fence.attempt,"paid_deadline_unix":i.fence.attempt_deadline_unix,
        "preparation_frontier":i.cut.preparation,"publication_watermark":i.cut.publication,"intent_hash":hex(intent),
        "epoch_hash":hex(hash(epoch)?),"scope_hash":hex(b.scope),"initializer_hash":hex(b.initializer),"cohort_hash":hex(b.cohort)}),
    )
}
/// Called only after actual source/factual locked checks, in the same writer tx.
/// A pre-existing row is a conflict, never overwritten or adopted by this path.
pub(super) async fn insert_locked(
    tx: &mut Transaction<'_, Postgres>,
    i: &Intent<'_>,
    epoch: &Value,
    b: Bindings,
) -> Result<(), DbError> {
    let record = expected(i, epoch, b)?;
    let epoch_revision = record["epoch_revision"]
        .as_i64()
        .ok_or_else(|| bad("native_hot_receipt_epoch"))?;
    sqlx::query("insert into adaptive_native_hot_commit_identity(generation_id,owner_id,slot_id,predecessor_id,control_revision,epoch_revision,paid_token,paid_attempt,paid_deadline_unix,preparation_frontier,publication_watermark,intent_hash,epoch_hash,scope_hash,initializer_hash,cohort_hash) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)")
        .bind(i.fence.generation_id).bind(&i.fence.owner_id).bind(i.fence.slot_id).bind(i.predecessor).bind(i.fence.config_revision).bind(epoch_revision)
        .bind(i.fence.token).bind(i.fence.attempt).bind(i.fence.attempt_deadline_unix).bind(i.cut.preparation).bind(i.cut.publication)
        .bind(record["intent_hash"].as_str().unwrap()).bind(record["epoch_hash"].as_str().unwrap()).bind(record["scope_hash"].as_str().unwrap())
        .bind(record["initializer_hash"].as_str().unwrap()).bind(record["cohort_hash"].as_str().unwrap()).execute(&mut **tx).await?;
    Ok(())
}
