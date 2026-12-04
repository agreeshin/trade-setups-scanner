//! Native chain boundaries use existing generation storage, never legacy
//! optimizer DTOs. Accepted science is retained with a visibly blocked handoff
//! until an independent native adaptive consumer is available.
use super::{acknowledge_boundary, scheduler};
use crate::DbError;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};

pub const FORMAT: &str = "resistance-continuous-v1";
pub const HANDOFF_UNAVAILABLE: &str = "native_adaptive_controller_unavailable";

pub async fn finish_search(
    pool: &PgPool,
    job: &scheduler::ChainJob,
    identity: &Value,
    outcome: &Value,
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    if job.algorithm_id != "resistance_short" || !scheduler::fenced(&mut tx, job).await? {
        return Ok(false);
    }
    let valid: bool = sqlx::query_scalar("select exists(select 1 from continuous_runtime_artifacts where generation_id=$1 and identity=$2 and snapshot_manifest is not null)")
        .bind(job.generation_id).bind(identity).fetch_one(&mut *tx).await?;
    if !valid || outcome["format"] != FORMAT || !outcome["progress"].is_object() {
        return Err(DbError::Json("native_search_identity_incompatible".into()));
    }
    let row = sqlx::query("select status,result from optimization_studies where id=$1 and owner_id=$2 and continuous_generation_id=$3 for update")
        .bind(job.study_id).bind(&job.lease.owner_id).bind(job.generation_id).fetch_one(&mut *tx).await?;
    let status: String = row.try_get("status")?;
    if status == "completed" {
        if row.try_get::<Value, _>("result")? != *outcome {
            return Err(DbError::Json(
                "native_search_immutable_result_mismatch".into(),
            ));
        }
    } else {
        if status != "running" {
            return Err(DbError::Json("native_search_not_running".into()));
        }
        sqlx::query("update optimization_studies set status='completed',progress=$2,result=$3,updated_at=now() where id=$1 and status='running'")
            .bind(job.study_id).bind(&outcome["progress"]).bind(outcome).execute(&mut *tx).await?;
        acknowledge_boundary(&mut tx, job).await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Authenticated native codec bytes stay byte-stable inside JSONB as a string.
/// The ordinary service runs separately retain native raw SHORT setups.
pub async fn load_replay(
    pool: &PgPool,
    job: &scheduler::ChainJob,
    max_bytes: usize,
) -> Result<(Vec<u8>, String), DbError> {
    let mut tx = pool.begin().await?;
    if !scheduler::fenced(&mut tx, job).await? {
        return Err(DbError::Json("native_replay_fence_lost".into()));
    }
    let size: Option<i64> = sqlx::query_scalar("select octet_length(replay_manifest->>'nativeReplay')::bigint from continuous_generations where id=$1")
        .bind(job.generation_id).fetch_one(&mut *tx).await?;
    if size.is_none_or(|size| size < 0 || size as u64 > max_bytes as u64) {
        return Err(DbError::Json(
            "native_replay_resource_limit_or_missing".into(),
        ));
    }
    let row = sqlx::query("select replay_manifest->>'format' format,replay_manifest->>'nativeReplay' bytes,replay_manifest->>'nativeReplaySha256' sha from continuous_generations where id=$1")
        .bind(job.generation_id).fetch_one(&mut *tx).await?;
    let bytes = row.try_get::<String, _>("bytes")?.into_bytes();
    let sha: String = row.try_get("sha")?;
    if row.try_get::<String, _>("format")? != FORMAT
        || sha != format!("{:x}", Sha256::digest(&bytes))
    {
        return Err(DbError::Json("native_replay_corrupt".into()));
    }
    tx.commit().await?;
    Ok((bytes, sha))
}

/// Finalize the native scientific result without feeding an untyped legacy
/// live initializer. The blocked record is an explicit integration handoff.
pub async fn finalize(
    pool: &PgPool,
    job: &scheduler::ChainJob,
    identity: &Value,
    gate: &super::Gate,
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    let completed: bool = sqlx::query_scalar("select exists(select 1 from continuous_generations where id=$1 and owner_id=$2 and config_revision=$3 and status='completed' and result=$4 and accepted=$5)")
        .bind(job.generation_id).bind(&job.lease.owner_id).bind(job.config_revision).bind(&gate.result).bind(gate.accepted).fetch_one(&mut *tx).await?;
    if completed {
        return Ok(true);
    }
    if job.algorithm_id != "resistance_short" || !scheduler::fenced(&mut tx, job).await? {
        return Ok(false);
    }
    sqlx::query("select owner_id from continuous_processes where owner_id=$1 and algorithm_id=$2 for update")
        .bind(&job.lease.owner_id).bind(&job.algorithm_id).execute(&mut *tx).await?;
    let ready: bool = sqlx::query_scalar("select exists(select 1 from continuous_generations g join optimization_studies s on s.id=g.study_id join continuous_runtime_artifacts a on a.generation_id=g.id where g.id=$1 and s.status='completed' and a.identity=$2 and a.gate_result=$3 and a.gate_accepted=$4 and a.gate_mean is not distinct from $5 and a.gate_selected is not distinct from $6 and (not $4 or (g.replay_batch_id is not null and g.replay_manifest->>'format'=$7 and exists(select 1 from replay_runs r where r.batch_id=g.replay_batch_id and r.origin='continuous') and not exists(select 1 from replay_runs r where r.batch_id=g.replay_batch_id and r.status<>'done'))))")
        .bind(job.generation_id).bind(identity).bind(&gate.result).bind(gate.accepted).bind(gate.mean).bind(&gate.selected).bind(FORMAT).fetch_one(&mut *tx).await?;
    if !ready || gate.result["format"] != FORMAT || (gate.accepted && gate.selected.is_none()) {
        return Err(DbError::Json(
            "native_chain_not_ready_for_finalization".into(),
        ));
    }
    sqlx::query("update continuous_generations set status='completed',phase='completed',result=$2,accepted=$3,error=null,reserved_bytes=0,updated_at=now() where id=$1")
        .bind(job.generation_id).bind(&gate.result).bind(gate.accepted).execute(&mut *tx).await?;
    if gate.accepted {
        sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id,status,error) values($1,$2,$3,'blocked',$4) on conflict do nothing")
            .bind(job.generation_id).bind(&job.lease.owner_id).bind(job.slot_id)
            .bind(json!({"code":HANDOFF_UNAVAILABLE,"format":FORMAT})).execute(&mut *tx).await?;
    }
    scheduler::apply_pending_config(&mut tx, &job.lease.owner_id, &job.algorithm_id).await?;
    sqlx::query("update continuous_processes set active_generation_id=null,active_study_id=null,phase='queued',status='running',retry_count=0,error=null,next_slot=(next_slot+1)%jsonb_array_length(config->'minSetupsPerDay'),next_attempt_at=now()+interval '1 second',updated_at=now() where owner_id=$1 and algorithm_id=$2")
        .bind(&job.lease.owner_id).bind(&job.algorithm_id).execute(&mut *tx).await?;
    sqlx::query("delete from continuous_runtime_artifacts where generation_id=$1")
        .bind(job.generation_id)
        .execute(&mut *tx)
        .await?;
    if !scheduler::owns(&mut tx, &job.lease).await? {
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
}
