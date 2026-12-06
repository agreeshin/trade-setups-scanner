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

/// Trusted producer policy, not user config, live permission or frozen science.
/// NativeConsumerV1 requires the independently verified native Adaptive owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HandoffPolicy {
    #[default]
    Blocked,
    NativeConsumerV1,
}

/// Dormant producer bridge. The caller must first verify native pending
/// admission/warmup/promotion under the existing Adaptive owner. No current
/// producer or runtime calls this; ordinary finalize() stays visibly blocked.
/// Only the handoff row changes: scientific result/spec/start and retries are
/// immutable. Profile admission, frequency, supersession and Stop/Play remain
/// owned by profiles::accept_handoffs and the existing profile controls.
pub async fn queue_handoff_after_native_consumer_ready(
    pool: &PgPool,
    owner: &str,
    generation: i64,
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    crate::continuous::owner_lock(&mut tx, owner).await?;
    let row = sqlx::query(r#"
        select h.status,h.error->>'code' error_code,
            (g.status='completed' and g.accepted and o.status='completed'
             and g.algorithm_id='resistance_short' and o.algorithm_id=g.algorithm_id
             and g.spec->>'algorithmId'=g.algorithm_id
             and g.spec=o.spec
             and g.spec->>'algorithmVersion'=g.result#>>'{analytics,origin,algorithmVersion}'
             and g.result->>'format'=$3 and o.result->>'format'=$3
             and g.result#>'{analytics,gatePassed}'='true'::jsonb
             and jsonb_typeof(o.result->'best')='object'
             and o.result->'best'=g.result#>'{analytics,winner}'
             and jsonb_typeof(g.result#>'{analytics,winner,recommendation}')='object'
             and g.result->'studyHash'=o.result->'studyHash'
             and g.result->'inputHash'=o.result->'inputHash'
             and g.result->'studyHash'=g.result#>'{analytics,origin,studyHash}'
             and g.result->'inputHash'=g.result#>'{analytics,origin,inputHash}'
             and g.result#>>'{analytics,origin,profile,profile_id}'=s.id::text
             and g.result#>'{analytics,origin,profile,min_setups_per_day}'=to_jsonb(s.min_setups_per_day::double precision)
             and g.spec->'minSetupsPerDay'=to_jsonb(s.min_setups_per_day::double precision)
             and g.result#>'{analytics,origin,options,from_unix}'=g.spec->'fromUnix'
             and g.result#>'{analytics,origin,options,to_unix}'=g.spec->'toUnix'
             and g.result#>>'{analytics,origin,options,run_id}'='continuous/'||g.id||'/'||g.study_id
             and g.spec->'toUnix'=to_jsonb(floor(extract(epoch from g.execution_started_at))::bigint)
             and g.result#>'{analytics,origin,objective,observation_cutoff}'=to_jsonb(g.observation_cutoff)
             and g.research_deadline=g.execution_started_at+(g.spec->>'maxSeconds')::bigint*interval '1 second'
             and g.result#>'{liveOrigin,version}'='1'::jsonb
             and jsonb_typeof(g.result#>'{liveOrigin,capturedAt}')='string'
             and g.result#>'{liveOrigin,seed}'=g.spec->'seed') valid
        from adaptive_profile_handoffs h
        join continuous_generations g on g.id=h.generation_id and g.owner_id=h.owner_id and g.slot_id=h.slot_id
        join continuous_slots s on s.id=g.slot_id and s.owner_id=g.owner_id and s.algorithm_id=g.algorithm_id
        join optimization_studies o on o.id=g.study_id and o.owner_id=g.owner_id and o.continuous_generation_id=g.id and o.continuous_slot_id=g.slot_id and o.origin='continuous'
        where h.owner_id=$1 and h.generation_id=$2
        for update of h
    "#).bind(owner).bind(generation).bind(FORMAT).fetch_optional(&mut *tx).await?;
    let Some(row) = row else { return Ok(false); };
    if !row.try_get::<Option<bool>, _>("valid")?.unwrap_or(false) {
        return Err(DbError::Json("native_handoff_identity_incompatible".into()));
    }
    if row.try_get::<String, _>("status")? != "blocked"
        || row.try_get::<Option<String>, _>("error_code")?.as_deref() != Some(HANDOFF_UNAVAILABLE)
    {
        return Ok(false);
    }
    sqlx::query("update adaptive_profile_handoffs set status='pending',error=null where generation_id=$1 and owner_id=$2")
        .bind(generation).bind(owner).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn finish_search(
    pool: &PgPool, job: &scheduler::ChainJob, identity: &Value, outcome: &Value,
) -> Result<bool, DbError> {
    finish_search_inner(pool,job,identity,outcome,false).await
}
/// New producer commits required-original intent with science; old callers keep
/// their pre-extension contract and never gain a fabricated historical archive.
pub async fn finish_search_with_original(
    pool: &PgPool, job: &scheduler::ChainJob, identity: &Value, outcome: &Value,
) -> Result<bool, DbError> {
    finish_search_inner(pool,job,identity,outcome,true).await
}
async fn finish_search_inner(
    pool: &PgPool,
    job: &scheduler::ChainJob,
    identity: &Value,
    outcome: &Value,
    require_archive: bool,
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
    if require_archive && outcome["best"].is_object() {require_original_in(&mut tx,job,identity).await?;}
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
    finalize_with_handoff_policy(pool, job, identity, gate, HandoffPolicy::Blocked).await
}

/// New accepted handoffs share the fenced scientific finalization COMMIT.
/// Completed ACK retries never upgrade/downgrade an existing handoff or grant
/// initialization attempts. Historical blocked rows need explicit release.
pub async fn finalize_with_handoff_policy(
    pool: &PgPool,
    job: &scheduler::ChainJob,
    identity: &Value,
    gate: &super::Gate,
    handoff_policy: HandoffPolicy,
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    let completed: bool = sqlx::query_scalar("select exists(select 1 from continuous_generations where id=$1 and owner_id=$2 and config_revision=$3 and status='completed' and result=$4 and accepted=$5)")
        .bind(job.generation_id).bind(&job.lease.owner_id).bind(job.config_revision).bind(&gate.result).bind(gate.accepted).fetch_one(&mut *tx).await?;
    if completed {
        crate::expectancy::resistance::verify_committed_in(&mut tx,job,identity,gate).await?;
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
    crate::expectancy::resistance::verify_committed_in(&mut tx,job,identity,gate).await?;
    sqlx::query("update continuous_generations set status='completed',phase='completed',result=$2,accepted=$3,error=null,reserved_bytes=0,updated_at=now() where id=$1")
        .bind(job.generation_id).bind(&gate.result).bind(gate.accepted).execute(&mut *tx).await?;
    if gate.accepted {
        let (status, error) = match handoff_policy {
            HandoffPolicy::Blocked => ("blocked", Some(json!({"code":HANDOFF_UNAVAILABLE,"format":FORMAT}))),
            HandoffPolicy::NativeConsumerV1 => ("pending", None),
        };
        sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id,status,error) values($1,$2,$3,$4,$5) on conflict do nothing")
            .bind(job.generation_id).bind(&job.lease.owner_id).bind(job.slot_id)
            .bind(status).bind(error).execute(&mut *tx).await?;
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

pub(crate) async fn original_required_in(tx:&mut sqlx::Transaction<'_,sqlx::Postgres>,generation:i64)->Result<bool,DbError> {
    Ok(sqlx::query_scalar("select exists(select 1 from continuous_runtime_artifacts where generation_id=$1 and identity ? 'nativeStudySha256' and coalesce(gate_expectancy_required,false))")
        .bind(generation).fetch_one(&mut **tx).await?)
}
async fn require_original_in(tx:&mut sqlx::Transaction<'_,sqlx::Postgres>,job:&scheduler::ChainJob,identity:&Value)->Result<(),DbError> {
    let valid:bool=sqlx::query_scalar("select exists(select 1 from continuous_runtime_artifacts a join optimization_studies s on s.continuous_generation_id=a.generation_id where a.generation_id=$1 and a.identity=$2 and a.snapshot_manifest is not null and a.gate_result is null and s.id=$3 and s.owner_id=$4 and s.origin='continuous' and s.status='completed' and s.result->>'format'='resistance-continuous-v1' and s.result->'nativeSpecSha256'=$2->'nativeStudySha256' and jsonb_typeof(s.result->'best')='object')")
        .bind(job.generation_id).bind(identity).bind(job.study_id).bind(&job.lease.owner_id).fetch_one(&mut **tx).await?;
    if !valid {return Err(DbError::Json("native_original_intent_source_mismatch".into()));}
    sqlx::query("update continuous_runtime_artifacts set gate_expectancy_required=true where generation_id=$1 and not coalesce(gate_expectancy_required,false)")
        .bind(job.generation_id).execute(&mut **tx).await?;
    Ok(())
}
pub async fn require_original(pool:&PgPool,job:&scheduler::ChainJob,identity:&Value)->Result<bool,DbError> {
    let mut tx=pool.begin().await?;
    if job.algorithm_id!="resistance_short" || !scheduler::fenced(&mut tx,job).await? {return Ok(false);}
    require_original_in(&mut tx,job,identity).await?;
    tx.commit().await?;Ok(true)
}
pub async fn original_source_identity(pool:&PgPool,job:&scheduler::ChainJob)->Result<String,DbError> {
    sqlx::query_scalar("select md5(spec::text||coalesce(result::text,'null')) from optimization_studies where id=$1 and owner_id=$2 and continuous_generation_id=$3 and continuous_slot_id=$4 and origin='continuous' and status='completed'")
        .bind(job.study_id).bind(&job.lease.owner_id).bind(job.generation_id).bind(job.slot_id).fetch_optional(pool).await?
        .ok_or_else(||DbError::Json("native_original_study_missing".into()))
}
