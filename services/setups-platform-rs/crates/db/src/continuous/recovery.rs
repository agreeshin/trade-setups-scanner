//! Private durable stage boundaries. No public running StudyOutcome is introduced.
use super::scheduler::{self, ChainJob, OwnerLease};
use crate::DbError;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};

pub mod resistance;

pub const MAX_CHECKPOINT_BYTES: usize = 16 * 1024 * 1024;

/// Classification precedes any display/string conversion. A retry is permitted
/// only for transport/availability/transaction uncertainty, never malformed
/// private state, an incompatible identity, or an authoritative fence rejection.
pub fn is_transient(error: &DbError) -> bool {
    match error {
        DbError::Sqlx(
            sqlx::Error::Io(_)
            | sqlx::Error::Tls(_)
            | sqlx::Error::Protocol(_)
            | sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed,
        ) => true,
        DbError::Sqlx(sqlx::Error::Database(error)) => {
            error.code().as_deref().is_some_and(|code| {
                code.starts_with("08")
                    || code.starts_with("40")
                    || matches!(
                        code,
                        "55P03" | "57014" | "53300" | "57P01" | "57P02" | "57P03"
                    )
            })
        }
        _ => false,
    }
}

/// An unresolved acknowledgement is not a failed scientific result. Preserve the
/// current head and IDs. Only the next owner claim charges a recovery attempt,
/// including when this best-effort write itself cannot reach the database.
pub async fn defer(pool: &PgPool, job: &ChainJob, error: &Value) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    if !scheduler::fenced(&mut tx, job).await? {
        return Ok(false);
    }
    let row=sqlx::query("select (g.error->>'deferredLeaseToken')::bigint deferred_token,p.retry_count from continuous_generations g join continuous_processes p on p.active_generation_id=g.id where g.id=$1")
        .bind(job.generation_id).fetch_one(&mut *tx).await?;
    let prior: Option<i64> = row.try_get("deferred_token")?;
    if prior == Some(job.lease.token) {
        return Ok(true);
    }
    let mut error = error.clone();
    error["deferredLeaseToken"] = job.lease.token.into();
    if row.try_get::<i32, _>("retry_count")? >= scheduler::MAX_TECHNICAL_ATTEMPTS {
        error["code"] = "durable_resume_retry_exhausted".into();
        error["message"]="Durable recovery retries exhausted; explicit Start retries the retained study without changing its input or deadline".into();
    }
    sqlx::query("update continuous_generations set error=$2,recovery_pending=true,updated_at=now() where id=$1")
        .bind(job.generation_id).bind(&error).execute(&mut *tx).await?;
    sqlx::query("update continuous_processes set status='error',error=$3,next_attempt_at=clock_timestamp()+interval '5 seconds',updated_at=now() where owner_id=$1 and algorithm_id=$2")
        .bind(&job.lease.owner_id).bind(&job.algorithm_id).bind(error).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(true)
}

/// Clear consecutive recovery failures only when this transaction advances a
/// durable head. Never call for heartbeat, phase/progress, or an exact retry.
pub async fn acknowledge_boundary(
    tx: &mut Transaction<'_, Postgres>,
    job: &ChainJob,
) -> Result<(), DbError> {
    let changed=sqlx::query("update continuous_processes set retry_count=0,error=null,status='running',updated_at=now() where owner_id=$1 and algorithm_id=$2 and config_revision=$3 and active_generation_id=$4 and desired_running and error->>'code'='persistence_unconfirmed'")
        .bind(&job.lease.owner_id).bind(&job.algorithm_id).bind(job.config_revision).bind(job.generation_id).execute(&mut **tx).await?.rows_affected();
    if changed > 0 {
        sqlx::query("update continuous_generations set recovery_pending=false,error=case when error->>'code'='persistence_unconfirmed' then null else error end where id=$1").bind(job.generation_id).execute(&mut **tx).await?;
    }
    Ok(())
}

pub struct ChainState {
    pub snapshot_committed: bool,
    pub checkpoint: Option<Vec<u8>>,
    pub checkpoint_sequence: i64,
    pub search_result: Option<Value>,
    pub replay_committed: bool,
    pub gate: Option<Gate>,
}
pub struct Gate {
    pub result: Value,
    pub accepted: bool,
    pub mean: Option<f64>,
    pub selected: Option<Value>,
}

/// Called after recover_owner atomically installed the new epoch. Admission drain
/// never blocks this path: this is the already admitted chain, not a new study.
pub async fn active_job(pool: &PgPool, lease: &OwnerLease) -> Result<Option<ChainJob>, DbError> {
    let mut tx = pool.begin().await?;
    super::owner_lock(&mut tx, &lease.owner_id).await?;
    if !scheduler::owns(&mut tx, lease).await? {
        return Ok(None);
    }
    let row=sqlx::query("select g.*,p.config from continuous_generations g join continuous_processes p on p.active_generation_id=g.id and p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id where g.owner_id=$1 and g.lease_token=$2 and g.recovery_lease_token=$2 and g.status='running' and g.resume_version=1 and not g.recovery_pending and p.desired_running and p.status<>'stopping' and p.config_revision=g.config_revision and p.retry_count<=3 and p.next_attempt_at<=clock_timestamp() and coalesce(p.error->>'code','')<>'durable_resume_retry_exhausted'")
        .bind(&lease.owner_id).bind(lease.token).fetch_optional(&mut *tx).await?;
    let result = row
        .map(|row| {
            Ok::<_, DbError>(ChainJob {
                lease: lease.clone(),
                algorithm_id: row.try_get("algorithm_id")?,
                generation_id: row.try_get("id")?,
                slot_id: row.try_get("slot_id")?,
                study_id: row
                    .try_get::<Option<i64>, _>("study_id")?
                    .ok_or_else(|| DbError::Json("resume study identity missing".into()))?,
                config_revision: row.try_get("config_revision")?,
                observation_cutoff: row.try_get("observation_cutoff")?,
                config: row.try_get("config")?,
                spec: row.try_get("spec")?,
                execution_started_at: row.try_get("execution_started_at")?,
                research_deadline: row.try_get("research_deadline")?,
            })
        })
        .transpose()?;
    tx.commit().await?;
    Ok(result)
}

pub async fn load(pool: &PgPool, job: &ChainJob, identity: &Value) -> Result<ChainState, DbError> {
    let mut tx = pool.begin().await?;
    if !scheduler::fenced(&mut tx, job).await? {
        return Err(DbError::Json("resume fence lost".into()));
    }
    let row=sqlx::query("select a.identity,a.snapshot_manifest is not null committed,a.checkpoint,a.checkpoint_hash,a.checkpoint_sequence,s.status study_status,s.result search_result,g.replay_manifest is not null replay_committed,a.gate_result,a.gate_accepted,a.gate_mean,a.gate_selected,coalesce(a.gate_expectancy_required,false) expectancy_required,g.expectancy_artifact_id from continuous_generations g join optimization_studies s on s.id=g.study_id left join continuous_runtime_artifacts a on a.generation_id=g.id where g.id=$1")
        .bind(job.generation_id).fetch_one(&mut *tx).await?;
    let stored: Option<Value> = row.try_get("identity")?;
    if stored.as_ref().is_some_and(|stored| stored != identity) {
        return Err(DbError::Json("resume_identity_incompatible".into()));
    }
    let checkpoint: Option<Vec<u8>> = row.try_get("checkpoint")?;
    let checksum: Option<String> = row.try_get("checkpoint_hash")?;
    if let Some(bytes) = &checkpoint
        && (bytes.is_empty()
            || bytes.len() > MAX_CHECKPOINT_BYTES
            || checksum.as_deref() != Some(format!("{:x}", Sha256::digest(bytes)).as_str()))
    {
        return Err(DbError::Json("resume_checkpoint_corrupt".into()));
    }
    let status: String = row.try_get("study_status")?;
    if !matches!(status.as_str(), "running" | "completed") {
        return Err(DbError::Json(
            "resume_study_not_running_or_completed".into(),
        ));
    }
    let gate: Option<Value> = row.try_get("gate_result")?;
    if gate.is_some()
        && row.try_get::<bool, _>("expectancy_required")?
        && row
            .try_get::<Option<i64>, _>("expectancy_artifact_id")?
            .is_none()
    {
        return Err(DbError::Json("resume_gate_expectancy_missing".into()));
    }
    let gate = gate
        .map(|result| {
            Ok::<_, DbError>(Gate {
                result,
                accepted: row
                    .try_get::<Option<bool>, _>("gate_accepted")?
                    .ok_or_else(|| DbError::Json("resume_gate_incomplete".into()))?,
                mean: row.try_get("gate_mean")?,
                selected: row.try_get("gate_selected")?,
            })
        })
        .transpose()?;
    if let Some(gate)=&gate {
        if identity.get("nativeStudySha256").is_some() {
            crate::expectancy::resistance::verify_committed_in(&mut tx,job,identity,gate).await?;
        }
    }
    let result = ChainState {
        snapshot_committed: row
            .try_get::<Option<bool>, _>("committed")?
            .unwrap_or(false),
        checkpoint,
        checkpoint_sequence: row
            .try_get::<Option<i64>, _>("checkpoint_sequence")?
            .unwrap_or(0),
        search_result: if status == "completed" {
            row.try_get("search_result")?
        } else {
            None
        },
        replay_committed: row.try_get("replay_committed")?,
        gate,
    };
    if (result.checkpoint.is_some()
        || result.search_result.is_some()
        || result.replay_committed
        || result.gate.is_some())
        && !result.snapshot_committed
    {
        return Err(DbError::Json("resume_committed_input_missing".into()));
    }
    tx.commit().await?;
    Ok(result)
}

pub async fn save_checkpoint(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    bytes: &[u8],
    max_runtime_bytes: i64,
) -> Result<i64, DbError> {
    if bytes.is_empty() || bytes.len() > MAX_CHECKPOINT_BYTES || max_runtime_bytes <= 0 {
        return Err(DbError::Json("resume_checkpoint_resource_limit".into()));
    }
    let mut tx = pool.begin().await?;
    if !scheduler::fenced(&mut tx, job).await? {
        return Err(DbError::Json("resume checkpoint fence lost".into()));
    }
    sqlx::query("select pg_advisory_xact_lock(72423412)")
        .execute(&mut *tx)
        .await?;
    let row=sqlx::query("select identity,snapshot_manifest is not null committed,checkpoint_hash,checkpoint_sequence,reserved_bytes,snapshot_bytes from continuous_runtime_artifacts where generation_id=$1 for update")
        .bind(job.generation_id).fetch_optional(&mut *tx).await?.ok_or_else(||DbError::Json("resume checkpoint input absent".into()))?;
    if row.try_get::<Value, _>("identity")? != *identity || !row.try_get::<bool, _>("committed")? {
        return Err(DbError::Json(
            "resume checkpoint identity/input mismatch".into(),
        ));
    }
    if row
        .try_get::<i64, _>("reserved_bytes")?
        .saturating_sub(row.try_get::<i64, _>("snapshot_bytes")?)
        < bytes.len() as i64
    {
        return Err(DbError::Json(
            "resume checkpoint exceeds own storage reservation".into(),
        ));
    }
    let hash = format!("{:x}", Sha256::digest(bytes));
    if row
        .try_get::<Option<String>, _>("checkpoint_hash")?
        .as_deref()
        == Some(hash.as_str())
    {
        return Ok(row.try_get("checkpoint_sequence")?);
    }
    // Reservation includes two bounded checkpoint copies/WAL headroom at acquisition.
    let reserved: i64 = sqlx::query_scalar(
        "select coalesce(sum(reserved_bytes),0)::bigint from continuous_runtime_artifacts",
    )
    .fetch_one(&mut *tx)
    .await?;
    if reserved > max_runtime_bytes {
        return Err(DbError::Json(
            "resume aggregate storage resource_limit".into(),
        ));
    }
    let sequence=sqlx::query_scalar("update continuous_runtime_artifacts set checkpoint=$2,checkpoint_hash=$3,checkpoint_sequence=checkpoint_sequence+1,updated_at=now() where generation_id=$1 returning checkpoint_sequence")
        .bind(job.generation_id).bind(bytes).bind(hash).fetch_one(&mut *tx).await?;
    acknowledge_boundary(&mut tx, job).await?;
    tx.commit().await?;
    Ok(sequence)
}

/// A no-winner outcome has no downstream artifacts, including partially written ones.
pub async fn directional_no_winner(pool: &PgPool, job: &ChainJob, result: &Value) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    if !scheduler::fenced(&mut tx, job).await? { return Ok(false); }
    let valid = directional_no_winner_in(&mut tx, job, Some(result)).await?;
    tx.commit().await?;
    Ok(valid)
}

pub(super) async fn directional_no_winner_in(tx: &mut Transaction<'_, Postgres>, job: &ChainJob, result: Option<&Value>) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(r#"select exists(
        select 1 from continuous_generations g join optimization_studies s on s.id=g.study_id
        join continuous_runtime_artifacts a on a.generation_id=g.id
        where g.id=$1 and s.id=$2 and s.continuous_generation_id=g.id and s.origin='continuous'
        and s.status='completed' and ($3::jsonb is null or s.result=$3) and s.progress=s.result->'progress'
        and s.result->'best'='null'::jsonb and s.result->>'reason' in ('time_budget','trial_budget','space_exhausted')
        and a.snapshot_manifest is not null
        and g.result is null and g.accepted is null and g.expectancy_artifact_id is null
        and g.replay_manifest is null and g.replay_batch_id is null
        and a.gate_result is null and a.gate_accepted is null and a.gate_selected is null
        and a.gate_mean is null and not coalesce(a.gate_expectancy_required,false)
        and not exists(select 1 from replay_batches where continuous_generation_id=g.id)
        and not exists(select 1 from replay_runs where continuous_generation_id=g.id))"#)
        .bind(job.generation_id).bind(job.study_id).bind(result).fetch_one(&mut **tx).await?)
}

/// A completed generation no longer has a runtime identity or an active process head.
pub async fn completed_directional(pool: &PgPool, job: &ChainJob) -> Result<Option<(Value,Value,bool)>, DbError> {
    let mut tx = pool.begin().await?;
    if !scheduler::owns(&mut tx, &job.lease).await? { return Err(DbError::Json("directional lease lost".into())); }
    let saved = sqlx::query_as::<_,(Value,Value,bool)>(r#"select s.result,g.result,g.accepted from continuous_generations g
        join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id
        where g.id=$1 and g.owner_id=$2 and g.algorithm_id=$3 and g.config_revision=$4 and g.slot_id=$5
        and g.study_id=$6 and g.lease_token=$7 and g.spec=$8 and g.observation_cutoff=$9
        and g.execution_started_at=$10 and g.research_deadline=$11 and g.status='completed' and g.accepted is not null
        and s.status='completed' and s.origin='continuous' and s.owner_id=g.owner_id and s.progress=s.result->'progress'
        and case when g.accepted then exists(select 1 from adaptive_profile_handoffs h
            where h.generation_id=g.id and h.owner_id=g.owner_id and h.slot_id=g.slot_id and h.version=1)
            else not exists(select 1 from adaptive_profile_handoffs where generation_id=g.id) end
        and (jsonb_typeof(g.result->'best')='object' or (not g.accepted and g.result='{"best":null,"reason":"no_winner"}'::jsonb
        and g.replay_batch_id is null and g.replay_manifest is null and g.expectancy_artifact_id is null
        and not exists(select 1 from replay_batches where continuous_generation_id=g.id)
        and not exists(select 1 from replay_runs where continuous_generation_id=g.id)))"#)
        .bind(job.generation_id).bind(&job.lease.owner_id).bind(&job.algorithm_id).bind(job.config_revision)
        .bind(job.slot_id).bind(job.study_id).bind(job.lease.token).bind(&job.spec).bind(job.observation_cutoff)
        .bind(job.execution_started_at).bind(job.research_deadline).fetch_optional(&mut *tx).await?;
    if let Some((_, result, accepted)) = &saved && result["best"].is_object() {
        verify_directional_original(&mut tx, job, result, *accepted).await?;
    }
    tx.commit().await?;
    Ok(saved)
}

pub(super) async fn verify_directional_original(tx: &mut Transaction<'_,Postgres>, job: &ChainJob, result: &Value, accepted: bool) -> Result<(),DbError> {
    let (artifact,hash,key,identity) = sqlx::query_as::<_,(i64,String,String,Value)>(r#"select e.id,o.payload_sha256,e.artifact_key,e.identity
        from continuous_generations g join optimization_studies s on s.id=g.study_id and s.owner_id=g.owner_id
        join replay_batches b on b.id=g.replay_batch_id and b.continuous_generation_id=g.id and b.owner_id=g.owner_id
        join study_expectancy_artifacts e on e.id=g.expectancy_artifact_id and e.id=b.expectancy_artifact_id
        join study_original_outcomes o on o.artifact_id=e.id
        where g.id=$1 and g.owner_id=$2 and s.id=$3 and g.slot_id=$4 and g.algorithm_id=$5
        and e.owner_id=g.owner_id and e.source_generation_id=g.id and e.source_study_id=s.id and e.source_slot_id=g.slot_id
        and s.result->'best'=$6::jsonb->'best' and jsonb_typeof($6->'recommendation')=case when $7 then 'object' else 'null' end
        and $6->>'setupSetId'='batch-'||b.id and g.replay_manifest is not null
        and (g.status='completed' or exists(select 1 from continuous_runtime_artifacts a where a.generation_id=g.id
            and a.gate_expectancy_required and a.gate_accepted=$7 and a.gate_selected=$6->'selectedCell'
            and a.gate_result->'analysis'=$6->'analytics' and a.gate_mean=($6->>'meanExpectancy')::float8))
        for share of g,s,b,e,o"#)
        .bind(job.generation_id).bind(&job.lease.owner_id).bind(job.study_id).bind(job.slot_id).bind(&job.algorithm_id)
        .bind(result).bind(accepted).fetch_optional(&mut **tx).await?.ok_or_else(||DbError::Json("directional_original_missing".into()))?;
    let source: crate::expectancy::ArtifactIdentity = serde_json::from_value(identity).map_err(crate::json_error)?;
    if crate::expectancy::artifact_key(&source)? != key || source.owner_id != job.lease.owner_id
        || source.generation_id != job.generation_id || source.study_id != job.study_id || source.slot_id != job.slot_id
        || source.observation_cutoff != job.observation_cutoff || source.provenance != result["best"]["provenance"]
        || source.effective_analytics != result["best"]["analytics"] || Some(source.tp_pct) != result["selectedCell"]["tpPct"].as_f64()
        || Some(source.sl_pct) != result["selectedCell"]["slPct"].as_f64() {
        return Err(DbError::Json("directional_original_mismatch".into()));
    }
    crate::study_display::verify_original_in(tx,artifact,&hash,"original-historical-close-1").await
}

pub async fn save_gate(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    gate: &Gate,
) -> Result<bool, DbError> {
    save_gate_inner(pool, job, identity, gate, None, None).await
}

/// New post-chain boundary: numbers and gate commit together. Legacy save_gate
/// stays compatible with pre-extension gates; never retroactively require input
/// that an earlier valid gate was allowed to release.
pub async fn save_gate_with_expectancy(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    gate: &Gate,
    artifact: Option<(&crate::expectancy::ArtifactIdentity, &Value)>,
) -> Result<bool, DbError> {
    if gate.selected.is_some() && artifact.is_none() {
        return Err(DbError::Json("post_chain_expectancy_missing".into()));
    }
    save_gate_inner(pool, job, identity, gate, artifact, None).await
}

/// Native timestamped CLOSE-entry capture is sealed alongside the unchanged
/// numerical artifact/gate; no runtime-chunk lifetime or new research run.
pub async fn save_gate_with_expectancy_minutes(
    pool:&PgPool, job:&ChainJob, identity:&Value, gate:&Gate,
    artifact:Option<(&crate::expectancy::ArtifactIdentity,&Value)>, minutes:Option<&[crate::study_display::OriginalMinute]>,
)->Result<bool,DbError> {
    if gate.selected.is_some() && (artifact.is_none() || minutes.is_none()) {
        return Err(DbError::Json("post_chain_original_minutes_missing".into()));
    }
    save_gate_inner(pool,job,identity,gate,artifact,minutes).await
}

async fn save_gate_inner(
    pool: &PgPool,
    job: &ChainJob,
    identity: &Value,
    gate: &Gate,
    artifact: Option<(&crate::expectancy::ArtifactIdentity, &Value)>,
    minutes: Option<&[crate::study_display::OriginalMinute]>,
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    if !scheduler::fenced(&mut tx, job).await? {
        return Ok(false);
    }
    let required = artifact.is_some();
    let native=artifact.map(|(source,_)|crate::expectancy::resistance::decode_proof(source)).transpose()?.flatten();
    if resistance::original_required_in(&mut tx,job.generation_id).await? && (native.is_none() || minutes.is_none()) {
        return Err(DbError::Json("native_original_required_before_gate".into()));
    }
    if let Some((source, numerical)) = artifact {
        if let Some(proof)=native {
            crate::expectancy::resistance::validate_gate(source,numerical,identity,gate)?;
            let snapshot:Value=sqlx::query_scalar("select snapshot_manifest from continuous_runtime_artifacts where generation_id=$1 and identity=$2 and snapshot_manifest is not null")
                .bind(job.generation_id).bind(identity).fetch_one(&mut *tx).await?;
            if snapshot["version"]!=2 || snapshot["snapshotHash"]!=source.provenance["snapshotHash"] || snapshot["capturedAt"]!=source.provenance["capturedAt"] {
                return Err(DbError::Json("native_original_frozen_manifest_mismatch".into()));
            }
            let points=minutes.ok_or_else(||DbError::Json("native_original_minutes_missing".into()))?;
            let id=crate::expectancy::seal_for_chain_in(&mut tx,job,source,numerical).await?;
            crate::study_display::seal_native_continuous_in(&mut tx,id,points,&proof.minutes_sha256).await?;
            crate::expectancy::resistance::publish_reference_in(&mut tx,source,&proof).await?;
        }else{
            let id=crate::expectancy::seal_for_chain_in(&mut tx, job, source, numerical).await?;
            if let Some(points)=minutes {crate::study_display::seal_native_in(&mut tx,id,points).await?;}
        }
    }
    let written=sqlx::query("update continuous_runtime_artifacts set gate_result=$3,gate_accepted=$4,gate_mean=$5,gate_selected=$6,gate_expectancy_required=$7,updated_at=now() where generation_id=$1 and identity=$2 and snapshot_manifest is not null and gate_result is null")
        .bind(job.generation_id).bind(identity).bind(&gate.result).bind(gate.accepted).bind(gate.mean).bind(&gate.selected).bind(required).execute(&mut *tx).await?.rows_affected();
    if written == 0 {
        let matches:bool=sqlx::query_scalar("select exists(select 1 from continuous_runtime_artifacts where generation_id=$1 and identity=$2 and gate_result=$3 and gate_accepted=$4 and gate_mean is not distinct from $5 and gate_selected is not distinct from $6 and gate_expectancy_required=$7)")
            .bind(job.generation_id).bind(identity).bind(&gate.result).bind(gate.accepted).bind(gate.mean).bind(&gate.selected).bind(required).fetch_one(&mut *tx).await?;
        if !matches {
            return Err(DbError::Json(
                "resume gate identity/immutable result mismatch".into(),
            ));
        }
    } else {
        acknowledge_boundary(&mut tx, job).await?;
    }
    if !scheduler::owns(&mut tx, &job.lease).await? {
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
}

/// Reclaim private runtime data only. Completed research/replay/live are never deleted.
pub(super) async fn reclaim_terminal_in(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
) -> Result<u64, DbError> {
    Ok(sqlx::query("delete from continuous_runtime_artifacts a using continuous_generations g where a.generation_id=g.id and g.owner_id=$1 and g.status<>'running' and not (a.identity ? 'nativeStudySha256' and coalesce(a.gate_expectancy_required,false))").bind(owner).execute(&mut **tx).await?.rows_affected())
}

pub async fn reclaim_orphans(pool: &PgPool) -> Result<u64, DbError> {
    let mut tx = pool.begin().await?;
    // A terminal transition fences all writers before reclaim; foreign keys own true orphans.
    let count=sqlx::query("delete from continuous_runtime_artifacts a using continuous_generations g where a.generation_id=g.id and g.status<>'running' and not (a.identity ? 'nativeStudySha256' and coalesce(a.gate_expectancy_required,false))").execute(&mut *tx).await?.rows_affected();
    tx.commit().await?;
    // Derived numeric/image artifacts have real generation/replay/live owners,
    // independent of the disposable runtime rows above. Never evict by age.
    crate::expectancy::collect_unreferenced(pool, 100).await?;
    Ok(count)
}
