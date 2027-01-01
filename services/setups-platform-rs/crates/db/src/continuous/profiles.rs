//! Independent live control. Research contributes only committed candidate handoffs.
//! All collections are request/tick-local and bounded; scientific snapshots stay in DB.
use super::{live, owner_lock};
use crate::DbError;
use crate::diagnostics::{self, Level};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_domain::parameter_metadata::{AdaptiveLivePath, algorithm_registration};
use sqlx::{PgPool, Postgres, Row, Transaction};

pub mod native_activation;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProfileLimits {
    pub total_profiles: i32,
    pub running_profiles: i32,
}
impl ProfileLimits {
    pub fn validate(self) -> Result<Self, DbError> {
        if !(1..=10000).contains(&self.total_profiles)
            || !(1..=self.total_profiles).contains(&self.running_profiles)
        {
            return Err(DbError::Json("invalid adaptive profile limits".into()));
        }
        Ok(self)
    }
}
pub(super) async fn limits_in(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
) -> Result<ProfileLimits, DbError> {
    let limits:Value=sqlx::query_scalar("select coalesce((select jsonb_build_object('totalProfiles',total_profiles,'runningProfiles',running_profiles) from adaptive_profile_limits where owner_id=$1),(select value from settings where key='adaptiveProfileLimits'))")
        .bind(owner).fetch_one(&mut **tx).await?;
    serde_json::from_value::<ProfileLimits>(limits)
        .map_err(crate::json_error)?
        .validate()
}
pub async fn limits(pool: &PgPool, owner: &str) -> Result<ProfileLimits, DbError> {
    let mut tx = pool.begin().await?;
    let value = limits_in(&mut tx, owner).await?;
    tx.commit().await?;
    Ok(value)
}

/// Deployment/admin configuration. Deliberately not exposed in profile commands.
pub async fn configure_default_limits(pool: &PgPool, limits: ProfileLimits) -> Result<(), DbError> {
    limits.validate()?;
    crate::settings_set(pool, "adaptiveProfileLimits", &json!(limits)).await
}

pub async fn permission(pool: &PgPool, owner: &str, algorithm: &str) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(
        "select enabled from adaptive_live_permissions where owner_id=$1 and algorithm_id=$2",
    )
    .bind(owner)
    .bind(algorithm)
    .fetch_optional(pool)
    .await?
    .unwrap_or(false))
}
pub enum PermissionOutcome {
    Saved,
    Conflict(&'static str),
}

pub async fn set_permission(
    pool: &PgPool,
    owner: &str,
    algorithm: &str,
    enabled: bool,
) -> Result<PermissionOutcome, DbError> {
    if enabled && is_native_adaptive(algorithm) && !native_activation::AUTHORITY_CUT_READY {
        return Ok(PermissionOutcome::Conflict(
            "native_activation_authority_cut_closed",
        ));
    }
    let mut tx = pool.begin().await?;
    owner_lock(&mut tx, owner).await?;
    sqlx::query("insert into adaptive_live_permissions(owner_id,algorithm_id,enabled) values($1,$2,$3) on conflict(owner_id,algorithm_id) do update set enabled=excluded.enabled")
        .bind(owner).bind(algorithm).bind(enabled).execute(&mut *tx).await?;
    // Transitional read projection only; research orchestration does not own this flag.
    sqlx::query("update continuous_processes set config=jsonb_set(config,'{adaptiveEnabled}',$3) where owner_id=$1 and algorithm_id=$2")
        .bind(owner).bind(algorithm).bind(json!(enabled)).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(PermissionOutcome::Saved)
}

/// Live owner calls this AFTER joining the previous tick, discarding fenced
/// warmup and reconciling RAM. A GET never acknowledges a drain.
pub async fn acknowledge_stops(pool: &PgPool, owner: &str) -> Result<(), DbError> {
    let mut tx = pool.begin().await?;
    let ids:Vec<i64>=sqlx::query_scalar("update adaptive_profiles p set stop_pending=false,
        archived_source_study_id=case when delete_requested then source_study_id else archived_source_study_id end,
        source_study_id=case when delete_requested then null else source_study_id end,
        deleted_at=case when delete_requested then now() else deleted_at end,updated_at=now()
        where p.id in(select id from adaptive_profiles where owner_id=$1 and not desired_running and stop_pending order by id limit 100 for update skip locked) returning id")
        .bind(owner).fetch_all(&mut *tx).await?;
    if !ids.is_empty() {
        sqlx::query(
            "update continuous_slots set status='stopped',updated_at=now() where id=any($1)",
        )
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
        sqlx::query("update adaptive_live_warmup_lane set slot_id=null,generation_id=null,lease_owner=null,lease_until=null,lease_token=lease_token+1 where slot_id=any($1)")
            .bind(&ids).execute(&mut *tx).await?;
        sqlx::query("delete from adaptive_live_checkpoints where slot_id=any($1) and exists(select 1 from adaptive_profiles p where p.id=adaptive_live_checkpoints.slot_id and p.deleted_at is not null)")
            .bind(&ids).execute(&mut *tx).await?;
        sqlx::query("delete from adaptive_profile_stopped_checkpoints where profile_id=any($1) and exists(select 1 from adaptive_profiles p where p.id=adaptive_profile_stopped_checkpoints.profile_id and p.deleted_at is not null)")
            .bind(&ids).execute(&mut *tx).await?;
        crate::telegram::routes::purge_profile_routes(&mut tx,owner,&ids).await?;
    }
    tx.commit().await?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProfileCommand {
    pub expected_revision: i64,
    pub expected_generation_id: i64,
    pub request_id: String,
}
impl ProfileCommand {
    pub fn validate(&self) -> Result<(), DbError> {
        if self.expected_revision <= 0
            || self.expected_generation_id <= 0
            || !(16..=128).contains(&self.request_id.len())
            || !self
                .request_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(DbError::Json("invalid profile command identity".into()));
        }
        Ok(())
    }
}
pub enum CommandOutcome {
    Applied(Value),
    NotFound,
    Conflict(&'static str),
    Limited { resource: &'static str, limit: i32 },
}

fn handoff_diagnostics(
    generation: i64,
    profile: i64,
    study: Option<i64>,
    algorithm: &str,
) -> Value {
    json!({"component":"continuous.profiles","stage":"handoff_consume","generation_id":generation,
        "profile_id":profile,"slot_id":profile,"study_id":study,"algorithm_id":algorithm})
}

/// At most 32 durable events per tick. Blocked outcomes are visible and do not
/// hold the research queue or accumulate retry payloads in memory.
pub async fn accept_handoffs(pool: &PgPool, owner: &str) -> Result<usize, DbError> {
    let started = std::time::Instant::now();
    // Transaction-local, at most 32 scalar projections. Discard on rollback;
    // never report a handoff accepted before its COMMIT is acknowledged.
    let mut events = Vec::new();
    let result = accept_handoffs_inner(pool, owner, &mut events).await;
    match &result {
        Ok(_) => {
            for mut fields in events {
                fields["duration_ms"] = (started.elapsed().as_millis() as u64).into();
                let level = if fields["outcome"] == "blocked" {
                    Level::Warn
                } else {
                    Level::Info
                };
                diagnostics::emit(level, "continuous_profile_handoff_finished", fields);
            }
        }
        Err(error) => {
            let mut fields = events.pop().unwrap_or_else(
                || json!({"component":"continuous.profiles","stage":"handoff_consume"}),
            );
            fields["outcome"] = "error".into();
            fields["error_code"] = diagnostics::db_error_code(error).into();
            fields["admission_state"] = "not_confirmed".into();
            fields.as_object_mut().unwrap().remove("reason");
            fields.as_object_mut().unwrap().remove("desired_running");
            fields["duration_ms"] = (started.elapsed().as_millis() as u64).into();
            diagnostics::emit(Level::Error, "continuous_profile_handoff_finished", fields);
        }
    }
    result
}

pub(crate) fn is_native_adaptive(algorithm: &str) -> bool {
    matches!(
        algorithm_registration(algorithm).map(|entry| entry.adaptive),
        Some(AdaptiveLivePath::Native)
    )
}

async fn accept_handoffs_inner(
    pool: &PgPool,
    owner: &str,
    events: &mut Vec<Value>,
) -> Result<usize, DbError> {
    let mut connection =
        diagnostics::pool_operation(pool, "profile_handoff", "acquire_probe", pool.acquire())
            .await?;
    let due:bool=diagnostics::pool_operation(pool,"profile_handoff","probe",
        sqlx::query_scalar("select exists(select 1 from adaptive_profile_handoffs where owner_id=$1 and status='pending')").bind(owner).fetch_one(&mut *connection)).await?;
    drop(connection);
    if !due {
        return Ok(0);
    }
    let mut tx =
        diagnostics::pool_operation(pool, "profile_handoff", "acquire_transaction", pool.begin())
            .await?;
    owner_lock(&mut tx, owner).await?;
    let limits = limits_in(&mut tx, owner).await?;
    let rows=sqlx::query("select h.generation_id,h.slot_id,g.algorithm_id,s.min_setups_per_day::text frequency,g.study_id,g.config_revision,g.live_init_attempts,g.live_init_attempt_limit,(extract(epoch from (clock_timestamp()-h.created_at))*1000)::bigint handoff_age_ms from adaptive_profile_handoffs h join continuous_generations g on g.id=h.generation_id join continuous_slots s on s.id=h.slot_id where h.owner_id=$1 and h.status='pending' and g.status='completed' and g.accepted order by h.generation_id limit 32 for update of h")
        .bind(owner).fetch_all(&mut *tx).await?;
    let count = rows.len();
    if count > 0 {
        diagnostics::emit(
            Level::Info,
            "continuous_profile_handoff_started",
            json!({"component":"continuous.profiles","stage":"handoff_consume","handoff_count":count}),
        );
    }
    for row in rows {
        let id: i64 = row.try_get("slot_id")?;
        let generation: i64 = row.try_get("generation_id")?;
        let algorithm: &str = row.try_get("algorithm_id")?;
        let mut fields = handoff_diagnostics(generation, id, row.try_get("study_id")?, algorithm);
        fields["config_revision"] = row.try_get::<i64, _>("config_revision")?.into();
        fields["attempt"] = row.try_get::<i32, _>("live_init_attempts")?.into();
        fields["attempt_limit"] = row.try_get::<i32, _>("live_init_attempt_limit")?.into();
        fields["handoff_age_ms"] = row.try_get::<i64, _>("handoff_age_ms")?.into();
        events.push(fields);
        let fields = events.last_mut().unwrap();
        let current=sqlx::query("select accepted_generation_id,desired_running,control_revision from adaptive_profiles where id=$1 for update")
            .bind(id).fetch_optional(&mut *tx).await?;
        fields["previous_accepted_generation_id"] = json!(
            current
                .as_ref()
                .map(|r| r.get::<i64, _>("accepted_generation_id"))
        );
        fields["control_revision"] = current
            .as_ref()
            .map_or(1, |r| r.get::<i64, _>("control_revision"))
            .into();
        if current
            .as_ref()
            .is_some_and(|r| r.get::<i64, _>("accepted_generation_id") >= generation)
        {
            fields["outcome"] = "superseded".into();
            fields["reason"] = "newer_or_same_accepted_generation".into();
            sqlx::query(
                "update adaptive_profile_handoffs set status='superseded' where generation_id=$1",
            )
            .bind(generation)
            .execute(&mut *tx)
            .await?;
            continue;
        }
        if let Some(study) = row.try_get::<Option<i64>, _>("study_id")? {
            let reserved: bool = sqlx::query_scalar(
                "select exists(select from adaptive_profiles where owner_id=$1
                 and source_study_id=$2 and deleted_at is null)",
            )
            .bind(owner)
            .bind(study)
            .fetch_one(&mut *tx)
            .await?;
            if reserved {
                fields["outcome"] = "blocked".into();
                fields["reason"] = "profile_already_exists_for_study".into();
                sqlx::query("update adaptive_profile_handoffs set status='blocked',error=$2 where generation_id=$1")
                    .bind(generation).bind(json!({"code":"profile_already_exists_for_study"}))
                    .execute(&mut *tx).await?;
                continue;
            }
        }
        let mut running = current
            .as_ref()
            .is_none_or(|r| r.get::<bool, _>("desired_running"));
        let mut error = None;
        if current.is_none() {
            let total: i64 =
                sqlx::query_scalar("select count(*) from adaptive_profiles where owner_id=$1 and deleted_at is null")
                    .bind(owner)
                    .fetch_one(&mut *tx)
                    .await?;
            if total >= i64::from(limits.total_profiles) {
                fields["outcome"] = "blocked".into();
                fields["reason"] = "profile_total_limit".into();
                fields["limit"] = limits.total_profiles.into();
                sqlx::query("update adaptive_profile_handoffs set status='blocked',error=$2 where generation_id=$1")
                    .bind(generation).bind(json!({"code":"profile_total_limit","limit":limits.total_profiles})).execute(&mut *tx).await?;
                continue;
            }
            let active: i64 = sqlx::query_scalar(
                "select count(*) from adaptive_profiles where owner_id=$1 and desired_running and deleted_at is null",
            )
            .bind(owner)
            .fetch_one(&mut *tx)
            .await?;
            if active >= i64::from(limits.running_profiles) {
                running = false;
                error =
                    Some(json!({"code":"profile_running_limit","limit":limits.running_profiles}));
            }
            sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,desired_running,accepted_generation_id,error) values($1,$2,$3,$4::text::numeric,$5,$6,$7)")
                .bind(id).bind(owner).bind(algorithm).bind(row.try_get::<String,_>("frequency")?)
                .bind(running).bind(generation).bind(&error).execute(&mut *tx).await?;
            if running && is_native_adaptive(algorithm) {
                native_activation::initial_handoff_epoch_in(&mut tx,owner,id,generation).await?;
            }
        } else {
            live::supersede_pending(&mut tx, id).await?;
            sqlx::query("update adaptive_profiles set accepted_generation_id=$2,error=null,updated_at=now() where id=$1")
                .bind(id).bind(generation).execute(&mut *tx).await?;
        }
        // Do not change the control revision on replacement: pre-watermark
        // deliveries remain valid. Generation pointer fences superseded work.
        sqlx::query("update continuous_slots set pending_generation_id=case when $3 then $2 else null end,pending_status=case when $3 then 'warming' else null end,pending_error=$4,readiness_frontier=null,status=case when exists(select 1 from adaptive_profiles p where p.id=$1 and p.stop_pending) then 'stopping' when not $3 then 'stopped' when active_generation_id is not null then 'active' else 'warming' end,study_id=$5,updated_at=now() where id=$1")
            .bind(id).bind(generation).bind(running).bind(&error).bind(row.try_get::<Option<i64>,_>("study_id")?).execute(&mut *tx).await?;
        sqlx::query("update adaptive_profile_handoffs set status='accepted',error=$2 where generation_id=$1")
            .bind(generation).bind(&error).execute(&mut *tx).await?;
        fields["outcome"] = "accepted".into();
        fields["desired_running"] = running.into();
        fields["admission_state"] = if running { "awaiting_claim" } else { "stopped" }.into();
        fields["reason"] = if running {
            "candidate_pending"
        } else if error.is_some() {
            "profile_running_limit"
        } else {
            "profile_stopped"
        }
        .into();
    }
    tx.commit().await?;
    Ok(count)
}

/// A coherent lightweight profile projection; retained even if research stops
/// or the pairing is removed. Heavy immutable spec/result is detail-only.
pub async fn list(
    pool: &PgPool,
    owner: &str,
    algorithm: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Value, DbError> {
    if offset < 0 || !(1..=100).contains(&limit) {
        return Err(DbError::Json("invalid profile pagination".into()));
    }
    let mut tx = pool.begin().await?;
    sqlx::query("set transaction isolation level repeatable read, read only")
        .execute(&mut *tx)
        .await?;
    let rows = page_in(&mut tx, owner, algorithm, offset, limit, false).await?;
    let total:i64=sqlx::query_scalar("select count(*) from adaptive_profiles where owner_id=$1 and deleted_at is null and ($2::text is null or algorithm_id=$2)")
        .bind(owner).bind(algorithm).fetch_one(&mut *tx).await?;
    let blocked:Vec<Value>=sqlx::query_scalar("select jsonb_build_object('generationId',h.generation_id,'slotId',h.slot_id,'error',h.error) from adaptive_profile_handoffs h join continuous_generations g on g.id=h.generation_id where h.owner_id=$1 and h.status='blocked' and ($2::text is null or g.algorithm_id=$2) order by h.generation_id desc limit 50")
        .bind(owner).bind(algorithm).fetch_all(&mut *tx).await?;
    let limits = limits_in(&mut tx, owner).await?;
    tx.commit().await?;
    Ok(json!({"profiles":rows,"total":total,"offset":offset,"limit":limit,"limits":limits,"blockedHandoffs":blocked}))
}

async fn page_in(tx: &mut Transaction<'_, Postgres>, owner: &str, algorithm: Option<&str>, offset: i64, limit: i64, active: bool) -> Result<Vec<Value>, DbError> {
    let mut rows:Vec<Value>=sqlx::query_scalar(r#"select jsonb_build_object(
      'id',p.id,'algorithmId',p.algorithm_id,'minSetupsPerDay',p.min_setups_per_day,
      'kind',p.kind,'sourceStudyId',p.source_study_id,'deletePending',p.stop_pending and p.delete_requested,'deleteRequested',p.delete_requested,
      'desiredRunning',p.desired_running,'controlRevision',p.control_revision,
      'acceptedGenerationId',p.accepted_generation_id,'activeGenerationId',s.active_generation_id,
      'activeStatus',case when p.desired_running and a.enabled and s.active_generation_id is not null and exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb) then 'active' else 'inactive' end,
      'status',case when p.stop_pending then 'stopping' when not p.desired_running then 'stopped' else s.status end,
      'pendingGenerationId',s.pending_generation_id,'pendingStatus',s.pending_status,'pendingError',coalesce(s.pending_error,p.error),
      'error',p.error,'adaptiveEnabled',a.enabled,'liveWatermark',s.live_watermark,
      'liveInitialization',g.live_initialization,'readiness',coalesce(g.live_readiness,'[]'::jsonb),
      '_spec',jsonb_build_object('instruments',g.spec->'instruments'),'readinessFrontier',s.readiness_frontier,
      'direction',case when g.id is not null then g.spec->'direction' else c.spec->'direction' end,
      'blockingReason',case when not a.enabled then 'adaptive_permission_disabled' when not exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb) then 'global_live_disabled' when p.algorithm_id=any($5::text[]) and not $6::boolean then 'native_activation_authority_cut_closed' else null end,
      'studyId',coalesce(c.study_id,p.source_study_id),'activeStudyId',coalesce(g.study_id,p.source_study_id),'pendingStudyId',coalesce(n.study_id,p.source_study_id),
      'meanExpectancy',case when c.algorithm_id = any($5::text[]) then (case when g.id is not null then g.result else c.result end#>>'{analytics,winner,mean_score}')::double precision else case when g.id is not null then coalesce((g.result->>'meanExpectancy')::double precision,s.mean_expectancy) else (c.result->>'meanExpectancy')::double precision end end,
      'selectedCell',case when c.algorithm_id = any($5::text[]) then case when g.id is not null then g.result else c.result end#>'{analytics,winner,recommendation}' else case when g.id is not null then g.result->'selectedCell' else c.result->'selectedCell' end end,
      'trendMode',case when g.id is not null then coalesce(g.spec->'trendMode','"mean"'::jsonb) else coalesce(c.spec->'trendMode','"mean"'::jsonb) end,
      'trendBlendLambda',case when (case when g.id is not null then g.spec else c.spec end)->>'trendMode'='blend' then coalesce((case when g.id is not null then g.spec else c.spec end)->'trendBlendLambda','0.7'::jsonb) else null end,
      'pendingAttempts',coalesce(n.live_init_attempts,c.live_init_attempts),
      'attemptLimit',coalesce(n.live_init_attempt_limit,c.live_init_attempt_limit),
      'initializationStatus',coalesce(n.live_init_status,c.live_init_status),
      'inResearchQueue',s.enabled,'updatedAt',greatest(p.updated_at,s.updated_at))
      from adaptive_profiles p join adaptive_live_permissions a using(owner_id,algorithm_id)
      join continuous_slots s on s.id=p.id join continuous_generations c on c.id=p.accepted_generation_id
      left join continuous_generations g on g.id=s.active_generation_id
      left join continuous_generations n on n.id=s.pending_generation_id
      where p.owner_id=$1 and p.deleted_at is null and ($2::text is null or p.algorithm_id=$2)
        and (not $7 or (p.desired_running and a.enabled and s.active_generation_id is not null and exists(select from settings where key='live' and value->'enabled'='true'::jsonb)))
      order by p.id offset $3 limit $4"#)
        .bind(owner).bind(algorithm).bind(offset).bind(limit)
        .bind(live::native_adaptive_ids()).bind(native_activation::AUTHORITY_CUT_READY).bind(active).fetch_all(&mut **tx).await?;
    for value in &mut rows {
        let spec = value
            .as_object_mut()
            .and_then(|v| v.remove("_spec"))
            .ok_or_else(|| DbError::Json("missing profile readiness scope".into()))?;
        let readiness = value
            .as_object_mut()
            .and_then(|v| v.remove("readiness"))
            .ok_or_else(|| DbError::Json("missing profile readiness".into()))?;
        value["liveReadinessSummary"] = match value["activeGenerationId"].as_i64() {
            Some(id) => json!(live::readiness_summary(
                id,
                &spec,
                &serde_json::from_value::<Vec<live::LiveInstrumentReadiness>>(readiness)
                    .map_err(crate::json_error)?
            )?),
            None => Value::Null,
        };
    }
    Ok(rows)
}

pub async fn summary_page(pool: &PgPool, owner: &str, offset: i64, limit: i64, active: bool) -> Result<(Vec<Value>, Vec<Value>, i64), DbError> {
    if offset < 0 || !(1..=100).contains(&limit) {
        return Err(DbError::Json("invalid profile pagination".into()));
    }
    let mut tx = pool.begin().await?;
    sqlx::query("set transaction isolation level repeatable read, read only").execute(&mut *tx).await?;
    let count:i64=sqlx::query_scalar("select count(*) from adaptive_profiles p join adaptive_live_permissions a using(owner_id,algorithm_id)
        join continuous_slots s on s.id=p.id where p.owner_id=$1 and p.deleted_at is null
        and (not $2 or (p.desired_running and a.enabled and s.active_generation_id is not null and exists(select from settings where key='live' and value->'enabled'='true'::jsonb)))")
        .bind(owner).bind(active).fetch_one(&mut *tx).await?;
    let mut rows = page_in(&mut tx,owner,None,offset,limit,active).await?;
    // Match the source to the same generation as selectedCell and meanExpectancy.
    for row in &mut rows {
        row["source"] = if row["activeGenerationId"].is_number() {
            json!({"studyId":row["activeStudyId"],"generationId":row["activeGenerationId"]})
        } else {
            json!({"studyId":row["studyId"],"generationId":row["acceptedGenerationId"]})
        };
    }
    // Both halves share one snapshot, including pages crossing the kind boundary.
    let (fixed_count,fixed):(i64,Value)=sqlx::query_as("with eligible as materialized (
        select p.id,p.algorithm_id,p.label,p.algorithm_version,p.fixed_analytics,p.enabled,p.updated_at,
          case when p.enabled and not coalesce(l.value->'enabled'='true'::jsonb,false) then
            jsonb_build_object('state','waiting','detail',jsonb_build_object('waitingReason','live_disabled'))
          when s.state is not null then jsonb_build_object('state',s.state,'ready',s.ready,'total',s.total,'waiting',s.waiting,
            'errors',s.errors,'detail',s.detail,'lastScanAt',s.last_scan_at,'updatedAt',s.updated_at) end as status
        from fixed_live_profiles p left join settings l on l.key='live'
        left join fixed_live_profile_status s on s.profile_id=p.id and p.enabled and s.updated_at>=p.updated_at and s.updated_at>=l.updated_at
        where p.owner_id=$1 and not p.delete_requested and (not $2 or (l.value->'enabled'='true'::jsonb and s.state in ('ready','partial') and s.ready>0)))
        select count(*),coalesce((select jsonb_agg(jsonb_build_object('id',id,'algorithmId',algorithm_id,'label',label,
            'algorithmVersion',algorithm_version,'fixedAnalytics',fixed_analytics,'enabled',enabled,'status',status,'updatedAt',updated_at) order by algorithm_id,id)
          from (select * from eligible order by algorithm_id,id offset $3 limit $4) page),'[]'::jsonb) from eligible")
        .bind(owner).bind(active).bind((offset-count).max(0)).bind(limit-rows.len() as i64).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok((rows,serde_json::from_value(fixed).map_err(crate::json_error)?,count+fixed_count))
}
pub async fn detail(pool: &PgPool, owner: &str, id: i64) -> Result<Option<Value>, DbError> {
    let mut result:Option<Value>=sqlx::query_scalar("select jsonb_build_object('id',p.id,'ownerId',p.owner_id,'algorithmId',p.algorithm_id,'minSetupsPerDay',p.min_setups_per_day,'kind',p.kind,'sourceStudyId',p.source_study_id,'deletePending',p.stop_pending and p.delete_requested,'deleteRequested',p.delete_requested,'desiredRunning',p.desired_running,'controlRevision',p.control_revision,'acceptedGenerationId',p.accepted_generation_id,'activeGenerationId',s.active_generation_id,'pendingGenerationId',s.pending_generation_id,'status',case when p.stop_pending then 'stopping' when p.desired_running then s.status else 'stopped' end,'error',p.error,'liveWatermark',s.live_watermark,'spec',g.spec,'result',g.result,'readiness',g.live_readiness,'initialization',g.live_initialization,'attempts',g.live_init_attempts,'attemptLimit',g.live_init_attempt_limit,'initializationStatus',g.live_init_status,'updatedAt',p.updated_at) from adaptive_profiles p join continuous_slots s on s.id=p.id join continuous_generations g on g.id=p.accepted_generation_id where p.owner_id=$1 and p.id=$2 and p.deleted_at is null")
        .bind(owner).bind(id).fetch_optional(pool).await?;
    if let Some(value) = result.as_mut() {
        value["limits"] = json!(limits(pool, owner).await?);
    }
    Ok(result)
}

pub async fn command(
    pool: &PgPool,
    owner: &str,
    id: i64,
    play: bool,
    request: &ProfileCommand,
) -> Result<CommandOutcome, DbError> {
    request.validate()?;
    let action = if play { "play" } else { "stop" };
    let mut tx = pool.begin().await?;
    sqlx::query(
        "select set_config('statement_timeout','2000',true),set_config('lock_timeout','1000',true)",
    )
    .execute(&mut *tx)
    .await?;
    owner_lock(&mut tx, owner).await?;
    if let Some(prior) =
        sqlx::query("select * from adaptive_profile_commands where owner_id=$1 and request_id=$2")
            .bind(owner)
            .bind(&request.request_id)
            .fetch_optional(&mut *tx)
            .await?
    {
        if prior.try_get::<i64, _>("profile_id")? != id
            || prior.try_get::<String, _>("action")? != action
            || prior.try_get::<i64, _>("expected_revision")? != request.expected_revision
            || prior.try_get::<i64, _>("expected_generation_id")? != request.expected_generation_id
        {
            return Ok(CommandOutcome::Conflict("profile_command_key_conflict"));
        }
        return Ok(CommandOutcome::Applied(prior.try_get("receipt")?));
    }
    let row=sqlx::query("select p.*,g.algorithm_id native_generation_algorithm,g.status native_generation_status,g.accepted native_generation_accepted,g.result->>'format' native_generation_format,g.live_init_attempts,g.live_init_attempt_limit,g.live_init_status,jsonb_build_object('attempts',g.live_init_attempts,'attemptLimit',g.live_init_attempt_limit,'status',g.live_init_status,'error',s.pending_error,'deadline',g.live_init_deadline,'nextAttemptAt',g.live_init_next_attempt_at,'initialization',g.live_initialization) before_state from adaptive_profiles p join continuous_generations g on g.id=p.accepted_generation_id join continuous_slots s on s.id=p.id where p.id=$1 and p.owner_id=$2 for update of p")
        .bind(id).bind(owner).fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(CommandOutcome::NotFound);
    };
    if row.try_get::<String, _>("kind")? == "manual" {
        return Ok(CommandOutcome::Conflict("manual_profile_use_delete"));
    }
    if row.try_get::<i64, _>("control_revision")? != request.expected_revision
        || row.try_get::<i64, _>("accepted_generation_id")? != request.expected_generation_id
    {
        return Ok(CommandOutcome::Conflict("profile_revision_changed"));
    }
    if play && row.try_get::<bool, _>("stop_pending")? {
        return Ok(CommandOutcome::Conflict("profile_stopping"));
    }
    let was_running: bool = row.try_get("desired_running")?;
    let is_native = is_native_adaptive(row.try_get("algorithm_id")?);
    // Receipt replay above remains exact; Stop below remains available.
    if is_native && play && !native_activation::AUTHORITY_CUT_READY {
        return Ok(CommandOutcome::Conflict("native_activation_authority_cut_closed"));
    }
    if is_native && play && (row.try_get::<String,_>("native_generation_algorithm")?!="resistance_short"
        || row.try_get::<String,_>("native_generation_status")?!="completed"
        || !row.try_get::<bool,_>("native_generation_accepted")?
        || row.try_get::<Option<String>,_>("native_generation_format")?.as_deref()!=Some("resistance-continuous-v1")) {
        return Ok(CommandOutcome::Conflict("native_accepted_snapshot_unavailable"));
    }
    let attempts: i32 = row.try_get("live_init_attempts")?;
    let mut attempt_limit: i32 = row.try_get("live_init_attempt_limit")?;
    let exhausted = row
        .try_get::<Option<String>, _>("live_init_status")?
        .as_deref()
        == Some("exhausted")
        || (!was_running && attempts >= attempt_limit);
    if play && !was_running {
        let cap = limits_in(&mut tx, owner).await?;
        let count: i64 = sqlx::query_scalar(
            "select count(*) from adaptive_profiles where owner_id=$1 and desired_running and deleted_at is null",
        )
        .bind(owner)
        .fetch_one(&mut *tx)
        .await?;
        if count >= i64::from(cap.running_profiles) {
            return Ok(CommandOutcome::Limited {
                resource: "profile_running_limit",
                limit: cap.running_profiles,
            });
        }
    }
    let native_plan=if is_native {
        let (closed,watermark)=if play {
            let closed:i64=sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())/60)::bigint*60").fetch_one(&mut *tx).await?;
            let watermark:Option<i64>=sqlx::query_scalar("select live_watermark from continuous_slots where id=$1 for update").bind(id).fetch_one(&mut *tx).await?;
            (closed,watermark)
        } else {(0,None)};
        Some(native_activation::plan_command(play,was_running,exhausted,row.try_get("stop_pending")?,request.expected_revision,
            row.try_get("native_activation")?,closed,watermark)?)
    } else {None};
    let change = was_running != play || (play && exhausted) || native_plan.as_ref().is_some_and(|plan|plan.admission());
    let revision = if change {
        request
            .expected_revision
            .checked_add(1)
            .ok_or_else(|| DbError::Json("profile revision overflow".into()))?
    } else {
        request.expected_revision
    };
    let grant = play && exhausted;
    if let Some(plan)=&native_plan {plan.check_revision(request.expected_revision,revision)?;}
    if grant {
        attempt_limit = attempt_limit
            .checked_add(live::MAX_INITIALIZATION_ATTEMPTS)
            .ok_or_else(|| DbError::Json("profile attempt limit overflow".into()))?;
    }
    if change {
        sqlx::query("select id from continuous_slots where id=$1 for update")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        // Keep an occupied lane until expiry: fencing must not permit overlap
        // with a worker that has not yet observed Stop/supersession.
        sqlx::query(
            "update adaptive_live_warmup_lane set lease_token=lease_token+1 where slot_id=$1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("update adaptive_profiles set desired_running=$3,stop_pending=not $3,control_revision=$4,error=null,updated_at=now() where id=$1 and owner_id=$2")
            .bind(id).bind(owner).bind(play).bind(revision).execute(&mut *tx).await?;
        if play {
            if let Some(plan)=&native_plan {
                native_activation::apply_play_in(&mut tx,id,request.expected_generation_id,revision,attempt_limit,plan).await?;
            } else {
            if !was_running {
                sqlx::query("delete from adaptive_profile_stopped_checkpoints where profile_id=$1")
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("insert into adaptive_profile_stopped_checkpoints(profile_id,instrument_key,generation_id,state) select slot_id,instrument_key,generation_id,state from adaptive_live_checkpoints where slot_id=$1")
                .bind(id).execute(&mut *tx).await?;
                sqlx::query("delete from adaptive_live_checkpoints where slot_id=$1")
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
            }
            sqlx::query("update continuous_generations set live_initialization=case when $3 then null else live_initialization end,live_init_status='retry',live_init_attempt_limit=$2,live_init_deadline=null,live_init_next_attempt_at=clock_timestamp() where id=$1")
                .bind(request.expected_generation_id).bind(attempt_limit).bind(!was_running).execute(&mut *tx).await?;
            sqlx::query("update continuous_slots set active_generation_id=case when $3 then null else active_generation_id end,pending_generation_id=$2,pending_status='warming',pending_error=null,readiness_frontier=null,status=case when not $3 and active_generation_id is not null then 'active' else 'warming' end,updated_at=now() where id=$1")
                .bind(id).bind(request.expected_generation_id).bind(!was_running).execute(&mut *tx).await?;
            }
        } else {
            sqlx::query("update continuous_slots set pending_generation_id=null,pending_status=null,pending_error=null,readiness_frontier=null,status='stopping',updated_at=now() where id=$1")
                .bind(id).execute(&mut *tx).await?;
        }
    }
    let mut receipt = json!({"profileId":id,"action":action,"desiredRunning":play,"controlRevision":revision,
        "acceptedGenerationId":request.expected_generation_id,"requestId":request.request_id,"attemptsBefore":attempts,
        "limitBefore":row.try_get::<i32,_>("live_init_attempt_limit")?,"attemptLimit":attempt_limit,"grantedAttempts":if grant {3}else{0},
        "before":row.try_get::<Value,_>("before_state")?,"status":if play {"warming"}else if change || row.try_get::<bool,_>("stop_pending")? {"stopping"}else{"stopped"}});
    if let Some(plan)=&native_plan {
        receipt["nativeActivation"]=plan.receipt();
        if serde_json::to_vec(&receipt).map_err(crate::json_error)?.len()>4096 {
            return Err(DbError::Json("native activation receipt resource limit".into()));
        }
    }
    sqlx::query("insert into adaptive_profile_commands(owner_id,request_id,profile_id,action,expected_revision,expected_generation_id,receipt) values($1,$2,$3,$4,$5,$6,$7)")
        .bind(owner).bind(&request.request_id).bind(id).bind(action).bind(request.expected_revision).bind(request.expected_generation_id).bind(&receipt).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(CommandOutcome::Applied(receipt))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handoff_log_projection_links_identity_without_snapshots_and_is_bounded() {
        let fields = handoff_diagnostics(31, 4, Some(35), &"я".repeat(5000));
        let record =
            diagnostics::record(Level::Info, "continuous_profile_handoff_finished", &fields);
        assert_eq!(record["study_id"], 35);
        assert_eq!(record["generation_id"], 31);
        assert_eq!(record["profile_id"], 4);
        assert_eq!(record["slot_id"], 4);
        assert_eq!(record["stage"], "handoff_consume");
        assert_eq!(
            record["algorithm_id"].as_str().unwrap().chars().count(),
            160
        );
        assert!(record.to_string().len() + 1 <= diagnostics::MAX_RECORD_BYTES);
        for key in [
            "spec",
            "result",
            "params",
            "universe",
            "owner_id",
            "request_id",
        ] {
            assert!(record.get(key).is_none());
        }
    }
    #[test]
    fn profile_limits_are_external_validated_configuration_not_a_browser_field() {
        assert!(
            ProfileLimits {
                total_profiles: 50,
                running_profiles: 30
            }
            .validate()
            .is_ok()
        );
        for limits in [
            ProfileLimits {
                total_profiles: 0,
                running_profiles: 1,
            },
            ProfileLimits {
                total_profiles: 10,
                running_profiles: 11,
            },
            ProfileLimits {
                total_profiles: 10001,
                running_profiles: 30,
            },
        ] {
            assert!(limits.validate().is_err());
        }
    }
    #[test]
    fn profile_command_requires_fence_and_bounded_durable_idempotency_key() {
        let command = ProfileCommand {
            expected_revision: 7,
            expected_generation_id: 22,
            request_id: "profile-play-000001".into(),
        };
        assert!(command.validate().is_ok());
        for key in [
            "short".to_owned(),
            "x".repeat(129),
            "invalid key 000000".into(),
        ] {
            assert!(
                ProfileCommand {
                    request_id: key,
                    ..command.clone()
                }
                .validate()
                .is_err()
            );
        }
        assert!(serde_json::from_value::<ProfileCommand>(json!({"expectedRevision":7,"expectedGenerationId":22,"requestId":command.request_id,"totalProfiles":999})).is_err());
    }
}
