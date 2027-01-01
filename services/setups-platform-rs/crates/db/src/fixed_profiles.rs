//! Constant-parameter live profiles. One algorithm may own several independent
//! parameter sets; each has its own checkpoints and setup identity.
use crate::DbError;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FixedProfile {
    pub id: i64,
    pub owner_id: String,
    pub algorithm_id: String,
    pub label: Option<String>,
    pub algorithm_version: String,
    pub params: Value,
    pub fixed_analytics: Option<Value>,
    pub enabled: bool,
    pub delete_requested: bool,
    pub created_at: chrono::DateTime<Utc>,
    pub updated_at: chrono::DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FixedProfileStatus {
    pub state: String,
    pub ready: i32,
    pub total: i32,
    pub waiting: i32,
    pub errors: i32,
    pub detail: Option<Value>,
    pub last_scan_at: Option<chrono::DateTime<Utc>>,
    pub updated_at: chrono::DateTime<Utc>,
}

pub enum FixedProfileOutcome {
    Applied(Value),
    NotFound,
    Conflict(&'static str),
    Invalid(&'static str),
}

fn row_profile(row: &sqlx::postgres::PgRow) -> Result<FixedProfile, DbError> {
    Ok(FixedProfile {
        id: row.try_get("id")?,
        owner_id: row.try_get("owner_id")?,
        algorithm_id: row.try_get("algorithm_id")?,
        label: row.try_get("label")?,
        algorithm_version: row.try_get("algorithm_version")?,
        params: row.try_get("params")?,
        fixed_analytics: row.try_get("fixed_analytics")?,
        enabled: row.try_get("enabled")?,
        delete_requested: row.try_get("delete_requested")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub async fn list(
    pool: &PgPool,
    owner: &str,
    algorithm: Option<&str>,
) -> Result<Value, DbError> {
    let rows = sqlx::query(
        r#"select p.*,s.state,s.ready,s.total,s.waiting,s.errors,s.detail,s.last_scan_at,
                  s.updated_at as status_updated, coalesce(l.value->'enabled'='true'::jsonb,false) as live_enabled
           from fixed_live_profiles p
           left join settings l on l.key='live'
           left join fixed_live_profile_status s on s.profile_id=p.id
             and p.enabled and s.updated_at>=p.updated_at and s.updated_at>=l.updated_at
           where p.owner_id=$1 and ($2::text is null or p.algorithm_id=$2)
             and not p.delete_requested
           order by p.algorithm_id,p.id"#,
    )
    .bind(owner)
    .bind(algorithm)
    .fetch_all(pool)
    .await?;
    let mut profiles = Vec::with_capacity(rows.len());
    for row in rows {
        let profile = row_profile(&row)?;
        let status = if profile.enabled && !row.try_get::<bool,_>("live_enabled")? {
            Some(FixedProfileStatus { state:"waiting".into(),ready:0,total:0,waiting:0,errors:0,
                detail:Some(json!({"state":"waiting","waitingReason":"live_disabled"})),
                last_scan_at:None,updated_at:profile.updated_at })
        } else { row
            .try_get::<Option<String>, _>("state")?
            .map(|state| {
                Ok::<_, DbError>(FixedProfileStatus {
                    state,
                    ready: row.try_get("ready")?,
                    total: row.try_get("total")?,
                    waiting: row.try_get("waiting")?,
                    errors: row.try_get("errors")?,
                    detail: row.try_get("detail")?,
                    last_scan_at: row.try_get("last_scan_at")?,
                    updated_at: row.try_get("status_updated")?,
                })
            })
            .transpose()? };
        profiles.push(json!({
            "id":profile.id,
            "algorithmId":profile.algorithm_id,
            "label":profile.label,
            "algorithmVersion":profile.algorithm_version,
            "params":profile.params,
            "fixedAnalytics":profile.fixed_analytics,
            "enabled":profile.enabled,
            "deleteRequested":profile.delete_requested,
            "createdAt":profile.created_at,
            "updatedAt":profile.updated_at,
            "status":status,
        }));
    }
    Ok(json!({"profiles":profiles}))
}

pub async fn create(
    pool: &PgPool,
    owner: &str,
    algorithm_id: &str,
    label: Option<&str>,
    algorithm_version: &str,
    params: &Value,
    fixed_analytics: Option<&Value>,
) -> Result<FixedProfileOutcome, DbError> {
    let count: i64 = sqlx::query_scalar(
        "select count(*) from fixed_live_profiles where owner_id=$1 and algorithm_id=$2 and not delete_requested",
    )
    .bind(owner)
    .bind(algorithm_id)
    .fetch_one(pool)
    .await?;
    let label = label
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("Профиль {}", count + 1));
    if label.chars().count() > 120 || label.chars().any(char::is_control) {
        return Ok(FixedProfileOutcome::Invalid("invalid_profile_label"));
    }
    let result = sqlx::query(
        r#"insert into fixed_live_profiles(owner_id,algorithm_id,label,algorithm_version,params,fixed_analytics,enabled,delete_requested)
           values($1,$2,$3,$4,$5,$6,false,false)
           on conflict do nothing returning id"#,
    )
    .bind(owner)
    .bind(algorithm_id)
    .bind(&label)
    .bind(algorithm_version)
    .bind(params)
    .bind(fixed_analytics)
    .fetch_optional(pool)
    .await?;
    let Some(row) = result else {
        return Ok(FixedProfileOutcome::Conflict("profile_duplicate"));
    };
    let id: i64 = row.try_get("id")?;
    let value = sqlx::query_scalar::<_, Value>(
        "select jsonb_build_object('id',p.id,'algorithmId',p.algorithm_id,'label',p.label,
            'algorithmVersion',p.algorithm_version,'params',p.params,'fixedAnalytics',p.fixed_analytics,
            'enabled',p.enabled,'createdAt',p.created_at,'updatedAt',p.updated_at)
         from fixed_live_profiles p where p.id=$1 and p.owner_id=$2",
    )
    .bind(id)
    .bind(owner)
    .fetch_one(pool)
    .await?;
    Ok(FixedProfileOutcome::Applied(value))
}

pub async fn update(
    pool: &PgPool,
    owner: &str,
    id: i64,
    algorithm_id: &str,
    label: Option<&str>,
    algorithm_version: &str,
    params: &Value,
    fixed_analytics: Option<&Value>,
) -> Result<FixedProfileOutcome, DbError> {
    if label.is_some_and(|label| label.trim().is_empty() || label.chars().count() > 120 || label.chars().any(char::is_control)) {
        return Ok(FixedProfileOutcome::Invalid("invalid_profile_label"));
    }
    let result = sqlx::query_scalar::<_, Value>(
        r#"update fixed_live_profiles set label=coalesce($3,label),algorithm_version=$4,params=$5,
             fixed_analytics=$6,updated_at=now()
           where id=$1 and owner_id=$2 and not delete_requested and algorithm_id=$7
           returning jsonb_build_object('id',id,'algorithmId',algorithm_id,'label',label,
             'algorithmVersion',algorithm_version,'params',params,'fixedAnalytics',fixed_analytics,
             'enabled',enabled,'createdAt',created_at,'updatedAt',updated_at)"#,
    )
    .bind(id)
    .bind(owner)
    .bind(label)
    .bind(algorithm_version)
    .bind(params)
    .bind(fixed_analytics)
    .bind(algorithm_id)
    .fetch_optional(pool)
    .await;
    match result {
        Ok(Some(value)) => Ok(FixedProfileOutcome::Applied(value)),
        Ok(None) => {
            let exists: bool = sqlx::query_scalar("select exists(select from fixed_live_profiles where id=$1 and owner_id=$2 and not delete_requested)")
                .bind(id).bind(owner).fetch_one(pool).await?;
            Ok(if exists { FixedProfileOutcome::Invalid("profile_algorithm_mismatch") }
               else { FixedProfileOutcome::NotFound })
        }
        Err(error) if is_unique_violation(&error) => {
            Ok(FixedProfileOutcome::Conflict("profile_duplicate"))
        }
        Err(error) => Err(error.into()),
    }
}

pub async fn set_enabled(
    pool: &PgPool,
    owner: &str,
    id: i64,
    enabled: bool,
) -> Result<FixedProfileOutcome, DbError> {
    let result = sqlx::query(
        "update fixed_live_profiles set enabled=$3,updated_at=now() where id=$1 and owner_id=$2 and not delete_requested
         and (not $3 or algorithm_id <> 'resistance_short') returning id",
    )
    .bind(id)
    .bind(owner)
    .bind(enabled)
    .fetch_optional(pool)
    .await?;
    if result.is_none() {
        if enabled && sqlx::query_scalar::<_,bool>("select exists(select from fixed_live_profiles where id=$1 and owner_id=$2 and not delete_requested and algorithm_id='resistance_short')")
            .bind(id).bind(owner).fetch_one(pool).await? {
            return Ok(FixedProfileOutcome::Invalid("native_live_unavailable"));
        }
        return Ok(FixedProfileOutcome::NotFound);
    }
    Ok(FixedProfileOutcome::Applied(json!({"id":id,"enabled":enabled})))
}

pub async fn delete(
    pool: &PgPool,
    owner: &str,
    id: i64,
) -> Result<FixedProfileOutcome, DbError> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        "select enabled from fixed_live_profiles where id=$1 and owner_id=$2 and not delete_requested for update",
    )
    .bind(id)
    .bind(owner)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(FixedProfileOutcome::NotFound);
    };
    let enabled: bool = row.try_get("enabled")?;
    sqlx::query("update fixed_live_profiles set enabled=false,delete_requested=true,updated_at=now() where id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    if enabled {
        tx.commit().await?;
        return Ok(FixedProfileOutcome::Applied(json!({"id":id,"status":"stopping"})));
    }
    archive(&mut tx, &[id]).await?;
    tx.commit().await?;
    Ok(FixedProfileOutcome::Applied(json!({"id":id,"status":"deleted"})))
}

/// Profile writers hold FOR SHARE through commit. Locking the stopped rows
/// drains prior writes and prevents a stale plan from restoring checkpoints.
pub async fn purge_deleted(pool: &PgPool, owner: &str) -> Result<u64, DbError> {
    let mut tx = pool.begin().await?;
    let ids: Vec<i64> = sqlx::query_scalar("select id from fixed_live_profiles where owner_id=$1
        and delete_requested and not enabled and archived_at is null order by id limit 32 for update skip locked")
        .bind(owner).fetch_all(&mut *tx).await?;
    if !ids.is_empty() { archive(&mut tx, &ids).await?; }
    tx.commit().await?;
    Ok(ids.len() as u64)
}

async fn archive(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, ids: &[i64]) -> Result<(), DbError> {
    // Match queue consumers: lock accounting before deleting jobs with budget triggers.
    sqlx::query("select id from adaptive_notification_budget where id=1 for update")
        .execute(&mut **tx).await?;
    for statement in [
        "delete from triangle_fixed_profile_checkpoints where profile_id=any($1)",
        "delete from fixed_live_profile_status where profile_id=any($1)",
        "delete from settings where key like 'live-checkpoint:%' and
            substring(key from '^live-checkpoint:[0-9]+(?::price_drop_volume_spike)?:profile:([0-9]+)$')=any($1::bigint[]::text[])",
        "with retired as (delete from adaptive_notification_outbox o using live_setups s
            where o.setup_id=s.id and s.fixed_profile_id=any($1) returning o.setup_id)
         update live_setups set notification_delivery_status='skipped', notification_delivery_updated_at=now()
            where id in (select setup_id from retired) and notification_delivery_status='pending'",
    ] {
        sqlx::query(statement).bind(ids).execute(&mut **tx).await?;
    }
    crate::telegram::lock_budget(tx).await?;
    for statement in [
        "update telegram_delivery_outbox set cancelled=true where fixed_profile_id=any($1)",
        "delete from telegram_delivery_outbox where fixed_profile_id=any($1) and (not sending or lease_until<=now())",
        "delete from telegram_edit_outbox where fixed_profile_id=any($1)",
        "delete from profile_telegram_routes where fixed_profile_id=any($1)",
        "update fixed_live_profiles set archived_at=now() where id=any($1)",
    ] {
        sqlx::query(statement).bind(ids).execute(&mut **tx).await?;
    }
    Ok(())
}

pub async fn set_status(
    pool: &PgPool,
    profile_id: i64,
    state: &str,
    ready: i32,
    total: i32,
    waiting: i32,
    errors: i32,
    detail: Option<&Value>,
) -> Result<(), DbError> {
    sqlx::query(
        r#"insert into fixed_live_profile_status(profile_id,state,ready,total,waiting,errors,detail,last_scan_at,updated_at)
           select id,$2,$3,$4,$5,$6,$7,now(),now() from fixed_live_profiles
           where id=$1 and enabled and not delete_requested for share
           on conflict(profile_id) do update set state=excluded.state,ready=excluded.ready,
             total=excluded.total,waiting=excluded.waiting,errors=excluded.errors,
             detail=excluded.detail,last_scan_at=excluded.last_scan_at,updated_at=excluded.updated_at"#,
    )
    .bind(profile_id)
    .bind(state)
    .bind(ready)
    .bind(total)
    .bind(waiting)
    .bind(errors)
    .bind(detail)
    .execute(pool)
    .await?;
    Ok(())
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(db) if db.code().as_deref() == Some("23505"))
}
