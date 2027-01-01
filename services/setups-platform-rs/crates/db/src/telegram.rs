//! Independent bounded Telegram delivery. No network or secrets enter this module.
use crate::DbError;
pub mod routes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};

pub const MAX_ATTEMPTS: i32 = 5;
pub const LEASE_SECONDS: i64 = 30;
pub const MAX_BODY_BYTES: usize = 32768;
pub const MAX_V2_BODY_BYTES: usize = 384 * 1024;

/// The backend PNG accessor returns bytes only. Keep the cached digest check
/// bounded and owner-scoped without exposing raw checksums or storage errors to
/// delivery diagnostics. Artifact/renderer identity is checked by the sender.
pub async fn chart_png_checksum_matches(
    pool: &PgPool,
    owner: &str,
    artifact: i64,
    version: &str,
    png: &[u8],
) -> Result<bool, DbError> {
    if png.len() > crate::expectancy::MAX_PNG_BYTES {
        return Ok(false);
    }
    let hash = format!("{:x}", Sha256::digest(png));
    Ok(sqlx::query_scalar("select exists(select 1 from study_expectancy_pngs p join study_expectancy_artifacts a on a.id=p.artifact_id where p.artifact_id=$1 and p.rendering_version=$2 and a.owner_id=$3 and p.sha256=$4)")
        .bind(artifact).bind(version).bind(owner).bind(hash).fetch_one(pool).await?)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramConfig {
    pub enabled: bool,
    pub endpoint_url: String,
    pub revision: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TelegramReason {
    pub code: String,
    pub message: String,
}
impl TelegramReason {
    pub fn new(code: &str, message: &str) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
    fn validate(&self) -> Result<(), DbError> {
        if self.code.is_empty()
            || self.code.len() > 64
            || !self
                .code
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            || self.message.len() > 512
            || self.message.chars().any(char::is_control)
        {
            return Err(DbError::Json("invalid bounded Telegram reason".into()));
        }
        Ok(())
    }
}
#[derive(Debug, Clone)]
pub struct TelegramJob {
    pub channel_id: Option<String>,
    pub target: Option<i64>,
    pub waiting: bool,
    pub id: i64,
    pub setup_id: i64,
    pub delivery_id: String,
    pub endpoint_url: String,
    pub settings_revision: i64,
    pub owner_id: String,
    pub algorithm_id: String,
    pub slot_id: Option<i64>,
    /// Fixed profile identity of the setup (decision 77 route resolution);
    /// adaptive/manual profiles are identified by `slot_id` as before.
    pub fixed_profile_id: Option<i64>,
    pub generation_id: Option<i64>,
    pub config_revision: Option<i64>,
    pub fixed_config: Option<Value>,
    pub lease_token: i64,
    pub wire_version: i16,
    pub raw_close_unix: i64,
    pub expires_at_unix: i64,
    pub attempts: i32,
    pub payload: Value,
    pub request_body: Option<Vec<u8>>,
}
#[derive(Debug, Clone)]
pub enum TelegramOutcome {
    Sent,
    Disabled {
        reason: TelegramReason,
    },
    Retry {
        delay_seconds: i64,
        reason: TelegramReason,
    },
    Failed {
        reason: TelegramReason,
    },
}
#[derive(Debug, Clone)]
pub struct TelegramStatusUpdate {
    /// Trusted transport observation: true only after response-MAC verification.
    pub relay_authenticated: bool,
    pub telegram_ready: Option<bool>,
    pub reason: Option<TelegramReason>,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramStatus {
    pub endpoint_url: String,
    pub settings_revision: i64,
    pub secret_configured: bool,
    pub state: String,
    pub telegram_channel: String,
    pub checked_at: Option<DateTime<Utc>>,
    pub reason: Option<TelegramReason>,
}
#[derive(Debug, Clone, Serialize)]
pub struct TelegramEnvelope {
    pub settings: TelegramConfig,
    pub status: TelegramStatus,
}

#[derive(Debug)]
pub enum ConfigUpdate {
    Updated(TelegramConfig),
    Stale,
    EndpointBusy,
}
/// API additionally canonicalizes through its URL parser; transport separately
/// validates/pins public DNS addresses. No network occurs in this transaction.
pub async fn set_config(
    pool: &PgPool,
    expected_revision: i64,
    enabled: bool,
    endpoint_url: &str,
) -> Result<ConfigUpdate, DbError> {
    let bare = endpoint_url.strip_suffix('/').unwrap_or(endpoint_url);
    let normalized = if bare.is_empty() {
        String::new()
    } else {
        format!("{bare}/")
    };
    let endpoint = normalized.as_str();
    let valid_origin = bare.strip_prefix("https://").is_some_and(|authority| {
        !authority.is_empty()
            && authority.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b':' | b'[' | b']')
            })
    });
    if expected_revision < 0
        || endpoint.len() > 2048
        || ((!endpoint.is_empty() || enabled) && !valid_origin)
    {
        return Err(DbError::Json("invalid Telegram HTTPS origin".into()));
    }
    let mut tx = pool.begin().await?;
    lock_budget(&mut tx).await?;
    cleanup(&mut tx).await?;
    let current = sqlx::query(
        "select enabled,endpoint_url,revision from telegram_relay_config where id=1 for update",
    )
    .fetch_one(&mut *tx)
    .await?;
    let revision: i64 = current.try_get("revision")?;
    if revision != expected_revision {
        return Ok(ConfigUpdate::Stale);
    }
    let old_endpoint: String = current.try_get("endpoint_url")?;
    if old_endpoint == endpoint && current.try_get::<bool, _>("enabled")? == enabled {
        tx.commit().await?;
        return Ok(ConfigUpdate::Updated(TelegramConfig {
            enabled,
            endpoint_url: endpoint.into(),
            revision,
        }));
    }
    if old_endpoint != endpoint {
        let busy:bool=sqlx::query_scalar("select exists(select 1 from telegram_delivery_outbox where lease_owner is not null or attempts>0) or exists(select 1 from telegram_edit_outbox where lease_owner is not null or attempts>0) or exists(select 1 from telegram_relay_tests where in_flight_until>=date_trunc('second',clock_timestamp()))").fetch_one(&mut *tx).await?;
        if busy {
            return Ok(ConfigUpdate::EndpointBusy);
        }
    }
    let next = revision
        .checked_add(1)
        .ok_or_else(|| DbError::Json("Telegram settings revision overflow".into()))?;
    sqlx::query("update telegram_relay_config set enabled=$1,endpoint_url=$2,revision=$3,state='unknown',telegram_channel='unknown',checked_at=null,reason=null,updated_at=clock_timestamp() where id=1")
        .bind(enabled).bind(endpoint).bind(next).execute(&mut *tx).await?;
    cleanup(&mut tx).await?;
    tx.commit().await?;
    Ok(ConfigUpdate::Updated(TelegramConfig {
        enabled,
        endpoint_url: endpoint.into(),
        revision: next,
    }))
}

#[derive(Debug, Clone)]
pub struct TelegramTestAttempt {
    pub config: TelegramConfig,
    pub request_id: String,
    pub delivery_id: String,
    pub expires_at_unix: i64,
    pub request_body: Vec<u8>,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramTestResult {
    pub request_id: String,
    pub state: String,
    pub reason: Option<TelegramReason>,
}
#[derive(Debug)]
pub enum ProbeAdmission {
    Admitted(TelegramConfig),
    Stale,
    RateLimited,
    NotConfigured,
}
#[derive(Debug)]
pub enum TestAdmission {
    Admitted(TelegramTestAttempt),
    Existing(TelegramTestResult),
    Stale,
    RateLimited,
    NotConfigured,
    KeyConflict,
    Capacity,
}

pub fn valid_test_request_id(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()
            }
        })
}
pub async fn begin_probe(pool: &PgPool, expected_revision: i64) -> Result<ProbeAdmission, DbError> {
    let mut tx = pool.begin().await?;
    let row=sqlx::query("select *,probe_started_at>clock_timestamp()-interval '15 seconds' limited from telegram_relay_config where id=1 for update").fetch_one(&mut *tx).await?;
    let config = TelegramConfig {
        enabled: row.try_get("enabled")?,
        endpoint_url: row.try_get("endpoint_url")?,
        revision: row.try_get("revision")?,
    };
    if config.revision != expected_revision {
        return Ok(ProbeAdmission::Stale);
    }
    if config.endpoint_url.is_empty() {
        return Ok(ProbeAdmission::NotConfigured);
    }
    if row.try_get::<Option<bool>, _>("limited")? == Some(true) {
        return Ok(ProbeAdmission::RateLimited);
    }
    sqlx::query("update telegram_relay_config set probe_started_at=clock_timestamp(),state='checking',reason=null where id=1").execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(ProbeAdmission::Admitted(config))
}
pub async fn begin_test(
    pool: &PgPool,
    expected_revision: i64,
    request_id: &str,
) -> Result<TestAdmission, DbError> {
    if !valid_test_request_id(request_id) {
        return Err(DbError::Json(
            "Telegram test requestId must be a canonical UUID".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    lock_budget(&mut tx).await?;
    cleanup(&mut tx).await?;
    let row=sqlx::query("select *,test_started_at>clock_timestamp()-interval '15 seconds' limited from telegram_relay_config where id=1 for update").fetch_one(&mut *tx).await?;
    let config = TelegramConfig {
        enabled: row.try_get("enabled")?,
        endpoint_url: row.try_get("endpoint_url")?,
        revision: row.try_get("revision")?,
    };
    if config.revision != expected_revision {
        return Ok(TestAdmission::Stale);
    }
    if let Some(existing) = sqlx::query("select * from telegram_relay_tests where request_id=$1")
        .bind(request_id)
        .fetch_optional(&mut *tx)
        .await?
    {
        if existing.try_get::<i64, _>("settings_revision")? != config.revision {
            return Ok(TestAdmission::KeyConflict);
        }
        let reason: Option<Value> = existing.try_get("reason")?;
        return Ok(TestAdmission::Existing(TelegramTestResult {
            request_id: request_id.into(),
            state: existing.try_get("state")?,
            reason: reason
                .map(serde_json::from_value)
                .transpose()
                .map_err(crate::json_error)?,
        }));
    }
    if config.endpoint_url.is_empty() {
        return Ok(TestAdmission::NotConfigured);
    }
    if row.try_get::<Option<bool>, _>("limited")? == Some(true) {
        return Ok(TestAdmission::RateLimited);
    }
    let count: i64 = sqlx::query_scalar("select count(*) from telegram_relay_tests")
        .fetch_one(&mut *tx)
        .await?;
    if count >= 128 {
        return Ok(TestAdmission::Capacity);
    }
    let instance: String =
        sqlx::query_scalar("select instance_id::text from telegram_delivery_budget where id=1")
            .fetch_one(&mut *tx)
            .await?;
    let now: i64 =
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp()))::bigint")
            .fetch_one(&mut *tx)
            .await?;
    let delivery_id = format!(
        "test:{instance}:{:x}",
        Sha256::digest(request_id.as_bytes())
    );
    let expires_at_unix = now + 60;
    let request_body=serde_json::to_vec(&json!({"version":1,"id":delivery_id,"text":"Telegram relay delivery test.","expiresAt":expires_at_unix,"attachment":null})).map_err(crate::json_error)?;
    // Admission and origin changes share budget/config locks. The original
    // expiry protects a delayed diagnostic without retaining a SQL transaction
    // across its network attempt or blocking the origin for receipt retention.
    sqlx::query("insert into telegram_relay_tests(request_id,settings_revision,endpoint_url,delivery_id,request_body,in_flight_until) values($1,$2,$3,$4,$5,to_timestamp($6))")
        .bind(request_id).bind(config.revision).bind(&config.endpoint_url).bind(&delivery_id).bind(&request_body).bind(expires_at_unix as f64).execute(&mut *tx).await?;
    sqlx::query("update telegram_relay_config set test_started_at=clock_timestamp() where id=1")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(TestAdmission::Admitted(TelegramTestAttempt {
        config,
        request_id: request_id.into(),
        delivery_id,
        expires_at_unix,
        request_body,
    }))
}
pub async fn record_test(
    pool: &PgPool,
    attempt: &TelegramTestAttempt,
    result: &TelegramTestResult,
) -> Result<bool, DbError> {
    if result.request_id != attempt.request_id
        || !["sent", "unknown", "error"].contains(&result.state.as_str())
    {
        return Err(DbError::Json("invalid Telegram test result".into()));
    }
    if let Some(reason) = &result.reason {
        reason.validate()?;
    }
    sqlx::query("update telegram_relay_tests set state=$3,reason=$4,in_flight_until=null where request_id=$1 and settings_revision=$2")
        .bind(&attempt.request_id).bind(attempt.config.revision).bind(&result.state).bind(result.reason.as_ref().map(|reason|json!(reason))).execute(pool).await?;
    Ok(get_config(pool).await?.revision == attempt.config.revision)
}

pub async fn get_config(pool: &PgPool) -> Result<TelegramConfig, DbError> {
    let row =
        sqlx::query("select enabled,endpoint_url,revision from telegram_relay_config where id=1")
            .fetch_one(pool)
            .await?;
    Ok(TelegramConfig {
        enabled: row.try_get("enabled")?,
        endpoint_url: row.try_get("endpoint_url")?,
        revision: row.try_get("revision")?,
    })
}
pub async fn get_envelope(
    pool: &PgPool,
    secret_configured: bool,
) -> Result<TelegramEnvelope, DbError> {
    let row=sqlx::query("select *,probe_started_at>=clock_timestamp()-interval '15 seconds' checking_fresh from telegram_relay_config where id=1").fetch_one(pool).await?;
    let settings = TelegramConfig {
        enabled: row.try_get("enabled")?,
        endpoint_url: row.try_get("endpoint_url")?,
        revision: row.try_get("revision")?,
    };
    let mut state = if !settings.enabled {
        "disabled".into()
    } else if !secret_configured || settings.endpoint_url.is_empty() {
        "not_configured".into()
    } else {
        row.try_get("state")?
    };
    if state == "checking" && row.try_get::<Option<bool>, _>("checking_fresh")? != Some(true) {
        state = "unknown".into();
    }
    let reason: Option<Value> = row.try_get("reason")?;
    let status = TelegramStatus {
        endpoint_url: settings.endpoint_url.clone(),
        settings_revision: settings.revision,
        secret_configured,
        state,
        telegram_channel: row.try_get("telegram_channel")?,
        checked_at: row.try_get("checked_at")?,
        reason: reason
            .map(serde_json::from_value)
            .transpose()
            .map_err(crate::json_error)?,
    };
    Ok(TelegramEnvelope { settings, status })
}
pub async fn record_status(
    pool: &PgPool,
    expected_revision: i64,
    update: &TelegramStatusUpdate,
) -> Result<bool, DbError> {
    if let Some(reason) = &update.reason {
        reason.validate()?;
    }
    let state = if update.relay_authenticated {
        "connected"
    } else {
        "error"
    };
    let channel = if !update.relay_authenticated {
        "unknown"
    } else {
        match update.telegram_ready {
            Some(true) => "ready",
            Some(false) => "error",
            None => "unknown",
        }
    };
    Ok(sqlx::query("update telegram_relay_config set state=$2,telegram_channel=$3,reason=$4,checked_at=clock_timestamp() where id=1 and revision=$1")
        .bind(expected_revision).bind(state).bind(channel).bind(update.reason.as_ref().map(|reason|json!(reason))).execute(pool).await?.rows_affected()==1)
}
fn valid_worker(worker: &str) -> Result<(), DbError> {
    if worker.is_empty() || worker.len() > 200 || worker.chars().any(char::is_control) {
        return Err(DbError::Json("invalid Telegram worker".into()));
    }
    Ok(())
}
fn job(row: sqlx::postgres::PgRow) -> Result<TelegramJob, DbError> {
    Ok(TelegramJob {
        channel_id: row.try_get("channel_id")?,
        target: row.try_get("target")?,
        waiting: row.try_get("waiting")?,
        id: row.try_get("id")?,
        setup_id: i64::from(row.try_get::<i32, _>("setup_id")?),
        delivery_id: row.try_get("delivery_id")?,
        endpoint_url: row.try_get("endpoint_url")?,
        settings_revision: row.try_get("settings_revision")?,
        owner_id: row.try_get("owner_id")?,
        algorithm_id: row.try_get("algorithm_id")?,
        slot_id: row.try_get("slot_id")?,
        fixed_profile_id: row.try_get("fixed_profile_id")?,
        generation_id: row.try_get("generation_id")?,
        config_revision: row.try_get("config_revision")?,
        fixed_config: row.try_get("fixed_config")?,
        lease_token: row.try_get("lease_token")?,
        wire_version: row.try_get("wire_version")?,
        raw_close_unix: row.try_get("raw_close_unix")?,
        expires_at_unix: row.try_get("expires_at_unix")?,
        attempts: row.try_get("attempts")?,
        payload: row.try_get("payload")?,
        request_body: row.try_get("request_body")?,
    })
}
pub(crate) async fn lock_budget(tx: &mut Transaction<'_, Postgres>) -> Result<(), DbError> {
    sqlx::query("select id from telegram_delivery_budget where id=1 for update")
        .fetch_one(&mut **tx)
        .await?;
    Ok(())
}
async fn cleanup(tx: &mut Transaction<'_, Postgres>) -> Result<(), DbError> {
    // Relay expiry is inclusive integer Unix seconds; only expiry clocks are
    // truncated. Lease deadlines, backoff and rate limits remain precise.
    // Keep unexpired active leases until the worker finishes/loses its lease.
    // Expired jobs never receive a new TTL or target, including on idle ticks.
    sqlx::query("with terminal as (delete from telegram_delivery_outbox o using telegram_relay_config c where c.id=1 and (not o.sending or o.lease_until<=clock_timestamp()) and (o.cancelled or not c.enabled or o.settings_revision<>c.revision or o.expires_at<date_trunc('second',clock_timestamp()) or ((o.lease_owner is null or o.lease_until<=clock_timestamp()) and o.attempts>=5)) returning o.setup_id,o.channel_id,case when o.expires_at<date_trunc('second',clock_timestamp()) then 'expired' when not c.enabled or o.settings_revision<>c.revision then 'disabled' else 'failed' end status) update live_setups s set telegram_delivery_status=t.status,telegram_delivery_updated_at=clock_timestamp() from terminal t where s.id=t.setup_id and t.channel_id is null")
        .execute(&mut **tx).await?;
    let edit_table: bool = sqlx::query_scalar(
        "select to_regclass('public.telegram_edit_outbox') is not null",
    )
    .fetch_one(&mut **tx)
    .await?;
    if edit_table {
        sqlx::query("delete from telegram_edit_outbox where id not in (select id from telegram_allowed_edits) or expires_at<date_trunc('second',clock_timestamp()) or ((lease_owner is null or lease_until<=clock_timestamp()) and attempts>=5)").execute(&mut **tx).await?;
    }
    sqlx::query("update telegram_relay_tests set in_flight_until=null where in_flight_until<date_trunc('second',clock_timestamp())").execute(&mut **tx).await?;
    sqlx::query(
        "delete from telegram_relay_tests where created_at<clock_timestamp()-interval '24 hours'",
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
pub async fn claim(pool: &PgPool, worker: &str, limit: usize) -> Result<Vec<TelegramJob>, DbError> {
    valid_worker(worker)?;
    if !(1..=32).contains(&limit) {
        return Err(DbError::Json("Telegram claim batch must be 1..=32".into()));
    }
    let mut tx = pool.begin().await?;
    lock_budget(&mut tx).await?;
    cleanup(&mut tx).await?;
    // Only the first sibling can prepare an unfrozen setup. After freeze the
    // independent byte-identical retries can run concurrently.
    let rows=sqlx::query("with due as (select o.id from telegram_delivery_outbox o join telegram_relay_config c on c.id=1 where c.enabled and not o.cancelled and o.settings_revision=c.revision and o.endpoint_url=c.endpoint_url and o.not_before<=clock_timestamp() and o.expires_at>=date_trunc('second',clock_timestamp()) and o.attempts<5 and (o.lease_owner is null or o.lease_until<=clock_timestamp()) and (o.request_body is not null or not exists(select from telegram_delivery_outbox b where b.setup_id=o.setup_id and b.id<o.id)) order by o.not_before,o.id for update of o skip locked limit $1), claimed as (update telegram_delivery_outbox o set lease_owner=$2,sending=false,lease_token=lease_token+1,lease_until=clock_timestamp()+$3::bigint*interval '1 second',attempts=attempts+1 from due where o.id=due.id returning o.*) select o.*,extract(epoch from o.expires_at)::bigint expires_at_unix,c.target,coalesce(not c.confirmed,false) waiting from claimed o left join telegram_confirmation c using(setup_id)")
        .bind(limit as i64).bind(worker).bind(LEASE_SECONDS).fetch_all(&mut *tx).await?;
    let jobs = rows.into_iter().map(job).collect::<Result<Vec<_>, _>>()?;
    tx.commit().await?;
    Ok(jobs)
}
pub async fn permitted(pool: &PgPool, worker: &str, job: &TelegramJob) -> Result<bool, DbError> {
    valid_worker(worker)?;
    let leased:bool=sqlx::query_scalar("select exists(select 1 from telegram_delivery_outbox o join telegram_relay_config c on c.id=1 where o.id=$1 and o.lease_owner=$2 and o.lease_token=$3 and o.settings_revision=$4 and o.endpoint_url=$5 and not o.cancelled and o.lease_until>clock_timestamp() and o.expires_at>=date_trunc('second',clock_timestamp()) and c.enabled and c.revision=o.settings_revision and c.endpoint_url=o.endpoint_url and not exists(select from telegram_confirmation where setup_id=o.setup_id and not confirmed))")
        .bind(job.id).bind(worker).bind(job.lease_token).bind(job.settings_revision).bind(&job.endpoint_url).fetch_one(pool).await?;
    if !leased {
        return Ok(false);
    }
    if job.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID
        || job.payload.get("rawKind").is_some()
    {
        if job.algorithm_id != setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID
            || job.payload["rawKind"] != crate::continuous::outbox::resistance::RAW_KIND
        {
            return Ok(false);
        }
        if let Some(config) = &job.fixed_config {
            if job.slot_id.is_some() || job.generation_id.is_some() || job.config_revision.is_some() {
                return Ok(false);
            }
            let Some(fence) = resistance_fixed_fence(&job.owner_id, job.raw_close_unix, &job.payload, config) else {
                return Ok(false);
            };
            let mut tx = pool.begin().await?;
            let permitted = crate::resistance_live::fixed::notification_permitted_in(&mut tx, &fence)
                .await.map_err(|error| match error {
                    crate::resistance_live::Error::Sqlx(error) => DbError::Sqlx(error),
                    error => DbError::Json(error.to_string()),
                })?;
            tx.commit().await?;
            return Ok(permitted);
        }
        if job.slot_id.is_none() || job.generation_id.is_none() || job.config_revision.is_none() {
            return Ok(false);
        }
        if !crate::continuous::outbox::resistance::adaptive_telegram_binding(pool, worker, job).await? {
            return Ok(false);
        }
    }
    if let Some(fence) = &job.fixed_config {
        if let Some(profile_id)=fence["profileId"].as_i64() {
            // Profile-owned setups are fenced by the profile row (enabled, not
            // deleted, same version/params), not by the legacy settings row
            // that no longer describes them (decision 77).
            return Ok(sqlx::query_scalar("select exists(select 1 from fixed_live_profiles p where p.id=$1 and p.owner_id=$2 and p.enabled and not p.delete_requested and p.algorithm_id=$3 and p.algorithm_version=$4 and p.params=$5) and exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb)")
                .bind(profile_id).bind(&job.owner_id).bind(&job.algorithm_id).bind(fence["algorithmVersion"].as_str()).bind(&fence["params"]).fetch_one(pool).await?);
        }
        let row=sqlx::query("select (select value from settings where key='live') global,(select value from settings where key=$1) algorithm")
            .bind(format!("algorithm:{}",job.algorithm_id)).fetch_one(pool).await?;
        let global: Option<Value> = row.try_get("global")?;
        let algorithm: Option<Value> = row.try_get("algorithm")?;
        if setups_domain::triangles::manual_triangle_identity(&job.algorithm_id).is_some() {
            return Ok(global.is_some_and(|g|g["enabled"]==true) && algorithm.is_some_and(|a|a["enabled"]==true && a["params"]==fence["params"]));
        }
        let params =
            crate::runs::algorithm_params_from_settings(&job.algorithm_id, algorithm.as_ref());
        return Ok(global
            .as_ref()
            .is_some_and(|value| value["enabled"] == true)
            && algorithm
                .as_ref()
                .is_none_or(|value| value["enabled"] != false)
            && fence["algorithmVersion"] == params.algorithm_version()
            && fence["params"] == serde_json::to_value(params).map_err(crate::json_error)?);
    }
    Ok(sqlx::query_scalar("select exists(select 1 from continuous_slots s join adaptive_live_controls p on p.id=s.id where s.id=$1 and s.owner_id=$2 and s.algorithm_id=$3 and s.active_generation_id is not null and p.desired_running and p.config_revision=$4 and p.config->'adaptiveEnabled'='true'::jsonb and exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb))")
        .bind(job.slot_id).bind(&job.owner_id).bind(&job.algorithm_id).bind(job.config_revision).fetch_one(pool).await?)
}

/// Native fixed delivery contract shared with Web Push. The carrier must bind
/// the actual admitted token at fixed_config.resistanceFence; a config/hash or
/// reconstructed current token is never a substitute. Missing legacy native
/// fixtures remain deliberately undeliverable, including already frozen bodies.
pub fn resistance_fixed_fence(
    owner: &str,
    raw_close_unix: i64,
    payload: &Value,
    config: &Value,
) -> Option<crate::resistance_live::fixed::Fence> {
    use crate::resistance_live::{Scope, fixed::{Fence, Source}};
    use setups_detector::ResistanceShortSetup;
    use setups_domain::resistance::{RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION};
    if owner != "admin" || payload["rawKind"] != crate::continuous::outbox::resistance::RAW_KIND
        || !payload["recommendation"].is_null() {
        return None;
    }
    let fence: Fence = serde_json::from_value(config.get("resistanceFence")?.clone()).ok()?;
    let raw: ResistanceShortSetup = serde_json::from_value(payload["raw"].clone()).ok()?;
    let instrument: crate::continuous::outbox::resistance::Instrument =
        serde_json::from_value(payload["instrument"].clone()).ok()?;
    let binding = &payload["resistanceContext"];
    let scope: Scope = serde_json::from_value(binding["scope"].clone()).ok()?;
    if raw.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID
        || raw.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
        || raw.close_time_unix != raw_close_unix
        || fence.version != 1 || fence.generation <= 0 || fence.source.generation <= 0
        || fence.algorithm_version != raw.algorithm_version
        || fence.instrument_key != format!("{}/{}/{}", instrument.exchange, instrument.category, instrument.symbol)
        || scope != (Scope::Fixed { generation: fence.generation })
        || binding["ownerId"] != owner || binding["instrumentKey"] != fence.instrument_key
        || !binding["configRevision"].is_null()
        || config["scope"] != binding["scope"] || config["bootstrap"] != binding["bootstrap"]
        || config["algorithmVersion"] != raw.algorithm_version
        || config["params"] != serde_json::to_value(&raw.params).ok()?
        || config["detectorIdentity"] != serde_json::to_value(&raw.identity).ok()?
        || raw.identity.consumer != fence.consumer_id(owner).ok()?
        || Source::from_detector(&raw.identity).ok()?.hash() != fence.source.hash {
        return None;
    }
    Some(fence)
}
pub async fn renew(pool: &PgPool, worker: &str, job: &TelegramJob) -> Result<bool, DbError> {
    valid_worker(worker)?;
    Ok(sqlx::query("update telegram_delivery_outbox o set sending=true,lease_until=clock_timestamp()+$4::bigint*interval '1 second' where id=$1 and lease_owner=$2 and lease_token=$3 and not cancelled and lease_until>clock_timestamp() and expires_at>=date_trunc('second',clock_timestamp()) and exists(select from telegram_relay_config c where c.id=1 and c.enabled and c.revision=o.settings_revision and c.endpoint_url=o.endpoint_url) and (o.channel_id is null or telegram_route_allows(o.owner_id,o.algorithm_id,o.slot_id,o.fixed_profile_id,o.channel_id))")
        .bind(job.id).bind(worker).bind(job.lease_token).bind(LEASE_SECONDS).execute(pool).await?.rows_affected()==1)
}
pub async fn freeze_message(
    pool: &PgPool,
    worker: &str,
    job: &TelegramJob,
    raw_body: &[u8],
) -> Result<Option<Vec<u8>>, DbError> {
    freeze_message_with_diagnostic(pool, worker, job, raw_body, None).await
}

/// Presentation is selected once, before freezing. A successful text fallback
/// retains its bounded reason after queue cleanup; retries cannot rewrite it.
pub async fn freeze_message_with_diagnostic(
    pool: &PgPool,
    worker: &str,
    job: &TelegramJob,
    raw_body: &[u8],
    diagnostic: Option<&TelegramReason>,
) -> Result<Option<Vec<u8>>, DbError> {
    freeze_delivery(pool, worker, job, raw_body, diagnostic, None).await
}

pub async fn freeze_delivery(
    pool: &PgPool, worker: &str, job: &TelegramJob, raw_body: &[u8],
    diagnostic: Option<&TelegramReason>, edit_settings: Option<&setups_domain::telegram_chart::TelegramImageSettings>,
) -> Result<Option<Vec<u8>>, DbError> {
    valid_worker(worker)?;
    let mut tx = pool.begin().await?;
    let row=sqlx::query("select request_body,wire_version from telegram_delivery_outbox where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp() and expires_at>=date_trunc('second',clock_timestamp()) for update")
        .bind(job.id).bind(worker).bind(job.lease_token).fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.try_get::<i16, _>("wire_version")? != job.wire_version {
        return Ok(None);
    }
    if let Some(body) = row.try_get::<Option<Vec<u8>>, _>("request_body")? {
        return Ok(Some(body));
    }
    if let Some(diagnostic) = diagnostic {
        diagnostic.validate()?;
    }
    validate_frozen_body(job, raw_body)?;
    if job.wire_version==3 {
        if let Some(settings) = edit_settings {
            sqlx::query("update telegram_delivery_outbox set edit_settings=$2 where setup_id=$1 and request_body is null")
                .bind(job.setup_id).bind(json!(settings)).execute(&mut *tx).await?;
        }
        let mut message:Value=serde_json::from_slice(raw_body).map_err(crate::json_error)?;
        for (id,delivery,channel) in sqlx::query_as::<_,(i64,String,String)>("select id,delivery_id,channel_id from telegram_delivery_outbox where setup_id=$1 and id<>$2 and request_body is null for update").bind(job.setup_id).bind(job.id).fetch_all(&mut *tx).await? {
            message["id"]=json!(delivery);
            message["channelId"]=json!(channel);
            let bytes=serde_json::to_vec(&message).map_err(crate::json_error)?;
            sqlx::query("update telegram_delivery_outbox set request_body=$2,request_body_hash=$3,render_diagnostic=$4 where id=$1").bind(id).bind(&bytes).bind(format!("{:x}",Sha256::digest(&bytes))).bind(diagnostic.map(|d|json!(d))).execute(&mut *tx).await?;
        }
    }
    let hash = format!("{:x}", Sha256::digest(raw_body));
    sqlx::query("update telegram_delivery_outbox set request_body=$2,request_body_hash=$3,render_diagnostic=$4 where id=$1")
        .bind(job.id).bind(raw_body).bind(hash).bind(diagnostic.map(|value|json!(value))).execute(&mut *tx).await?;
    if let Some(diagnostic) = diagnostic {
        sqlx::query("update live_setups set telegram_delivery_error=$2,telegram_delivery_updated_at=clock_timestamp() where id::bigint=$1")
            .bind(job.setup_id).bind(json!(diagnostic)).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(Some(raw_body.to_vec()))
}
fn validate_frozen_body(job: &TelegramJob, raw_body: &[u8]) -> Result<(), DbError> {
    let limit = match job.wire_version {
        1 => MAX_BODY_BYTES,
        2 | 3 => MAX_V2_BODY_BYTES,
        _ => return Err(DbError::Json("unsupported Telegram wire version".into())),
    };
    if raw_body.len() > limit {
        return Err(DbError::Json(
            "Telegram body exceeds version byte limit".into(),
        ));
    }
    let body: Value = serde_json::from_slice(raw_body).map_err(crate::json_error)?;
    let fields: &[&str] = if job.wire_version == 1 {
        &["version", "id", "text", "expiresAt", "attachment"]
    } else if job.wire_version==3 {
        &["version","id","channelId","text","entities","expiresAt","attachment"]
    } else {
        &[
            "version",
            "id",
            "text",
            "entities",
            "expiresAt",
            "attachment",
        ]
    };
    let text = body["text"].as_str();
    if body.as_object().is_none_or(|object| {
        object.len() != fields.len() || !fields.iter().all(|key| object.contains_key(*key))
    }) || body["version"] != i64::from(job.wire_version)
        || body["id"] != job.delivery_id
        || (job.wire_version==3 && (job.channel_id.is_none() || body["channelId"].as_str()!=job.channel_id.as_deref()))
        || body["expiresAt"] != job.expires_at_unix
        || text.is_none_or(|text| {
            text.is_empty()
                || if job.wire_version == 1 {
                    text.chars().count() > 4096
                } else {
                    text.encode_utf16().count()
                        > if body["attachment"].is_null() {
                            4096
                        } else {
                            1024
                        }
                }
        })
        || (job.wire_version == 1 && !body["attachment"].is_null())
    {
        return Err(DbError::Json(
            "Telegram body differs from immutable delivery identity/expiry".into(),
        ));
    }
    if job.wire_version >= 2 {
        // The worker's shared v2 protocol validator owns PNG/base64 validation.
        // Storage separately bounds UTF-16 entities and immutable identity.
        let text = text.unwrap();
        let entities = body["entities"]
            .as_array()
            .filter(|items| items.len() <= 32)
            .ok_or_else(|| DbError::Json("invalid Telegram entities".into()))?;
        let mut ranges = Vec::with_capacity(entities.len());
        for entity in entities {
            let start = entity["offset"]
                .as_u64()
                .and_then(|value| usize::try_from(value).ok());
            let length = entity["length"]
                .as_u64()
                .and_then(|value| usize::try_from(value).ok());
            let (Some(start), Some(length)) = (start, length) else {
                return Err(DbError::Json("invalid Telegram entity range".into()));
            };
            let end = start
                .checked_add(length)
                .filter(|end| *end <= text.encode_utf16().count());
            let boundary = |at| {
                text.chars()
                    .scan(0, |offset, ch| {
                        let current = *offset;
                        *offset += ch.len_utf16();
                        Some(current)
                    })
                    .any(|offset| offset == at)
                    || at == text.encode_utf16().count()
            };
            if entity.as_object().is_none_or(|object| object.len() != 3)
                || !matches!(entity["type"].as_str(), Some("bold" | "code"))
                || length == 0
                || end.is_none_or(|end| !boundary(start) || !boundary(end))
            {
                return Err(DbError::Json("invalid Telegram entity range".into()));
            }
            ranges.push((start, end.unwrap()));
        }
        ranges.sort_unstable();
        if ranges.windows(2).any(|pair| pair[0].1 > pair[1].0) {
            return Err(DbError::Json("overlapping Telegram entities".into()));
        }
    }
    Ok(())
}
pub async fn finish(
    pool: &PgPool,
    worker: &str,
    job: &TelegramJob,
    outcome: TelegramOutcome,
) -> Result<bool, DbError> {
    valid_worker(worker)?;
    let (status, reason, retry) = match outcome {
        TelegramOutcome::Sent => ("sent", None, None),
        TelegramOutcome::Disabled { reason } => ("disabled", Some(reason), None),
        TelegramOutcome::Failed { reason } => ("failed", Some(reason), None),
        TelegramOutcome::Retry {
            delay_seconds,
            reason,
        } => {
            if !(1..=86400).contains(&delay_seconds) {
                return Err(DbError::Json("invalid Telegram retry delay".into()));
            }
            if job.attempts < MAX_ATTEMPTS {
                ("pending", Some(reason), Some(delay_seconds))
            } else {
                ("failed", Some(reason), None)
            }
        }
    };
    if let Some(reason) = &reason {
        reason.validate()?;
    }
    let error = reason.map(|reason| json!(reason));
    let mut tx = pool.begin().await?;
    lock_budget(&mut tx).await?;
    if let Some(delay) = retry {
        let changed=sqlx::query("update telegram_delivery_outbox set sending=false,lease_owner=null,lease_until=null,not_before=clock_timestamp()+$4::bigint*interval '1 second',last_error=$5 where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp() and expires_at>=date_trunc('second',clock_timestamp()) and attempts<5 and not cancelled")
            .bind(job.id).bind(worker).bind(job.lease_token).bind(delay).bind(&error).execute(&mut *tx).await?.rows_affected();
        if changed == 1 {
            sqlx::query("update telegram_outcomes set attempts=$2,error=$3 where delivery_id=$1").bind(&job.delivery_id).bind(job.attempts).bind(&error).execute(&mut *tx).await?;
            sqlx::query("update live_setups set telegram_delivery_status='pending',telegram_delivery_error=$2,telegram_delivery_updated_at=clock_timestamp() where id::bigint=$1")
                .bind(job.setup_id).bind(error).execute(&mut *tx).await?;
            tx.commit().await?;
            return Ok(true);
        }
    }
    let terminal = if retry.is_some() { "expired" } else { status };
    let deleted=sqlx::query("delete from telegram_delivery_outbox where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp() returning setup_id,render_diagnostic")
        .bind(job.id).bind(worker).bind(job.lease_token).fetch_optional(&mut *tx).await?;
    if let Some(row) = &deleted {
        let error = if terminal == "sent" {
            row.try_get::<Option<Value>, _>("render_diagnostic")?
        } else {
            error
        };
        if job.channel_id.is_some(){
            sqlx::query("update telegram_outcomes set attempts=$2,status=case when $3='disabled' then 'cancelled' when status='cancelled' and $3<>'sent' then status else $3 end,error=$4 where delivery_id=$1").bind(&job.delivery_id).bind(job.attempts).bind(terminal).bind(&error).execute(&mut *tx).await?;
            sqlx::query("select telegram_summary($1::integer)").bind(job.setup_id as i32).execute(&mut *tx).await?;
        }else{
        sqlx::query("update live_setups set telegram_delivery_status=$2,telegram_delivery_error=$3,telegram_delivery_updated_at=clock_timestamp() where id::bigint=$1")
            .bind(job.setup_id).bind(terminal).bind(error).execute(&mut *tx).await?;
        }
    }
    tx.commit().await?;
    Ok(deleted.is_some())
}
pub async fn configure_limits(pool: &PgPool, max_jobs: i64, max_bytes: i64) -> Result<(), DbError> {
    if !(1..=100000).contains(&max_jobs) || !(65536..=1073741824).contains(&max_bytes) {
        return Err(DbError::Json("invalid Telegram count/byte budgets".into()));
    }
    sqlx::query("update telegram_delivery_budget set max_jobs=$1,max_bytes=$2 where id=1")
        .bind(max_jobs)
        .bind(max_bytes)
        .execute(pool)
        .await?;
    Ok(())
}

pub(crate) struct Enqueue<'a> {
    pub setup_id: i32,
    pub owner_id: &'a str,
    pub algorithm_id: &'a str,
    pub slot_id: Option<i64>,
    pub generation_id: Option<i64>,
    pub config_revision: Option<i64>,
    pub fixed_config: Option<&'a Value>,
    pub raw_close_unix: i64,
    pub expires_at_unix: i64,
    pub payload: &'a Value,
}
/// A fixed direction alone is informational, even with a saved entry shift.
pub fn confirmation_terms(payload: &Value) -> Option<&Value> {
    payload.get("recommendation").filter(|r| !r.is_null()).or_else(|| {
        payload.get("fixedRecommendation").filter(|r| r["tpPct"].is_number() && r["slPct"].is_number())
    })
}

pub(crate) async fn enqueue(
    tx: &mut Transaction<'_, Postgres>,
    source: Enqueue<'_>,
) -> Result<(), DbError> {
    // Existing live path holds WebPush budget first; Telegram never acquires it.
    // Config updates and Telegram claims take this same Telegram-budget-first order.
    lock_budget(tx).await?;
    let config =
        sqlx::query("select enabled,endpoint_url,revision from telegram_relay_config where id=1")
            .fetch_one(&mut **tx)
            .await?;
    if !config.try_get::<bool, _>("enabled")? {
        sqlx::query("update live_setups set telegram_delivery_status='disabled',telegram_delivery_updated_at=clock_timestamp() where id=$1")
            .bind(source.setup_id).execute(&mut **tx).await?;
        return Ok(());
    }
    // Decision 77: the producing profile's route overrides the algorithm
    // route. The profile identity is read from the admitted setup row, so every
    // producer (adaptive, manual, fixed numeric, fixed triangle) resolves the
    // same way without trusting caller-supplied ids.
    let (live_profile,fixed_profile):(Option<i64>,Option<i64>)=sqlx::query_as("select adaptive_slot_id,fixed_profile_id from live_setups where id=$1")
        .bind(source.setup_id).fetch_one(&mut **tx).await?;
    let effective=sqlx::query("select channel_ids,mode,enabled from telegram_effective_route($1,$2,$3,$4)")
        .bind(source.owner_id).bind(source.algorithm_id).bind(live_profile).bind(fixed_profile).fetch_optional(&mut **tx).await?;
    let Some(effective)=effective else{return Ok(())};
    let route_channels:Vec<String>=effective.try_get("channel_ids")?;
    let mode:String=effective.try_get("mode")?;
    if !effective.try_get::<bool,_>("enabled")? {
        sqlx::query("update live_setups set telegram_delivery_status='disabled',telegram_delivery_updated_at=clock_timestamp() where id=$1")
            .bind(source.setup_id).execute(&mut **tx).await?;
        return Ok(());
    }
    let channels=sqlx::query_as::<_,(String,String,String)>("select c->>'id',c->>'name',$3 from telegram_registry g,lateral jsonb_array_elements(g.channels) c where owner_id=$1 and c->>'id'=any($2) order by c->>'id'")
        .bind(source.owner_id).bind(&route_channels).bind(&mode).fetch_all(&mut **tx).await?;
    let Some((_,_,_))=channels.first() else{return Ok(())};
    if sqlx::query_scalar::<_,bool>("select exists(select from telegram_outcomes where setup_id=$1) or exists(select from telegram_delivery_outbox where setup_id=$1)").bind(source.setup_id).fetch_one(&mut **tx).await? {return Ok(())}
    let mut payload=source.payload.clone();
    let terms=confirmation_terms(source.payload).filter(|_| mode=="confirmed");
    let waiting=terms.is_some();
    let shift=if let Some(plan)=terms {plan["timeShiftMinutes"].as_i64().filter(|v|(0..=43200).contains(v)).ok_or_else(||DbError::Json("invalid Telegram entry shift".into()))?*60} else {0};
    let target=source.raw_close_unix+shift;
    let expiry=source.expires_at_unix+shift;
    if payload["chartPresentation"]==crate::study_presentation::PRESENTATION && !payload["recommendation"].is_null() {
        let study=payload["recommendation"]["studyId"].as_i64().ok_or_else(||DbError::Json("study_presentation_missing_study".into()))?;
        let generation=source.generation_id.ok_or_else(||DbError::Json("study_presentation_missing_generation".into()))?;
        payload["studyPresentation"]=crate::study_presentation::freeze_in(tx,source.owner_id,study,generation,&payload["recommendation"],source.raw_close_unix).await?;
    }
    let mut admitted=false;
    for (channel,name,_) in channels {
    let delivery:String=sqlx::query_scalar("select 'live:'||instance_id::text||':'||$1::integer::text||':'||encode(sha256(convert_to($2,'UTF8')),'hex') from telegram_delivery_budget where id=1").bind(source.setup_id).bind(&channel).fetch_one(&mut **tx).await?;
    let inserted=sqlx::query("insert into telegram_delivery_outbox(setup_id,delivery_id,endpoint_url,settings_revision,owner_id,algorithm_id,slot_id,fixed_profile_id,generation_id,config_revision,fixed_config,raw_close_unix,expires_at,payload,wire_version,channel_id,not_before) values($1,$13,$2,$3,$4,$5,$6,$16,$7,$8,$9,$10,to_timestamp($11),$12,3,$14,to_timestamp($15))")
        .bind(source.setup_id).bind(config.try_get::<String,_>("endpoint_url")?).bind(config.try_get::<i64,_>("revision")?).bind(source.owner_id).bind(source.algorithm_id)
        .bind(source.slot_id).bind(source.generation_id).bind(source.config_revision).bind(source.fixed_config).bind(source.raw_close_unix)
        .bind(expiry as f64).bind(&payload).bind(&delivery).bind(&channel).bind(target as f64).bind(fixed_profile).execute(&mut **tx).await?.rows_affected()==1;
    admitted|=inserted;
    sqlx::query("insert into telegram_outcomes(setup_id,owner_id,channel_id,name,delivery_id,expires_at,status) select id,$2,$3,$4,$5,to_timestamp($6),case when $7 then 'waiting' else telegram_delivery_status end from live_setups where id=$1")
        .bind(source.setup_id).bind(source.owner_id).bind(channel).bind(name).bind(delivery).bind(expiry as f64).bind(inserted && waiting).execute(&mut **tx).await?;
    }
    if admitted && let Some(plan)=terms {
        sqlx::query("insert into telegram_confirmation(setup_id,target,needs_price) values($1,$2,$3)").bind(source.setup_id).bind(target).bind(!plan["priceChangePct"].is_null()).execute(&mut **tx).await?;
    }
    sqlx::query("select telegram_summary($1)").bind(source.setup_id).execute(&mut **tx).await?;
    Ok(())
}

/// A missing minute consumes neither a SEND attempt nor a new TTL.
pub async fn confirm(pool:&PgPool,worker:&str,job:&TelegramJob,passed:Option<bool>)->Result<bool,DbError>{
    let mut tx=pool.begin().await?;
    lock_budget(&mut tx).await?;
    let setup=job.setup_id as i32;
    if !sqlx::query_scalar::<_,bool>("select exists(select from telegram_delivery_outbox o join telegram_confirmation c using(setup_id) where o.id=$1 and o.lease_owner=$2 and o.lease_token=$3 and o.lease_until>clock_timestamp() and not o.cancelled and o.expires_at>=date_trunc('second',clock_timestamp()) and not c.confirmed and to_timestamp(c.target)<=clock_timestamp())").bind(job.id).bind(worker).bind(job.lease_token).fetch_one(&mut *tx).await?{return Ok(false)}
    match passed {
        None=>{sqlx::query("update telegram_delivery_outbox set attempts=attempts-1,lease_owner=null,lease_until=null,not_before=clock_timestamp()+interval '1 second' where id=$1").bind(job.id).execute(&mut *tx).await?;},
        Some(false)=>{
            sqlx::query("update telegram_outcomes set status='price_rejected' where setup_id=$1 and status='waiting'").bind(setup).execute(&mut *tx).await?;
            sqlx::query("delete from telegram_delivery_outbox where setup_id=$1").bind(setup).execute(&mut *tx).await?;
        },
        Some(true)=>{
            sqlx::query("update telegram_confirmation set confirmed=true where setup_id=$1").bind(setup).execute(&mut *tx).await?;
            sqlx::query("update telegram_outcomes set status='pending' where setup_id=$1 and status='waiting'").bind(setup).execute(&mut *tx).await?;
        }
    }
    tx.commit().await?;
    Ok(passed==Some(true))
}

pub async fn fixed_triangle(tx:&mut Transaction<'_,Postgres>,setup_id:i32,algorithm:&str,version:&str,params:&Value,close:i64,raw:Value,profile_id:Option<i64>)->Result<(),DbError>{
    let expiry=crate::continuous::outbox::notification_expiry(tx,close).await?;
    let (exchange,category,symbol,fixed_recommendation):(String,String,String,Option<Value>)=sqlx::query_as("select exchange_code,category,symbol,fixed_recommendation from live_setups where id=$1").bind(setup_id).fetch_one(&mut **tx).await?;
    let external_name=sqlx::query_scalar::<_,Option<String>>("select value->>'externalName' from settings where key=$1").bind(format!("algorithm:{algorithm}")).fetch_optional(&mut **tx).await?.flatten().filter(|name| !name.is_empty()).unwrap_or_else(|| crate::algorithm_name(algorithm));
    if external_name.is_empty() || external_name.chars().count()>120 || external_name.len()>480 || external_name.chars().any(char::is_control) {
        return Err(DbError::Json("invalid fixed setup external name".into()));
    }
    let payload=json!({"instrument":{"exchange":exchange,"category":category,"symbol":symbol},"raw":raw,"recommendation":null,"fixedRecommendation":fixed_recommendation,"externalName":external_name});
    // The profile id in the fence doubles as the delivery permission anchor
    // for profile-owned setups; legacy settings-based scans keep None.
    let fence=json!({"params":params,"algorithmVersion":version,"profileId":profile_id});
    enqueue(tx,Enqueue{setup_id,owner_id:"admin",algorithm_id:algorithm,slot_id:None,generation_id:None,config_revision:None,fixed_config:Some(&fence),raw_close_unix:close,expires_at_unix:expiry,payload:&payload}).await
}

#[derive(Debug, Clone)]
pub struct TelegramEditJob {
    pub request_body: Option<Vec<u8>>,
    pub id: i64,
    pub setup_id: i64,
    pub delivery_id: String,
    pub original_delivery_id: String,
    pub channel_id: String,
    pub message_id: i64,
    pub original_body_hash: String,
    pub text: String,
    pub entities: Value,
    pub payload: Value,
    pub settings: setups_domain::telegram_chart::TelegramImageSettings,
    pub algorithm_id: String,
    pub owner_id: String,
    pub endpoint_url: String,
    pub slot_id: Option<i64>,
    pub fixed_profile_id: Option<i64>,
    pub generation_id: Option<i64>,
    pub config_revision: Option<i64>,
    pub fixed_config: Option<Value>,
    pub raw_close_unix: i64,
    pub expires_at_unix: i64,
    pub attempts: i32,
    pub lease_token: i64,
}

pub async fn frozen_edit_settings(pool: &PgPool, job: &TelegramJob) -> Result<Option<setups_domain::telegram_chart::TelegramImageSettings>, DbError> {
    let settings = sqlx::query_scalar::<_, Option<Value>>("select edit_settings from telegram_delivery_outbox where id=$1 and lease_token=$2 and not cancelled")
        .bind(job.id).bind(job.lease_token).fetch_optional(pool).await?.flatten();
    settings.map(serde_json::from_value).transpose().map_err(crate::json_error)
}

pub struct EditEnqueue<'a> {
    pub settings_revision: i64,
    pub setup_id: i32,
    pub original_delivery_id: &'a str,
    pub delivery_id: &'a str,
    pub channel_id: &'a str,
    pub message_id: i64,
    pub original_body_hash: &'a str,
    pub text: &'a str,
    pub entities: &'a Value,
    pub payload: &'a Value,
    pub settings: &'a setups_domain::telegram_chart::TelegramImageSettings,
    pub algorithm_id: &'a str,
    pub owner_id: &'a str,
    pub endpoint_url: &'a str,
    pub slot_id: Option<i64>,
    pub fixed_profile_id: Option<i64>,
    pub generation_id: Option<i64>,
    pub config_revision: Option<i64>,
    pub fixed_config: Option<&'a Value>,
    pub raw_close_unix: i64,
    pub expires_at_unix: i64,
}

/// Enqueue one bounded follow-up edit. A full Telegram budget returns false:
/// the already sent text remains, and no unbounded secondary queue is created.
pub async fn enqueue_edit(pool: &PgPool, source: EditEnqueue<'_>) -> Result<bool, DbError> {
    if source.text.len() > 16384
        || serde_json::to_vec(source.payload).map_err(crate::json_error)?.len() > 32768
        || serde_json::to_vec(source.settings).map_err(crate::json_error)?.len() > 4096
        || source.delivery_id.is_empty()
        || source.delivery_id.len() > 128
        || source.original_body_hash.len() != 64
        || source.message_id <= 0
    {
        return Err(DbError::Json("invalid Telegram edit enqueue".into()));
    }
    let settings = serde_json::to_value(source.settings).map_err(crate::json_error)?;
    let mut tx = pool.begin().await?;
    if let Some(id) = source.fixed_profile_id {
        if sqlx::query("select id from fixed_live_profiles where id=$1 and owner_id=$2 and not delete_requested for share")
            .bind(id).bind(source.owner_id).fetch_optional(&mut *tx).await?.is_none() {
            return Ok(false);
        }
    }
    let inserted = sqlx::query("insert into telegram_edit_outbox(setup_id,delivery_id,original_delivery_id,channel_id,message_id,original_body_hash,text,entities,payload,settings,algorithm_id,owner_id,endpoint_url,slot_id,fixed_profile_id,generation_id,config_revision,fixed_config,raw_close_unix,expires_at,settings_revision) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$21,$15,$16,$17,$18,to_timestamp($19),$20)")
        .bind(source.setup_id).bind(source.delivery_id).bind(source.original_delivery_id).bind(source.channel_id)
        .bind(source.message_id).bind(source.original_body_hash).bind(source.text).bind(source.entities)
        .bind(source.payload).bind(&settings).bind(source.algorithm_id).bind(source.owner_id).bind(source.endpoint_url)
        .bind(source.slot_id).bind(source.generation_id).bind(source.config_revision).bind(source.fixed_config)
        .bind(source.raw_close_unix).bind(source.expires_at_unix as f64)
        .bind(source.settings_revision).bind(source.fixed_profile_id)
        .execute(&mut *tx).await?.rows_affected() == 1;
    tx.commit().await?;
    Ok(inserted)
}

fn edit_job(row: &sqlx::postgres::PgRow) -> Result<TelegramEditJob, DbError> {
    Ok(TelegramEditJob {
        request_body: row.try_get("request_body")?,
        id: row.try_get("id")?,
        setup_id: i64::from(row.try_get::<i32, _>("setup_id")?),
        delivery_id: row.try_get("delivery_id")?,
        original_delivery_id: row.try_get("original_delivery_id")?,
        channel_id: row.try_get("channel_id")?,
        message_id: row.try_get("message_id")?,
        original_body_hash: row.try_get("original_body_hash")?,
        text: row.try_get("text")?,
        entities: row.try_get("entities")?,
        payload: row.try_get("payload")?,
        settings: serde_json::from_value(row.try_get::<Value, _>("settings")?)
            .map_err(crate::json_error)?,
        algorithm_id: row.try_get("algorithm_id")?,
        owner_id: row.try_get("owner_id")?,
        endpoint_url: row.try_get("endpoint_url")?,
        slot_id: row.try_get("slot_id")?,
        fixed_profile_id: row.try_get("fixed_profile_id")?,
        generation_id: row.try_get("generation_id")?,
        config_revision: row.try_get("config_revision")?,
        fixed_config: row.try_get("fixed_config")?,
        raw_close_unix: row.try_get("raw_close_unix")?,
        expires_at_unix: row.try_get("expires_at_unix")?,
        attempts: row.try_get("attempts")?,
        lease_token: row.try_get("lease_token")?,
    })
}

pub async fn claim_edit(pool: &PgPool, worker: &str, limit: usize) -> Result<Vec<TelegramEditJob>, DbError> {
    valid_worker(worker)?;
    if !(1..=8).contains(&limit) {
        return Err(DbError::Json("Telegram edit claim batch must be 1..=8".into()));
    }
    let mut tx = pool.begin().await?;
    lock_budget(&mut tx).await?;
    cleanup(&mut tx).await?;
    let rows = sqlx::query("with due as (select id from telegram_edit_outbox where not_before<=clock_timestamp() and expires_at>=date_trunc('second',clock_timestamp()) and attempts<5 and (lease_owner is null or lease_until<=clock_timestamp()) order by not_before,id for update skip locked limit $1), claimed as (update telegram_edit_outbox o set lease_owner=$2,lease_token=lease_token+1,lease_until=clock_timestamp()+$3::bigint*interval '1 second',attempts=attempts+1 from due where o.id=due.id returning o.*) select o.*,extract(epoch from o.expires_at)::bigint expires_at_unix from claimed o order by o.id")
        .bind(limit as i64).bind(worker).bind(LEASE_SECONDS).fetch_all(&mut *tx).await?;
    let jobs = rows.iter().map(edit_job).collect::<Result<Vec<_>, _>>()?;
    tx.commit().await?;
    Ok(jobs)
}

pub async fn permitted_edit(pool: &PgPool, worker: &str, job: &TelegramEditJob) -> Result<bool, DbError> {
    valid_worker(worker)?;
    Ok(sqlx::query_scalar("select exists(select 1 from telegram_edit_outbox join telegram_allowed_edits using(id) where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp() and expires_at>=date_trunc('second',clock_timestamp()))")
        .bind(job.id).bind(worker).bind(job.lease_token).fetch_one(pool).await?)
}

pub async fn freeze_edit(pool: &PgPool, worker: &str, job: &TelegramEditJob, body: &[u8]) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    lock_budget(&mut tx).await?;
    let saved = sqlx::query("update telegram_edit_outbox set request_body=$4 where id=$1 and lease_owner=$2 and lease_token=$3 and request_body is null and lease_until>clock_timestamp() and id in (select id from telegram_allowed_edits)")
        .bind(job.id).bind(worker).bind(job.lease_token).bind(body).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(saved.rows_affected() == 1)
}

pub async fn renew_edit(pool: &PgPool, worker: &str, job: &TelegramEditJob) -> Result<bool, DbError> {
    valid_worker(worker)?;
    Ok(sqlx::query("update telegram_edit_outbox set lease_until=clock_timestamp()+$4::bigint*interval '1 second' where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp() and expires_at>=date_trunc('second',clock_timestamp()) and id in (select id from telegram_allowed_edits)")
        .bind(job.id).bind(worker).bind(job.lease_token).bind(LEASE_SECONDS).execute(pool).await?.rows_affected() == 1)
}

#[derive(Debug, Clone)]
pub enum TelegramEditOutcome {
    Sent,
    Failed { code: &'static str },
    Retry { delay_seconds: i64, code: &'static str },
}

pub async fn finish_edit(pool: &PgPool, worker: &str, job: &TelegramEditJob, outcome: TelegramEditOutcome) -> Result<bool, DbError> {
    valid_worker(worker)?;
    match outcome {
        TelegramEditOutcome::Sent => Ok(sqlx::query("delete from telegram_edit_outbox where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp()")
            .bind(job.id).bind(worker).bind(job.lease_token).execute(pool).await?.rows_affected() == 1),
        TelegramEditOutcome::Failed { code } => {
            eprintln!("[telegram-edit] job={} setup={} code={code}", job.id, job.setup_id);
            Ok(sqlx::query("delete from telegram_edit_outbox where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp()")
                .bind(job.id).bind(worker).bind(job.lease_token).execute(pool).await?.rows_affected() == 1)
        }
        TelegramEditOutcome::Retry { delay_seconds, code } => {
            if !(1..=86400).contains(&delay_seconds) {
                return Err(DbError::Json("invalid Telegram edit retry delay".into()));
            }
            let error = json!({"code": code, "message": "Telegram chart edit could not be completed."});
            let changed = sqlx::query("update telegram_edit_outbox set lease_owner=null,lease_until=null,not_before=clock_timestamp()+$4::bigint*interval '1 second',last_error=$5 where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp() and expires_at>=date_trunc('second',clock_timestamp()) and attempts<5")
                .bind(job.id).bind(worker).bind(job.lease_token).bind(delay_seconds).bind(&error)
                .execute(pool).await?.rows_affected();
            if changed == 1 {
                return Ok(true);
            }
            let expired = sqlx::query("delete from telegram_edit_outbox where id=$1 and lease_owner=$2 and lease_token=$3")
                .bind(job.id).bind(worker).bind(job.lease_token).execute(pool).await?.rows_affected() == 1;
            Ok(expired)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;
    #[test]
    fn public_reason_message_byte_bound_also_fits_web_utf16_budget() {
        for text in ["a".repeat(512), "я".repeat(256), "\u{1d11e}".repeat(128)] {
            assert_eq!(text.len(), 512);
            assert!(text.encode_utf16().count() <= 512);
            assert!(TelegramReason::new("bounded", &text).validate().is_ok());
        }
        for text in ["a".repeat(513), "я".repeat(257), "\u{1d11e}".repeat(129)] {
            assert!(text.len() > 512);
            assert!(TelegramReason::new("bounded", &text).validate().is_err());
        }
    }

    async fn test_setup(pool: &PgPool, symbol: &str) -> i32 {
        sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details) values('bybit','linear',$1,'price_volume_spike','1.1.1','{}',to_timestamp(0),to_timestamp(60),'100','{}') returning id")
            .bind(symbol).fetch_one(pool).await.unwrap()
    }

    #[tokio::test]
    async fn telegram_route_image_settings_round_trip() {
        use setups_domain::telegram_chart::{
            DeliveryMode, TelegramImageSettings, TimeframeMode,
        };
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; image settings test skipped");
            return;
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        assert!(options.get_database().unwrap_or("").ends_with("_test"));
        let name = format!("telegram_image_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("create database {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.database(&name))
            .await
            .unwrap();
        crate::migrate::ensure_migrations(&pool).await.unwrap();
        crate::telegram::routes::sync_channels(
            &pool,
            "admin",
            &json!([{"id":"fixture","name":"Fixture","telegramTitle":"Channel","maskedChatId":"***123","status":"ready","isDefault":true}]),
        )
        .await
        .unwrap();
        let settings = TelegramImageSettings {
            expectancy: false,
            candles: true,
            timeframe_mode: TimeframeMode::Indicator,
            timeframe: "1h".into(),
            timeframe_source: Some("imbalance".into()),
            visible_indicators: Some(vec!["imbalance".into(), "rsi-divergence".into()]),
            candle_count: 300,
            delivery_mode: DeliveryMode::Edit,
        };
        crate::telegram::routes::set_route(
            &pool,
            "admin",
            "resistance_short",
            &["fixture".into()],
            "confirmed",
            &settings,
        )
        .await
        .unwrap();
        let read = crate::telegram::routes::image_settings(&pool, "admin", "resistance_short")
            .await
            .unwrap();
        assert_eq!(read, settings);
        let value = crate::telegram::routes::settings(&pool, "admin").await.unwrap();
        let route = value["routes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|route| route["algorithmId"] == "resistance_short")
            .unwrap();
        assert_eq!(route["image"]["candles"], true);
        assert_eq!(route["image"]["timeframeSource"], "imbalance");
        assert_eq!(
            route["image"]["visibleIndicators"],
            json!(["imbalance", "rsi-divergence"])
        );
        assert_eq!(route["availableIndicators"].as_array().unwrap().len(), 3);
        pool.close().await;
        sqlx::query(&format!("drop database {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
    }

    /// Decision 77: a profile route replaces the algorithm route completely,
    /// "do not send" keeps the setup in the feed without any queue row, and
    /// every later fence (renew, cancel pass, edit view) follows the same
    /// effective route. Fixed-profile Telegram permission is anchored to the
    /// profile row rather than the legacy algorithm settings row.
    #[tokio::test]
    async fn profile_telegram_route_overrides_inherits_disables_and_fences_fixed_profiles() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; profile Telegram route test skipped");
            return;
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        assert!(options.get_database().unwrap_or("").ends_with("_test"));
        let name = format!("telegram_profile_route_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("create database {name}")).execute(&mut admin).await.unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(4)
            .connect_with(options.database(&name)).await.unwrap();
        profile_route_regression(&pool).await;
        pool.close().await;
        sqlx::query(&format!("drop database {name} with (force)")).execute(&mut admin).await.unwrap();
    }

    /// One admitted fixed/legacy setup of the fixture algorithm, enqueued the
    /// way the numeric fixed runtime does (profile id in the fence).
    async fn queue_profile_setup(pool: &PgPool, profile: Option<i64>, symbol: &str, now: i64) -> i32 {
        queue_with_terms(pool,profile,symbol,now,json!({"direction":"short","tpPct":null,"slPct":null,"timeShiftMinutes":15,"priceChangePct":0})).await
    }

    async fn queue_with_terms(pool: &PgPool, profile: Option<i64>, symbol: &str, now: i64, fixed: Value) -> i32 {
        let setup: i32 = sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,fixed_profile_id) values('bybit','linear',$1,'price_volume_spike',$5,'{}',to_timestamp($2::bigint),to_timestamp($3::bigint),'100','{}',$4) returning id")
            .bind(symbol).bind(now - 60).bind(now).bind(profile).bind(setups_domain::SPIKE_ALGORITHM_VERSION).fetch_one(pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let payload = json!({"instrument":{"exchange":"bybit","category":"linear","symbol":"X"},"raw":{},"recommendation":null,"fixedRecommendation":fixed});
        // The legacy scan carries the same fence shape without a profile id.
        let fence = json!({"algorithmVersion":setups_domain::SPIKE_ALGORITHM_VERSION,"params":{},"profileId":profile});
        enqueue(&mut tx, Enqueue { setup_id: setup, owner_id: "admin", algorithm_id: "price_volume_spike", slot_id: None, generation_id: None, config_revision: None,
            fixed_config: Some(&fence), raw_close_unix: now, expires_at_unix: now + 3600, payload: &payload }).await.unwrap();
        tx.commit().await.unwrap();
        setup
    }

    async fn profile_route_regression(pool: &PgPool) {
        use setups_domain::telegram_chart::{DeliveryMode, TelegramImageSettings, TimeframeMode};
        crate::migrate::ensure_migrations(pool).await.unwrap();
        sqlx::query("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1").execute(pool).await.unwrap();
        sqlx::query("insert into settings(key,value) values('live','{\"enabled\":true}') on conflict do nothing").execute(pool).await.unwrap();
        routes::sync_channels(pool, "admin", &json!([
            {"id":"a","name":"Alpha","telegramTitle":"Alpha","maskedChatId":"***001","status":"ready","isDefault":false},
            {"id":"b","name":"Beta","telegramTitle":"Beta","maskedChatId":"***002","status":"ready","isDefault":false},
        ])).await.unwrap();
        routes::set_route(pool, "admin", "price_volume_spike", &["a".into()], "immediate", &TelegramImageSettings::default()).await.unwrap();

        // One fixed profile and one manual (adaptive-table) profile of the same algorithm.
        let fixed_id: i64 = sqlx::query_scalar("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,enabled) values('admin','price_volume_spike',$1,'{}',true) returning id")
            .bind(setups_domain::SPIKE_ALGORITHM_VERSION).fetch_one(pool).await.unwrap();
        sqlx::query("insert into adaptive_live_permissions(owner_id,algorithm_id,enabled) values('admin','price_volume_spike',true) on conflict do nothing").execute(pool).await.unwrap();
        sqlx::query("insert into continuous_owner_lanes(owner_id) values('admin') on conflict do nothing").execute(pool).await.unwrap();
        sqlx::query("insert into continuous_processes(owner_id,algorithm_id,config) values('admin','price_volume_spike','{}') on conflict do nothing").execute(pool).await.unwrap();
        let manual_id: i64 = sqlx::query_scalar("insert into continuous_slots(owner_id,algorithm_id,min_setups_per_day,kind) values('admin','price_volume_spike',0,'manual_profile') returning id")
            .fetch_one(pool).await.unwrap();
        let generation: i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,execution_started_at,observation_cutoff,spec,status) values('admin','price_volume_spike',$1,1,0,now(),0,'{}','completed') returning id")
            .bind(manual_id).fetch_one(pool).await.unwrap();
        sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,desired_running,accepted_generation_id,kind) values($1,'admin','price_volume_spike',0,true,$2,'manual')")
            .bind(manual_id).bind(generation).execute(pool).await.unwrap();

        let now = Utc::now().timestamp();
        let channels = |setup: i32| sqlx::query_scalar::<_, Vec<Option<String>>>("select coalesce(array_agg(channel_id order by channel_id),'{}') from telegram_delivery_outbox where setup_id=$1")
            .bind(setup);
        let status = |setup: i32| sqlx::query_scalar::<_, String>("select telegram_delivery_status from live_setups where id=$1").bind(setup);

        // Without a profile row both the legacy scan and the fixed profile inherit the algorithm route.
        let legacy = queue_profile_setup(pool, None, "LEGACY", now).await;
        let inherited_fixed = queue_profile_setup(pool, Some(fixed_id), "FIXED1", now).await;
        assert_eq!(channels(legacy).fetch_one(pool).await.unwrap(), vec![Some("a".into())]);
        assert_eq!(channels(inherited_fixed).fetch_one(pool).await.unwrap(), vec![Some("a".into())]);
        assert_eq!(sqlx::query_scalar::<_, Option<i64>>("select fixed_profile_id from telegram_delivery_outbox where setup_id=$1").bind(inherited_fixed).fetch_one(pool).await.unwrap(), Some(fixed_id));
        assert_eq!(routes::image_settings_for(pool, "admin", "price_volume_spike", None, Some(fixed_id)).await.unwrap(), TelegramImageSettings::default());
        assert!(sqlx::query_scalar::<_, bool>("select telegram_route_allows('admin','price_volume_spike',null,$1,'a')").bind(fixed_id).fetch_one(pool).await.unwrap());

        // The registry lists the override with the profile identity only after it is saved.
        let before = routes::settings(pool, "admin").await.unwrap();
        assert_eq!(before["profileRoutes"], json!([]));
        let custom = TelegramImageSettings { expectancy: false, candles: true, timeframe_mode: TimeframeMode::Fixed, timeframe: "5m".into(), timeframe_source: None,
            visible_indicators: Some(vec![]), candle_count: 400, delivery_mode: DeliveryMode::Edit };
        assert!(matches!(routes::set_profile_route(pool, "admin", "fixed", fixed_id + 100, &["b".into()], "immediate", &custom, true).await.unwrap(), routes::ProfileRouteOutcome::NotFound));
        assert!(matches!(routes::set_profile_route(pool, "admin", "adaptive", manual_id, &["b".into()], "immediate", &custom, true).await.unwrap(), routes::ProfileRouteOutcome::NotFound), "kind must match the stored profile");
        assert!(matches!(routes::set_profile_route(pool, "admin", "fixed", fixed_id, &["missing".into()], "immediate", &custom, true).await.unwrap(), routes::ProfileRouteOutcome::Invalid(_)));
        let saved = match routes::set_profile_route(pool, "admin", "fixed", fixed_id, &["b".into()], "confirmed", &custom, true).await.unwrap() {
            routes::ProfileRouteOutcome::Saved(value) => value,
            other => panic!("unexpected outcome {other:?}"),
        };
        let entry = saved["profileRoutes"].as_array().unwrap().iter().find(|route| route["kind"] == "fixed" && route["profileId"].as_i64() == Some(fixed_id)).expect("fixed override listed");
        assert_eq!(entry["channelIds"], json!(["b"]));
        assert_eq!(entry["mode"], "confirmed");
        assert_eq!(entry["enabled"], true);
        assert_eq!(entry["image"]["candles"], true);
        assert_eq!(entry["image"]["candleCount"], 400);
        assert_eq!(saved["channels"].as_array().unwrap().iter().find(|channel| channel["id"] == "b").unwrap()["algorithmIds"], json!(["price_volume_spike"]));
        assert_eq!(routes::image_settings_for(pool, "admin", "price_volume_spike", None, Some(fixed_id)).await.unwrap(), custom);
        assert_eq!(routes::image_settings(pool, "admin", "price_volume_spike").await.unwrap(), TelegramImageSettings::default(), "algorithm route untouched");
        let overridden_fixed = queue_profile_setup(pool, Some(fixed_id), "FIXED2", now).await;
        let planned = queue_with_terms(pool,Some(fixed_id),"PLANNED",now,json!({"direction":"short","tpPct":10,"slPct":2,"timeShiftMinutes":3,"priceChangePct":0})).await;
        let timing:(i64,bool,i64,i64)=sqlx::query_as("select c.target,c.needs_price,extract(epoch from o.not_before)::bigint,extract(epoch from o.expires_at)::bigint from telegram_confirmation c join telegram_delivery_outbox o using(setup_id) where c.setup_id=$1")
            .bind(planned).fetch_one(pool).await.unwrap();
        assert_eq!(timing,(now+180,true,now+180,now+3780));
        assert_eq!(status(planned).fetch_one(pool).await.unwrap(),"pending");
        assert_eq!(sqlx::query_scalar::<_,String>("select status from telegram_outcomes where setup_id=$1").bind(planned).fetch_one(pool).await.unwrap(),"waiting");
        let due = queue_with_terms(pool,Some(fixed_id),"DUE",now-180,json!({"direction":"short","tpPct":10,"slPct":2,"timeShiftMinutes":3,"priceChangePct":null})).await;
        assert_eq!(channels(overridden_fixed).fetch_one(pool).await.unwrap(), vec![Some("b".into())]);
        assert!(!sqlx::query_scalar::<_, bool>("select telegram_route_allows('admin','price_volume_spike',null,$1,'a')").bind(fixed_id).fetch_one(pool).await.unwrap());

        // Manual (adaptive-table) profiles resolve through slot_id the same way.
        routes::set_profile_route(pool, "admin", "manual", manual_id, &["a".into(), "b".into()], "immediate", &TelegramImageSettings::default(), true).await.unwrap();
        assert_eq!(routes::image_settings_for(pool, "admin", "price_volume_spike", Some(manual_id), None).await.unwrap(), TelegramImageSettings::default());
        assert!(sqlx::query_scalar::<_, bool>("select telegram_route_allows('admin','price_volume_spike',$1,null,'b')").bind(manual_id).fetch_one(pool).await.unwrap());
        assert!(!sqlx::query_scalar::<_, bool>("select telegram_route_allows('admin','price_volume_spike',$1,null,'c')").bind(manual_id).fetch_one(pool).await.unwrap());

        // Permission of a fixed-profile job follows the profile row, not the legacy settings row.
        let jobs = claim(pool, "route-worker", 10).await.unwrap();
        assert!(!jobs.iter().any(|j|j.setup_id==i64::from(planned)));
        let ready = jobs.iter().find(|j|j.setup_id==i64::from(due)).unwrap();
        assert!(ready.waiting && ready.target==Some(now));
        assert!(!permitted(pool,"route-worker",ready).await.unwrap());
        assert!(confirm(pool,"route-worker",ready,Some(true)).await.unwrap());
        assert!(permitted(pool,"route-worker",ready).await.unwrap());
        assert!(enqueue_edit(pool,EditEnqueue {
            settings_revision:ready.settings_revision,setup_id:due,original_delivery_id:&ready.delivery_id,
            delivery_id:"edit:fixed",channel_id:"b",message_id:42,original_body_hash:&"0".repeat(64),
            text:"fixed caption",entities:&json!([]),payload:&ready.payload,settings:&custom,
            algorithm_id:&ready.algorithm_id,owner_id:&ready.owner_id,endpoint_url:&ready.endpoint_url,
            slot_id:None,fixed_profile_id:ready.fixed_profile_id,generation_id:None,config_revision:None,
            fixed_config:ready.fixed_config.as_ref(),raw_close_unix:ready.raw_close_unix,expires_at_unix:ready.expires_at_unix,
        }).await.unwrap());
        assert!(finish(pool,"route-worker",ready,TelegramOutcome::Sent).await.unwrap());
        let edit=claim_edit(pool,"route-edit",1).await.unwrap().pop().unwrap();
        assert_eq!(edit.fixed_profile_id,Some(fixed_id));
        assert!(permitted_edit(pool,"route-edit",&edit).await.unwrap());
        let job = jobs.iter().find(|job| job.setup_id == i64::from(overridden_fixed)).expect("claimed override job");
        assert!(!job.waiting && job.target.is_none());
        assert_eq!(job.fixed_profile_id, Some(fixed_id));
        assert!(permitted(pool, "route-worker", job).await.unwrap());
        sqlx::query("update fixed_live_profiles set enabled=false where id=$1").bind(fixed_id).execute(pool).await.unwrap();
        assert!(!permitted(pool, "route-worker", job).await.unwrap(), "stopped profile fences its pending delivery");
        sqlx::query("update fixed_live_profiles set enabled=true where id=$1").bind(fixed_id).execute(pool).await.unwrap();

        // "Do not send": new setups stay in the feed with no queue row; pending rows are cancelled by the same pass.
        routes::set_profile_route(pool, "admin", "fixed", fixed_id, &["b".into()], "immediate", &custom, false).await.unwrap();
        // The cancel pass retires the pending row; the outcome records why.
        assert!(!renew_edit(pool,"route-edit",&edit).await.unwrap());
        assert_eq!(status(due).fetch_one(pool).await.unwrap(),"sent");
        assert_eq!(sqlx::query_scalar::<_,String>("select status from telegram_outcomes where setup_id=$1").bind(planned).fetch_one(pool).await.unwrap(),"cancelled");
        assert!(channels(planned).fetch_one(pool).await.unwrap().is_empty());
        assert!(!sqlx::query_scalar::<_,bool>("select exists(select from telegram_confirmation where setup_id=$1)").bind(planned).fetch_one(pool).await.unwrap());
        assert_eq!(status(overridden_fixed).fetch_one(pool).await.unwrap(), "disabled");
        assert_eq!(sqlx::query_scalar::<_, String>("select status from telegram_outcomes where setup_id=$1").bind(overridden_fixed).fetch_one(pool).await.unwrap(), "cancelled");
        let muted = queue_profile_setup(pool, Some(fixed_id), "FIXED3", now).await;
        assert_eq!(channels(muted).fetch_one(pool).await.unwrap(), Vec::<Option<String>>::new());
        assert_eq!(status(muted).fetch_one(pool).await.unwrap(), "disabled");
        assert!(!renew(pool, "route-worker", job).await.unwrap());

        // Reverting deletes the override; inheritance resumes immediately.
        routes::delete_profile_route(pool, "admin", "fixed", fixed_id).await.unwrap();
        assert_eq!(status(legacy).fetch_one(pool).await.unwrap(), "pending");
        let reverted = queue_profile_setup(pool, Some(fixed_id), "FIXED4", now).await;
        assert_eq!(channels(reverted).fetch_one(pool).await.unwrap(), vec![Some("a".into())]);
        let after = routes::settings(pool, "admin").await.unwrap();
        assert_eq!(after["profileRoutes"].as_array().unwrap().len(), 1, "only the manual override remains");
        assert_eq!(after["profileRoutes"][0]["kind"], "manual");

        // Same signal, different owners and channels. Recreating the second profile must inherit again.
        let sibling: i64 = sqlx::query_scalar("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,enabled,fixed_analytics)
            select owner_id,algorithm_id,algorithm_version,params,true,'{\"direction\":\"long\"}' from fixed_live_profiles where id=$1 returning id")
            .bind(fixed_id).fetch_one(pool).await.unwrap();
        routes::set_profile_route(pool,"admin","fixed",sibling,&["b".into()],"immediate",&custom,true).await.unwrap();
        let second = queue_profile_setup(pool,Some(sibling),"FIXED4",now).await;
        assert_eq!(channels(second).fetch_one(pool).await.unwrap(),vec![Some("b".into())]);
        for id in [fixed_id,sibling] {
            crate::fixed_profiles::delete(pool,"admin",id).await.unwrap();
        }
        assert_eq!(crate::fixed_profiles::purge_deleted(pool,"admin").await.unwrap(),2);
        assert_eq!(crate::fixed_profiles::purge_deleted(pool,"admin").await.unwrap(),0);
        for (setup,id) in [(reverted,fixed_id),(second,sibling)] {
            assert_eq!(status(setup).fetch_one(pool).await.unwrap(),"disabled");
            assert_eq!(sqlx::query_scalar::<_,i64>("select fixed_profile_id from live_setups where id=$1").bind(setup).fetch_one(pool).await.unwrap(),id);
            assert!(channels(setup).fetch_one(pool).await.unwrap().is_empty());
        }
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from profile_telegram_routes where fixed_profile_id is not null").fetch_one(pool).await.unwrap(),0);
        assert_eq!(status(legacy).fetch_one(pool).await.unwrap(),"pending");
        let fresh: i64 = sqlx::query_scalar("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,enabled,fixed_analytics)
            select owner_id,algorithm_id,algorithm_version,params,true,fixed_analytics from fixed_live_profiles where id=$1 returning id")
            .bind(sibling).fetch_one(pool).await.unwrap();
        assert_ne!(fresh,sibling);
        let next = queue_profile_setup(pool,Some(fresh),"FIXED4",now).await;
        assert_eq!(channels(next).fetch_one(pool).await.unwrap(),vec![Some("a".into())]);

        // Both study-backed kinds must route actual queue rows, not just settings previews.
        let adaptive_id:i64=sqlx::query_scalar("insert into continuous_slots(owner_id,algorithm_id,min_setups_per_day) values('admin','price_volume_spike',1) returning id").fetch_one(pool).await.unwrap();
        let adaptive_generation:i64=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,execution_started_at,observation_cutoff,spec,status) values('admin','price_volume_spike',$1,1,1,now(),0,'{}','completed') returning id")
            .bind(adaptive_id).fetch_one(pool).await.unwrap();
        sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,desired_running,accepted_generation_id) values($1,'admin','price_volume_spike',1,true,$2)")
            .bind(adaptive_id).bind(adaptive_generation).execute(pool).await.unwrap();
        for (kind,slot,generation) in [("adaptive",adaptive_id,adaptive_generation),("manual",manual_id,generation)] {
            routes::delete_profile_route(pool,"admin",kind,slot).await.unwrap();
            let queue=async |symbol:&str| {
                let mut tx=pool.begin().await.unwrap();
                let plan=json!({"direction":"short","timeShiftMinutes":10,"tpPct":2,"slPct":1,"priceChangePct":null});
                let setup:i32=sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,adaptive_slot_id,adaptive_generation_id,recommendation)
                    values('bybit','linear',$1,'price_volume_spike',$2,'{}',to_timestamp($3::bigint),to_timestamp($4::bigint),'100','{}',$5,$6,$7) returning id")
                    .bind(symbol).bind(setups_domain::SPIKE_ALGORITHM_VERSION).bind(now-60).bind(now).bind(slot).bind(generation).bind(&plan).fetch_one(&mut *tx).await.unwrap();
                enqueue(&mut tx,Enqueue {setup_id:setup,owner_id:"admin",algorithm_id:"price_volume_spike",slot_id:Some(slot),generation_id:Some(generation),
                    config_revision:Some(1),fixed_config:None,raw_close_unix:now,expires_at_unix:now+3600,payload:&json!({"recommendation":plan})}).await.unwrap();
                tx.commit().await.unwrap();
                setup
            };
            let inherited=queue("INHERIT").await;
            assert_eq!(channels(inherited).fetch_one(pool).await.unwrap(),vec![Some("a".into())]);
            routes::set_profile_route(pool,"admin",kind,slot,&["b".into()],"confirmed",&custom,true).await.unwrap();
            assert_eq!(status(inherited).fetch_one(pool).await.unwrap(),"disabled");
            let delayed=queue("DELAY").await;
            assert_eq!(channels(delayed).fetch_one(pool).await.unwrap(),vec![Some("b".into())]);
            assert_eq!(sqlx::query_scalar::<_,i64>("select target from telegram_confirmation where setup_id=$1").bind(delayed).fetch_one(pool).await.unwrap(),now+600);
            routes::set_profile_route(pool,"admin",kind,slot,&["b".into()],"confirmed",&custom,false).await.unwrap();
            assert!(channels(delayed).fetch_one(pool).await.unwrap().is_empty());
            let muted=queue("MUTED").await;
            assert_eq!(status(muted).fetch_one(pool).await.unwrap(),"disabled");
            assert!(channels(muted).fetch_one(pool).await.unwrap().is_empty());
            routes::delete_profile_route(pool,"admin",kind,slot).await.unwrap();
            assert_eq!(channels(queue("RESTORED").await).fetch_one(pool).await.unwrap(),vec![Some("a".into())]);
            assert_eq!(channels(next).fetch_one(pool).await.unwrap(),vec![Some("a".into())]);
        }
        routes::set_profile_route(pool,"admin","manual",manual_id,&["a".into(),"b".into()],"immediate",&custom,true).await.unwrap();
        // Removing a channel from the registry prunes profile routes like algorithm routes.
        routes::sync_channels(pool, "admin", &json!([{"id":"a","name":"Alpha","telegramTitle":"Alpha","maskedChatId":"***001","status":"ready","isDefault":false}])).await.unwrap();
        let pruned: Vec<String> = sqlx::query_scalar("select unnest(channel_ids) from profile_telegram_routes where live_profile_id=$1").bind(manual_id).fetch_all(pool).await.unwrap();
        assert_eq!(pruned, vec!["a".to_owned()]);
    }

    #[tokio::test]
    async fn telegram_edit_queue_round_trip_and_budget() {
        use setups_domain::telegram_chart::TelegramImageSettings;
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; edit queue test skipped");
            return;
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        assert!(options.get_database().unwrap_or("").ends_with("_test"));
        let name = format!("telegram_edit_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("create database {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.database(&name))
            .await
            .unwrap();
        crate::migrate::ensure_migrations(&pool).await.unwrap();
        let setup = test_setup(&pool, "EDIT").await;
        let revision = sqlx::query_scalar::<_,i64>("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/' where id=1 returning revision").fetch_one(&pool).await.unwrap();
        sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) values('admin','price_volume_spike','{fixture}','immediate')").execute(&pool).await.unwrap();
        let budget_before: i64 = sqlx::query_scalar("select pending_jobs from telegram_delivery_budget where id=1")
            .fetch_one(&pool).await.unwrap();
        let now = chrono::Utc::now().timestamp();
        let source = EditEnqueue {
            settings_revision: revision,
            setup_id: setup,
            original_delivery_id: "live:1",
            delivery_id: "edit:test",
            channel_id: "fixture",
            message_id: 42,
            original_body_hash: &"0".repeat(64),
            text: "caption",
            entities: &json!([]),
            payload: &json!({}),
            settings: &TelegramImageSettings::default(),
            algorithm_id: "price_volume_spike",
            owner_id: "admin",
            endpoint_url: "https://relay.example/",
            slot_id: None,
            fixed_profile_id: None,
            generation_id: None,
            config_revision: None,
            fixed_config: None,
            raw_close_unix: now,
            expires_at_unix: now + 3600,
        };
        assert!(enqueue_edit(&pool, source).await.unwrap());
        let budget_after: i64 = sqlx::query_scalar("select pending_jobs from telegram_delivery_budget where id=1")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(budget_after, budget_before + 1);
        let mut jobs = claim_edit(&pool, "edit-worker", 1).await.unwrap();
        assert_eq!(jobs.len(), 1);
        let job = jobs.remove(0);
        assert_eq!(job.delivery_id, "edit:test");
        assert_eq!(job.original_delivery_id, "live:1");
        assert_eq!(job.message_id, 42);
        assert_eq!(job.settings, TelegramImageSettings::default());
        assert!(permitted_edit(&pool,"edit-worker",&job).await.unwrap());
        assert!(freeze_edit(&pool,"edit-worker",&job,b"first").await.unwrap());
        assert!(!freeze_edit(&pool,"edit-worker",&job,b"second").await.unwrap());
        sqlx::query("update telegram_relay_config set enabled=false where id=1").execute(&pool).await.unwrap();
        assert!(!permitted_edit(&pool,"edit-worker",&job).await.unwrap());
        assert!(!renew_edit(&pool,"edit-worker",&job).await.unwrap());
        assert!(finish_edit(&pool, "edit-worker", &job, TelegramEditOutcome::Sent).await.unwrap());
        let remaining: i64 = sqlx::query_scalar("select count(*) from telegram_edit_outbox")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(remaining, 0);
        let budget_final: i64 = sqlx::query_scalar("select pending_jobs from telegram_delivery_budget where id=1")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(budget_final, budget_before);
        pool.close().await;
        sqlx::query(&format!("drop database {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn v2_queue_migration_preserves_legacy_frozen_and_unfrozen_rows_and_reservations() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; isolated Telegram queue test skipped");
            return;
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        assert!(options.get_database().unwrap_or("").ends_with("_test"));
        assert!(matches!(
            options.get_host(),
            "localhost" | "127.0.0.1" | "::1"
        ));
        let name = format!("telegram_v2_queue_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("create database {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.database(&name))
            .await
            .unwrap();
        let fixture = pool.clone();
        let result = tokio::spawn(async move {
            queue_regression(&fixture).await;
        })
        .await;
        pool.close().await;
        sqlx::query(&format!("drop database {name} with (force)"))
            .execute(&mut admin)
            .await
            .unwrap();
        result.unwrap();
    }

    async fn queue_regression(pool: &PgPool) {
        // Deliberately build the previous schema before inserting legacy rows.
        // This proves the upgrade, not merely the post-upgrade default.
        let baseline = include_str!("../migrations/0010_baseline.sql")
            .lines()
            .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>()
            .join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;"))
            .execute(pool)
            .await
            .unwrap();
        for migration in [
            include_str!("../migrations/0011_run_names.sql"),
            include_str!("../migrations/0012_optimization_studies.sql"),
            include_str!("../migrations/0013_continuous_studies.sql"),
            include_str!("../migrations/0014_adaptive_live_readiness.sql"),
            include_str!("../migrations/0015_continuous_history_cleanup.sql"),
            include_str!("../migrations/0016_independent_live_initialization.sql"),
            include_str!("../migrations/0017_continuous_resume.sql"),
            include_str!("../migrations/0018_live_readmission.sql"),
            include_str!("../migrations/0019_telegram_relay.sql"),
        ] {
            sqlx::raw_sql(migration).execute(pool).await.unwrap();
        }
        sqlx::query("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1,state='unknown',telegram_channel='unknown',checked_at=null,reason=null,updated_at=clock_timestamp() where id=1")
            .execute(pool)
            .await
            .unwrap();
        let now = Utc::now().timestamp();
        for (index, frozen) in [(1, false), (2, true)] {
            let setup = test_setup(pool, &format!("LEGACY{index}")).await;
            let body = if frozen {
                Some(serde_json::to_vec(&json!({"version":1,"id":format!("legacy:{index}"),"text":"legacy literal *text*","expiresAt":now+3600,"attachment":null})).unwrap())
            } else {
                None
            };
            let hash = body
                .as_ref()
                .map(|bytes| format!("{:x}", Sha256::digest(bytes)));
            sqlx::query("insert into telegram_delivery_outbox(setup_id,delivery_id,endpoint_url,settings_revision,owner_id,algorithm_id,fixed_config,raw_close_unix,expires_at,payload,request_body,request_body_hash) values($1,$2,'https://relay.example/',1,'admin','price_volume_spike','{}',$3,to_timestamp($4),'{}',$5,$6)")
                .bind(setup).bind(format!("legacy:{index}")).bind(now).bind((now+3600)as f64).bind(body).bind(hash).execute(pool).await.unwrap();
        }
        let before: Vec<Value> =
            sqlx::query_scalar("select to_jsonb(o)-'fixed_profile_id' from telegram_delivery_outbox o order by id")
                .fetch_all(pool)
                .await
                .unwrap();
        let quota: i64 = sqlx::query_scalar("select pending_bytes from telegram_delivery_budget")
            .fetch_one(pool)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!("../migrations/0021_telegram_v2_queue.sql"))
            .execute(pool)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!("../migrations/0055_telegram_routes.sql"))
            .execute(pool)
            .await
            .unwrap();
        // The queue reader expects the current identity column. This fixture
        // deliberately models a partial pre-triangle schema, so the nullable
        // column 0062 adds is created directly instead of the full migration.
        sqlx::raw_sql(include_str!("../migrations/0058_telegram_image_settings.sql"))
            .execute(pool)
            .await
            .unwrap();
        sqlx::raw_sql("alter table telegram_delivery_outbox add column fixed_profile_id bigint;
            alter table live_setups add column fixed_profile_id bigint;
            create table profile_telegram_routes(owner_id text not null,live_profile_id bigint,fixed_profile_id bigint,channel_ids text[] not null default '{}',mode text not null default 'immediate',image_expectancy boolean not null default true,image_candles boolean not null default false,timeframe_mode text not null default 'fixed',timeframe text not null default '1m',timeframe_source text,visible_indicators text[],candle_count integer not null default 260,delivery_mode text not null default 'wait',enabled boolean not null default true)")
            .execute(pool)
            .await
            .unwrap();
        // ...and the real effective-route functions (the route table above is a
        // stand-in without the profile foreign keys of later migrations).
        let routes_migration = crate::migrate::migration_source(crate::migrate::PROFILE_TELEGRAM_ROUTES);
        let functions_start = routes_migration.find("CREATE FUNCTION telegram_effective_route").unwrap();
        let functions_end = routes_migration.find("DROP VIEW telegram_allowed_edits").unwrap();
        sqlx::raw_sql(&routes_migration[functions_start..functions_end]).execute(pool).await.unwrap();
        sqlx::query("update telegram_registry set channels=jsonb_build_array(jsonb_build_object('id','fixture','name','Fixture')) where owner_id='admin'")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) values('admin','price_volume_spike',array['fixture'],'immediate')")
            .execute(pool)
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, Vec<i16>>(
                "select array_agg(wire_version order by id) from telegram_delivery_outbox"
            )
            .fetch_one(pool)
            .await
            .unwrap(),
            vec![1, 1]
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select pending_bytes from telegram_delivery_budget")
                .fetch_one(pool)
                .await
                .unwrap(),
            quota
        );
        assert_eq!(sqlx::query_scalar::<_,Value>("select to_jsonb(o)-'wire_version'-'render_diagnostic'-'channel_id'-'cancelled'-'sending'-'fixed_profile_id' from telegram_delivery_outbox o order by id limit 1").fetch_one(pool).await.unwrap(),before[0]);
        let after:Vec<Value>=sqlx::query_scalar("select to_jsonb(o)-'wire_version'-'render_diagnostic'-'channel_id'-'cancelled'-'sending'-'fixed_profile_id' from telegram_delivery_outbox o order by id").fetch_all(pool).await.unwrap();
        assert_eq!(
            after, before,
            "upgrade must preserve every legacy row field and raw bytea/hash"
        );
        let old = claim(pool, "queue-fixture", 2).await.unwrap();
        for job in old {
            assert_eq!(job.wire_version, 1);
            let body=serde_json::to_vec(&json!({"version":1,"id":job.delivery_id,"text":"𝄞".repeat(4096),"expiresAt":job.expires_at_unix,"attachment":null})).unwrap();
            let frozen = freeze_message(pool, "queue-fixture", &job, &body)
                .await
                .unwrap()
                .unwrap();
            let expected = job.request_body.clone().unwrap_or(body);
            assert_eq!(
                frozen, expected,
                "unfrozen legacy renders as v1; frozen bytes remain exact"
            );
            assert_eq!(
                freeze_message(pool, "queue-fixture", &job, b"not new JSON")
                    .await
                    .unwrap()
                    .unwrap(),
                expected
            );
            assert!(
                sqlx::query("update telegram_delivery_outbox set wire_version=2 where id=$1")
                    .bind(job.id)
                    .execute(pool)
                    .await
                    .is_err()
            );
            assert!(
                finish(pool, "queue-fixture", &job, TelegramOutcome::Sent)
                    .await
                    .unwrap()
            );
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "select pending_jobs+pending_bytes from telegram_delivery_budget"
            )
            .fetch_one(pool)
            .await
            .unwrap(),
            0,
            "legacy reservations release unchanged"
        );

        let setup = test_setup(pool, "NEWV2").await;
        let payload = json!({});
        let fixed = json!({});
        let mut tx = pool.begin().await.unwrap();
        enqueue(
            &mut tx,
            Enqueue {
                setup_id: setup,
                owner_id: "admin",
                algorithm_id: "price_volume_spike",
                slot_id: None,
                generation_id: None,
                config_revision: None,
                fixed_config: Some(&fixed),
                raw_close_unix: now,
                expires_at_unix: now + 3600,
                payload: &payload,
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let job = claim(pool, "queue-fixture", 1).await.unwrap().remove(0);
        assert_eq!(job.wire_version, 3);
        let reserved: i64 = sqlx::query_scalar(
            "select reserved_bytes-octet_length(payload::text) from telegram_delivery_outbox",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(reserved, MAX_V2_BODY_BYTES as i64);
        for invalid in [
            serde_json::to_vec(&json!({"version":1,"id":job.delivery_id,"text":"wrong wire","expiresAt":job.expires_at_unix,"attachment":null})).unwrap(),
            serde_json::to_vec(&json!({"version":2,"id":job.delivery_id,"text":"😀 text","entities":[{"type":"code","offset":1,"length":1}],"expiresAt":job.expires_at_unix,"attachment":null})).unwrap(),
            vec![b' ';MAX_V2_BODY_BYTES+1],
        ] {assert!(freeze_message(pool,"queue-fixture",&job,&invalid).await.is_err());}
        let mut body=serde_json::to_vec(&json!({"version":3,"id":job.delivery_id,"channelId":"fixture","text":"😀 literal *name*","entities":[{"type":"code","offset":3,"length":7}],"expiresAt":job.expires_at_unix,"attachment":null})).unwrap();
        body.resize(MAX_V2_BODY_BYTES, b' ');
        let diagnostic = TelegramReason::new("png_unavailable", "Chart unavailable; text only.");
        assert_eq!(
            freeze_message_with_diagnostic(pool, "queue-fixture", &job, &body, Some(&diagnostic))
                .await
                .unwrap()
                .unwrap(),
            body
        );
        assert_eq!(
            freeze_message_with_diagnostic(pool, "queue-fixture", &job, b"changed", None)
                .await
                .unwrap()
                .unwrap(),
            body
        );
        assert!(
            sqlx::query(
                "update telegram_delivery_outbox set request_body='changed'::bytea where id=$1"
            )
            .bind(job.id)
            .execute(pool)
            .await
            .is_err()
        );
        assert!(
            finish(pool, "queue-fixture", &job, TelegramOutcome::Sent)
                .await
                .unwrap()
        );
        assert_eq!(
            sqlx::query_scalar::<_, Value>(
                "select error from telegram_outcomes where setup_id=$1"
            )
            .bind(setup)
            .fetch_one(pool)
            .await
            .unwrap(),
            json!(diagnostic)
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "select pending_jobs+pending_bytes from telegram_delivery_budget"
            )
            .fetch_one(pool)
            .await
            .unwrap(),
            0
        );

        configure_limits(pool, 100, 65536).await.unwrap();
        let setup = test_setup(pool, "FULLV2").await;
        let mut tx = pool.begin().await.unwrap();
        enqueue(
            &mut tx,
            Enqueue {
                setup_id: setup,
                owner_id: "admin",
                algorithm_id: "price_volume_spike",
                slot_id: None,
                generation_id: None,
                config_revision: None,
                fixed_config: Some(&fixed),
                raw_close_unix: now,
                expires_at_unix: now + 3600,
                payload: &payload,
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>(
                "select telegram_delivery_status from live_setups where id=$1"
            )
            .bind(setup)
            .fetch_one(pool)
            .await
            .unwrap(),
            "skipped_capacity",
            "reserve the entire v2 body cap before rendering"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "select pending_jobs+pending_bytes from telegram_delivery_budget"
            )
            .fetch_one(pool)
            .await
            .unwrap(),
            0
        );
    }
}
