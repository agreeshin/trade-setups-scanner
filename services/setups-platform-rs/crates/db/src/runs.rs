use crate::{DbError, replay_name, unix_to_ts};
use chrono::{DateTime, Utc};
use serde_json::Value;
use setups_domain::{AlgorithmParams, parameter_metadata::{SPIKE_PARAMETERS, numeric_parameters}};
use sqlx::Row;
use sqlx::postgres::{PgPool, PgRow};

pub mod resistance;

pub(crate) const CACHE_LOCK_KEY: i64 = 72_423_411;
// Instrument children are durable but private until the complete pair is published.
pub(crate) const RUN_VISIBLE:&str="(replay_runs.origin<>'study_actual' or exists(select 1 from study_actualizations a where a.owner_id=replay_runs.owner_id and a.study_id=replay_runs.actual_study_id and a.revision=replay_runs.actual_revision and a.job_id=replay_runs.actual_job_id and a.batch_id=replay_runs.batch_id and a.status='completed'))";
const BATCH_VISIBLE:&str="(b.origin<>'study_actual' or exists(select 1 from study_actualizations a where a.owner_id=b.owner_id and a.study_id=b.actual_study_id and a.revision=b.actual_revision and a.job_id=b.actual_job_id and a.batch_id=b.id and a.status='completed'))";

#[derive(Debug, Clone, PartialEq)]
pub struct ReplayRunFull {
    pub id: i64,
    pub name: String,
    pub batch_id: Option<i64>,
    pub exchange_code: String,
    pub category: String,
    pub symbol: String,
    pub status: String,
    pub cache_hit: bool,
    pub setups: Value,
    pub setup_count: i64,
    pub warmup_minutes: Option<i64>,
    pub processed_minutes: Option<i64>,
    pub error: Option<String>,
    pub algorithm_id: String,
    pub algorithm_version: String,
    pub params: Value,
    pub from_ts: DateTime<Utc>,
    pub to_ts: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub quality: Option<Value>,
    pub quality_source_run_id: Option<i64>,
    pub quality_computed_at: Option<DateTime<Utc>>,
    pub origin: String,
    pub continuous_generation_id: Option<i64>,
    pub continuous_study_id: Option<i64>,
    pub actual_study_id: Option<i64>,pub actual_revision:Option<i64>,pub actual_job_id:Option<String>,
}

const RUN_COLUMNS: &str = "id, name, batch_id, exchange_code, category, symbol, status, cache_hit, setups, warmup_minutes, \
     processed_minutes, error, algorithm_id, algorithm_version, from_ts, to_ts, created_at, params, \
     quality, quality_source_run_id, quality_computed_at, origin, coalesce(continuous_generation_id,(continuous_archive->>'generationId')::bigint) as continuous_generation_id, \
     coalesce((select study_id from continuous_generations where id=replay_runs.continuous_generation_id),(continuous_archive->>'studyId')::bigint) as continuous_study_id,actual_study_id,actual_revision,actual_job_id";

fn run_full_from_row(row: &PgRow) -> Result<ReplayRunFull, DbError> {
    let algorithm_id: String = row.try_get("algorithm_id")?;
    let name: Option<String> = row.try_get("name")?;
    Ok(ReplayRunFull {
        id: i64::from(row.try_get::<i32, _>("id")?),
        name: replay_name(name.as_deref(), &algorithm_id),
        batch_id: row.try_get::<Option<i32>, _>("batch_id")?.map(i64::from),
        exchange_code: row.try_get("exchange_code")?,
        category: row.try_get("category")?,
        symbol: row.try_get("symbol")?,
        status: row.try_get("status")?,
        cache_hit: row.try_get("cache_hit")?,
        setups: row
            .try_get::<Option<Value>, _>("setups")?
            .unwrap_or(Value::Null),
        setup_count: i64::from(row.try_get::<i32, _>("setup_count")?),
        warmup_minutes: row
            .try_get::<Option<i32>, _>("warmup_minutes")?
            .map(i64::from),
        processed_minutes: row
            .try_get::<Option<i32>, _>("processed_minutes")?
            .map(i64::from),
        error: row.try_get("error")?,
        algorithm_id,
        algorithm_version: row.try_get("algorithm_version")?,
        params: row.try_get("params")?,
        from_ts: row.try_get("from_ts")?,
        to_ts: row.try_get("to_ts")?,
        created_at: row.try_get("created_at")?,
        quality: row.try_get("quality")?,
        quality_source_run_id: row
            .try_get::<Option<i32>, _>("quality_source_run_id")?
            .map(i64::from),
        quality_computed_at: row.try_get("quality_computed_at")?,
        origin: row.try_get("origin")?,
        continuous_generation_id: row.try_get("continuous_generation_id")?,
        continuous_study_id: row.try_get("continuous_study_id")?,
        actual_study_id:row.try_get("actual_study_id")?,actual_revision:row.try_get("actual_revision")?,actual_job_id:row.try_get("actual_job_id")?,
    })
}

pub async fn list_recent_runs(pool: &PgPool, limit: i64) -> Result<Vec<ReplayRunFull>, DbError> {
    // Native archives are bounded per run but must not be multiplied by a list.
    let columns = RUN_COLUMNS.replace("setups,", "case when algorithm_id='resistance_short' then null::jsonb else setups end as setups,");
    let rows = sqlx::query(&format!(
        "select {columns}, coalesce(jsonb_array_length(setups), 0) as setup_count \
         from replay_runs where batch_id is null and {RUN_VISIBLE} order by id desc limit $1"
    ))
    .bind(limit as i32)
    .fetch_all(pool)
    .await?;
    rows.iter()
        .map(run_full_from_row)
        .collect::<Result<Vec<_>, _>>()
}

pub async fn get_admitted_runs(pool: &PgPool, ids: &[i32]) -> Result<Vec<ReplayRunFull>, DbError> {
    // A worker may already have copied a large cache hit; creation only returns metadata.
    let columns = RUN_COLUMNS.replace("setups,", "null::jsonb as setups,");
    let rows = sqlx::query(&format!(
        "select {columns}, coalesce(jsonb_array_length(setups), 0) as setup_count
         from replay_runs join unnest($1::int[]) with ordinality as requested(run_id,position)
         on replay_runs.id=requested.run_id where {RUN_VISIBLE} order by requested.position"
    )).bind(ids).fetch_all(pool).await?;
    rows.iter().map(run_full_from_row).collect()
}

pub async fn get_run_full(pool: &PgPool, run_id: i64) -> Result<Option<ReplayRunFull>, DbError> {
    let row = sqlx::query(&format!(
        "select {RUN_COLUMNS}, coalesce(jsonb_array_length(setups), 0) as setup_count \
         from replay_runs where id = $1 and {RUN_VISIBLE}"
    ))
    .bind(run_id as i32)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(run_full_from_row).transpose()
}

/// Only the batch detail endpoint reads these bounded, potentially large output
/// archives. Lists retain compact provenance IDs and never load analytical JSON.
pub async fn replay_batch_archive(pool: &PgPool, batch_id: i64) -> Result<Option<Value>, DbError> {
    let Ok(id) = i32::try_from(batch_id) else {
        return Ok(None);
    };
    Ok(sqlx::query_scalar("select jsonb_build_object('provenance',continuous_archive,'analytics',continuous_analytics_archive,'analyticsPresent',continuous_analytics_archive is not null,'context',continuous_analytics_context_archive,'replayManifest',continuous_replay_archive) from replay_batches where id=$1 and continuous_archive is not null")
        .bind(id).fetch_optional(pool).await?)
}

pub async fn rename_replay_run(pool: &PgPool, run_id: i64, name: &str) -> Result<bool, DbError> {
    let Ok(run_id) = i32::try_from(run_id) else {
        return Ok(false);
    };
    let result = sqlx::query("update replay_runs set name = $2, updated_at = now() where id = $1")
        .bind(run_id)
        .bind(name)
        .execute(pool)
        .await?;
    Ok(result.rows_affected() > 0)
}

pub async fn rename_replay_batch(
    pool: &PgPool,
    batch_id: i64,
    name: &str,
) -> Result<bool, DbError> {
    let Ok(batch_id) = i32::try_from(batch_id) else {
        return Ok(false);
    };
    let result = sqlx::query("update replay_batches set name = $2 where id = $1")
        .bind(batch_id)
        .bind(name)
        .execute(pool)
        .await?;
    Ok(result.rows_affected() > 0)
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunPage {
    pub run: ReplayRunFull,
    pub setups_page: Value,
}

pub async fn get_run_page(
    pool: &PgPool,
    run_id: i64,
    offset: i64,
    limit: i64,
) -> Result<Option<RunPage>, DbError> {
    let columns = RUN_COLUMNS.replace("setups,", "case when algorithm_id='resistance_short' then null::jsonb else setups end as setups,");
    let path = format!("$[{offset} to {}]", (offset + limit - 1).min(2_147_483_647));
    let query = if offset > 2_147_483_647 {
        format!(
            "select {columns}, coalesce(jsonb_array_length(setups), 0) as setup_count, '[]'::jsonb as setups_page from replay_runs where id = $1 and {RUN_VISIBLE}"
        )
    } else {
        format!(
            "select {columns}, coalesce(jsonb_array_length(setups), 0) as setup_count, \
             jsonb_path_query_array(coalesce(setups, '[]'::jsonb), $2::jsonpath) as setups_page \
             from replay_runs where id = $1 and {RUN_VISIBLE}"
        )
    };
    let mut statement = sqlx::query(&query).bind(run_id as i32);
    if offset <= 2_147_483_647 {
        statement = statement.bind(path);
    }
    let row = statement.fetch_optional(pool).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let setups_page: Value = row.try_get("setups_page")?;
    Ok(Some(RunPage {
        run: run_full_from_row(&row)?,
        setups_page,
    }))
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchSummary {
    pub id: i64,
    pub name: String,
    pub exchange_code: String,
    pub category: String,
    pub algorithm_id: String,
    pub algorithm_version: Option<String>,
    pub params: Value,
    pub from_ts: DateTime<Utc>,
    pub to_ts: DateTime<Utc>,
    pub instrument_count: i64,
    pub created_at: DateTime<Utc>,
    pub status: String,
    pub cache_hit: bool,
    pub setup_count: i64,
    pub active_instruments: i64,
    pub done_instruments: i64,
    pub failed_instruments: i64,
    pub cancelled_instruments: i64,
    pub origin: String,
    pub continuous_generation_id: Option<i64>,
    pub continuous_study_id: Option<i64>,
    pub actual_study_id:Option<i64>,pub actual_revision:Option<i64>,pub actual_job_id:Option<String>,
}

const BATCH_SELECT: &str = "select b.id, b.name, b.exchange_code, b.category, b.algorithm_id, b.algorithm_version, b.params, b.from_ts, b.to_ts, b.instrument_count, b.created_at, b.origin,b.actual_study_id,b.actual_revision,b.actual_job_id,coalesce(b.continuous_generation_id,(b.continuous_archive->>'generationId')::bigint) as continuous_generation_id, \
     coalesce((select study_id from continuous_generations where id=b.continuous_generation_id),(b.continuous_archive->>'studyId')::bigint) as continuous_study_id, \
     count(*) filter (where r.status in ('queued','running','cancel_requested')) as active_instruments, \
     count(*) filter (where r.status = 'done') as done_instruments, \
     count(*) filter (where r.status = 'failed') as failed_instruments, \
     count(*) filter (where r.status = 'cancelled') as cancelled_instruments, \
     coalesce(sum(case when jsonb_typeof(r.setups) = 'array' then jsonb_array_length(r.setups) else 0 end), 0) as setup_count, \
     bool_and(r.cache_hit) as cache_hit";

fn batch_from_row(row: &PgRow) -> Result<BatchSummary, DbError> {
    let algorithm_id: String = row.try_get("algorithm_id")?;
    let name: Option<String> = row.try_get("name")?;
    let active: i64 = row.try_get("active_instruments").unwrap_or(0);
    let done: i64 = row.try_get("done_instruments").unwrap_or(0);
    let failed: i64 = row.try_get("failed_instruments").unwrap_or(0);
    Ok(BatchSummary {
        id: i64::from(row.try_get::<i32, _>("id").unwrap_or(0)),
        name: replay_name(name.as_deref(), &algorithm_id),
        exchange_code: row.try_get("exchange_code").unwrap_or_default(),
        category: row.try_get("category").unwrap_or_default(),
        algorithm_id,
        algorithm_version: row.try_get("algorithm_version").unwrap(),
        params: row.try_get("params").unwrap_or(Value::Null),
        from_ts: row.try_get("from_ts").unwrap_or_else(|_| unix_to_ts(0)),
        to_ts: row.try_get("to_ts").unwrap_or_else(|_| unix_to_ts(0)),
        instrument_count: i64::from(row.try_get::<i32, _>("instrument_count").unwrap_or(0)),
        created_at: row.try_get("created_at").unwrap_or_else(|_| unix_to_ts(0)),
        status: if active > 0 {
            "running"
        } else if done > 0 {
            "done"
        } else if failed > 0 {
            "failed"
        } else {
            "cancelled"
        }
        .to_string(),
        cache_hit: row.try_get::<Option<bool>, _>("cache_hit").unwrap_or(None) == Some(true),
        setup_count: row.try_get("setup_count").unwrap_or(0),
        active_instruments: active,
        done_instruments: done,
        failed_instruments: failed,
        cancelled_instruments: row.try_get("cancelled_instruments").unwrap_or(0),
        origin: row.try_get("origin")?,
        continuous_generation_id: row.try_get("continuous_generation_id")?,
        continuous_study_id: row.try_get("continuous_study_id")?,
        actual_study_id:row.try_get("actual_study_id")?,actual_revision:row.try_get("actual_revision")?,actual_job_id:row.try_get("actual_job_id")?,
    })
}

pub async fn list_replay_batches(pool: &PgPool, limit: i64) -> Result<Vec<BatchSummary>, DbError> {
    let rows = sqlx::query(&format!(
        "{BATCH_SELECT} from replay_batches b join replay_runs r on r.batch_id = b.id \
         where {BATCH_VISIBLE} group by b.id order by b.id desc limit $1"
    ))
    .bind(limit as i32)
    .fetch_all(pool)
    .await?;
    rows.iter().map(batch_from_row).collect()
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunIntervals {
    pub quality: Option<Value>,
    pub quality_source_run_id: Option<i64>,
    pub intervals: Vec<(i64, i64, String)>,
    pub total: i64,
    pub available: bool,
}

pub async fn get_run_intervals(
    pool: &PgPool,
    run_id: i64,
    offset: i64,
    limit: i64,
) -> Result<Option<RunIntervals>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("set transaction isolation level repeatable read")
        .execute(&mut *tx)
        .await?;
    let run = sqlx::query(&format!("select quality, quality_source_run_id from replay_runs where id = $1 and {RUN_VISIBLE}"))
        .bind(run_id as i32)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(run) = run else {
        tx.commit().await?;
        return Ok(None);
    };
    let quality: Option<Value> = run.try_get("quality")?;
    let quality_source_run_id: Option<i64> = run
        .try_get::<Option<i32>, _>("quality_source_run_id")?
        .map(i64::from);
    if quality.is_none() || quality_source_run_id.is_none() {
        tx.commit().await?;
        return Ok(Some(RunIntervals {
            quality,
            quality_source_run_id,
            intervals: Vec::new(),
            total: 0,
            available: false,
        }));
    }
    let count_row =
        sqlx::query("select count(*)::bigint as n from replay_quality_intervals where run_id = $1")
            .bind(quality_source_run_id)
            .fetch_one(&mut *tx)
            .await?;
    let total: i64 = count_row.try_get("n")?;
    let rows = sqlx::query(
        "select from_unix, to_unix, reason from replay_quality_intervals where run_id = $1 \
         order by from_unix offset $2 limit $3",
    )
    .bind(quality_source_run_id)
    .bind(offset)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;
    let intervals = rows
        .iter()
        .map(|row| {
            let from: i64 = match row.try_get::<i64, _>("from_unix") {
                Ok(value) => value,
                Err(_) => i64::from(row.try_get::<i32, _>("from_unix").unwrap_or(0)),
            };
            let to: i64 = match row.try_get::<i64, _>("to_unix") {
                Ok(value) => value,
                Err(_) => i64::from(row.try_get::<i32, _>("to_unix").unwrap_or(0)),
            };
            let reason: String = row.try_get("reason").unwrap_or_default();
            (from, to, reason)
        })
        .collect();
    tx.commit().await?;
    Ok(Some(RunIntervals {
        quality,
        quality_source_run_id,
        intervals,
        total,
        available: true,
    }))
}

pub async fn cache_stats(pool: &PgPool) -> Result<(i64, i64), DbError> {
    let count_row = sqlx::query("select count(*)::bigint as n from replay_cache")
        .fetch_one(pool)
        .await?;
    let size_row = sqlx::query("select pg_total_relation_size('replay_cache')::bigint as size")
        .fetch_one(pool)
        .await?;
    Ok((count_row.try_get("n")?, size_row.try_get("size")?))
}

async fn advance_generation(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) -> Result<(), DbError> {
    let generation = uuid_string();
    let value = serde_json::json!({ "generation": generation });
    sqlx::query(
        "insert into settings (key, value, updated_at) values ('replay-cache-generation', $1, now()) \
         on conflict (key) do update set value = excluded.value, updated_at = now()",
    )
    .bind(&value)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn uuid_string() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

pub async fn cache_clear_by_instrument(
    pool: &PgPool,
    exchange_code: &str,
    category: &str,
    symbol: &str,
) -> Result<u64, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(CACHE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    advance_generation(&mut tx).await?;
    let removed = sqlx::query(
        "delete from replay_cache where exchange_code = $1 and category = $2 and symbol = $3",
    )
    .bind(exchange_code)
    .bind(category)
    .bind(symbol)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(removed)
}

pub async fn cache_clear_all(pool: &PgPool) -> Result<u64, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(CACHE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    advance_generation(&mut tx).await?;
    let removed = sqlx::query("delete from replay_cache")
        .execute(&mut *tx)
        .await?
        .rows_affected();
    tx.commit().await?;
    Ok(removed)
}

pub struct CacheCompletion {
    pub quality: Option<Value>,
    pub quality_source_run_id: Option<i64>,
    pub computed_at: DateTime<Utc>,
    pub setups: Value,
    pub warmup_minutes: i64,
    pub processed_minutes: i64,
}

pub async fn complete_run_from_cache(
    pool: &PgPool,
    run_id: i64,
    cached: &CacheCompletion,
) -> Result<(), DbError> {
    let mut tx = pool.begin().await?;
    let current = sqlx::query("select status from replay_runs where id = $1 for update")
        .bind(run_id as i32)
        .fetch_one(&mut *tx)
        .await?;
    let status: String = current.try_get("status")?;
    let new_status = if status == "cancel_requested" {
        "cancelled"
    } else {
        "done"
    };
    sqlx::query(
        "update replay_runs set status = $2, cache_hit = true, quality = $3, quality_source_run_id = $4, \
         quality_computed_at = $5, setups = $6, warmup_minutes = $7, processed_minutes = $8, updated_at = now() \
         where id = $1",
    )
    .bind(run_id as i32)
    .bind(new_status)
    .bind(&cached.quality)
    .bind(cached.quality_source_run_id.map(|id| id as i32))
    .bind(cached.computed_at)
    .bind(&cached.setups)
    .bind(cached.warmup_minutes as i32)
    .bind(cached.processed_minutes as i32)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn mark_run_instrument_not_found(
    pool: &PgPool,
    run_id: i64,
) -> Result<ReplayRunFull, DbError> {
    let row = sqlx::query(&format!(
        "update replay_runs set status = 'failed', error = 'instrument not found in market data catalog', updated_at = now() \
         where id = $1 returning {RUN_COLUMNS}, coalesce(jsonb_array_length(setups), 0) as setup_count"
    ))
    .bind(run_id as i32)
    .fetch_one(pool)
    .await?;
    run_full_from_row(&row)
}

/// Effective params of an algorithm for live scanning: algorithm defaults
/// overlaid with the `params` object stored under the `algorithm:{id}` setting.
/// Corrupt stored params fall back to defaults, matching the historical
/// lenient behaviour of the live loop.
pub async fn get_algorithm_params(
    pool: &PgPool,
    algorithm_id: &str,
) -> Result<AlgorithmParams, DbError> {
    let stored = crate::settings_get(pool, &format!("algorithm:{algorithm_id}")).await?;
    Ok(algorithm_params_from_settings(
        algorithm_id,
        stored.as_ref(),
    ))
}

pub(crate) fn algorithm_params_from_settings(
    algorithm_id: &str,
    stored: Option<&Value>,
) -> AlgorithmParams {
    // Unknown legacy IDs have always used the Spike defaults and wire shape.
    let registration = numeric_parameters(algorithm_id).unwrap_or(SPIKE_PARAMETERS);
    let defaults = (registration.defaults)();
    let mut value = serde_json::to_value(&defaults).unwrap_or(Value::Null);
    if let Some(stored_params) = stored.and_then(|stored| stored.get("params"))
        && let (Some(target), Some(source)) = (value.as_object_mut(), stored_params.as_object())
    {
        for (key, entry) in source {
            target.insert(key.clone(), entry.clone());
        }
    }
    (registration.decode)(value).unwrap_or(defaults)
}

#[cfg(test)]
#[test]
fn settings_params_preserve_legacy_overlay_and_fallback() {
    for (id, defaults) in [
        (setups_domain::SPIKE_ALGORITHM_ID, AlgorithmParams::default()),
        (setups_domain::SPIKE_DROP_ALGORITHM_ID, AlgorithmParams::SpikeDrop(setups_domain::SpikeDropParams::default())),
        ("unknown-legacy-id", AlgorithmParams::default()),
    ] {
        assert_eq!(algorithm_params_from_settings(id, None), defaults);
        let mut expected = serde_json::to_value(&defaults).unwrap();
        expected["windowMinutes"] = serde_json::json!(17);
        let partial = serde_json::json!({"params": {"windowMinutes": 17}});
        assert_eq!(serde_json::to_value(algorithm_params_from_settings(id, Some(&partial))).unwrap(), expected);
        let corrupt = serde_json::json!({"params": {"windowMinutes": 17, "cooldownMinutes": "invalid"}});
        assert_eq!(algorithm_params_from_settings(id, Some(&corrupt)), defaults);
        let non_object = serde_json::json!({"params": [17]});
        assert_eq!(algorithm_params_from_settings(id, Some(&non_object)), defaults);
    }
}

pub async fn get_replay_batch(
    pool: &PgPool,
    batch_id: i64,
) -> Result<Option<BatchSummary>, DbError> {
    let rows = sqlx::query(&format!(
        "{BATCH_SELECT} from replay_batches b join replay_runs r on r.batch_id = b.id \
         where b.id = $1 and {BATCH_VISIBLE} group by b.id"
    ))
    .bind(batch_id as i32)
    .fetch_optional(pool)
    .await?;
    rows.as_ref().map(batch_from_row).transpose()
}

const QUEUE_LOCK_KEY: i64 = 72_423_412;

pub async fn cancel_replay_batch(
    pool: &PgPool,
    batch_id: i64,
) -> Result<Option<(u64, u64)>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let batch = sqlx::query("select id,origin,algorithm_id,algorithm_version,from_ts,to_ts from replay_batches where id = $1 for share")
        .bind(batch_id as i32)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(batch) = batch else {
        tx.commit().await?;
        return Ok(None);
    };
    if batch.try_get::<String, _>("origin")? == "continuous" {
        return Ok(Some((0, 0)));
    }
    use setups_domain::triangles::DirectionalTrianglesParams;
    let algorithm = batch.try_get::<&str,_>("algorithm_id")?;
    if [DirectionalTrianglesParams::<true>::IDENTITY, DirectionalTrianglesParams::<false>::IDENTITY]
        .iter().any(|id| id.algorithm_id == algorithm) {
        let from = batch.try_get::<DateTime<Utc>,_>("from_ts")?.timestamp();
        let to = batch.try_get::<DateTime<Utc>,_>("to_ts")?.timestamp();
        if from < 0 || from >= to || from % 60 != 0 || to % 60 != 0 { return Ok(Some((0,0))); }
        let empty = setups_detector::quality::ReplayQualityTracker::new(from,to,0);
        let (queued,running) = sqlx::query_as::<_,(i64,i64)>("with changed as (
            update replay_runs r set status=case when r.status='queued' then 'cancelled' else 'cancel_requested' end,
                quality=case when r.status='queued' then $2 else r.quality end,
                quality_source_run_id=case when r.status='queued' then r.id else r.quality_source_run_id end,
                processed_minutes=case when r.status='queued' then 0 else r.processed_minutes end,
                warmup_minutes=case when r.status='queued' then 0 else r.warmup_minutes end,updated_at=now()
            from replay_batches b where b.id=$1 and r.batch_id=b.id and r.status in ('queued','running')
                and b.origin='manual' and r.origin=b.origin and b.owner_id='admin' and r.owner_id=b.owner_id
                and b.instrument_count between 2 and 1000 and b.algorithm_id=r.algorithm_id
                and b.algorithm_version='1' and r.algorithm_version=b.algorithm_version and b.params=r.params
                and b.exchange_code=r.exchange_code and b.category=r.category and b.from_ts=r.from_ts and b.to_ts=r.to_ts
            returning r.status)
            select count(*) filter(where status='cancelled'),count(*) filter(where status='cancel_requested') from changed")
            .bind(batch_id as i32).bind(serde_json::to_value(empty.quality()).map_err(crate::json_error)?)
            .fetch_one(&mut *tx).await?;
        tx.commit().await?;
        return Ok(Some((queued as u64,running as u64)));
    }
    let cancelled = sqlx::query(
        "update replay_runs set status = 'cancelled', updated_at = now() \
         where batch_id = $1 and status = 'queued'",
    )
    .bind(batch_id as i32)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let cancel_requested = sqlx::query(
        "update replay_runs set status = 'cancel_requested', updated_at = now() \
         where batch_id = $1 and status = 'running'",
    )
    .bind(batch_id as i32)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(Some((cancelled, cancel_requested)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchDeleteOutcome {
    Deleted {
        runs_deleted: u64,
        quality_intervals_deleted: u64,
    },
    Active,
    Referenced,
}

pub async fn delete_replay_batch(
    pool: &PgPool,
    batch_id: i64,
) -> Result<Option<BatchDeleteOutcome>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let batch = sqlx::query("select id from replay_batches where id = $1")
        .bind(batch_id as i32)
        .fetch_optional(&mut *tx)
        .await?;
    if batch.is_none() {
        tx.commit().await?;
        return Ok(None);
    }
    if sqlx::query_scalar::<_, bool>(
        "select exists(select 1 from continuous_generations where replay_batch_id=$1) or exists(select 1 from replay_batches where id=$1 and origin='study_actual')",
    )
    .bind(batch_id as i32)
    .fetch_one(&mut *tx)
    .await?
    {
        return Ok(Some(BatchDeleteOutcome::Referenced));
    }
    let children = sqlx::query("select status from replay_runs where batch_id = $1")
        .bind(batch_id as i32)
        .fetch_all(&mut *tx)
        .await?;
    if children.iter().any(|row| {
        row.try_get::<String, _>("status")
            .is_ok_and(|status| status != "done" && status != "failed" && status != "cancelled")
    }) {
        tx.commit().await?;
        return Ok(Some(BatchDeleteOutcome::Active));
    }
    let quality_intervals_deleted = sqlx::query(
        "delete from replay_quality_intervals where run_id in \
         (select id from replay_runs where batch_id = $1)",
    )
    .bind(batch_id as i32)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let runs_deleted = sqlx::query("delete from replay_runs where batch_id = $1")
        .bind(batch_id as i32)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    sqlx::query("delete from replay_batches where id = $1")
        .bind(batch_id as i32)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(BatchDeleteOutcome::Deleted {
        runs_deleted,
        quality_intervals_deleted,
    }))
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchSetupRow {
    pub setup: Value,
    pub exchange_code: String,
    pub category: String,
    pub symbol: String,
    pub algorithm_id: String,
    pub algorithm_version: Option<String>,
    pub params: Value,
}

fn batch_setup_from_row(row: &PgRow) -> BatchSetupRow {
    BatchSetupRow {
        setup: row.try_get("setup").unwrap_or(Value::Null),
        exchange_code: row.try_get("exchange_code").unwrap_or_default(),
        category: row.try_get("category").unwrap_or_default(),
        symbol: row.try_get("symbol").unwrap_or_default(),
        algorithm_id: row.try_get("algorithm_id").unwrap_or_default(),
        algorithm_version: row.try_get("algorithm_version").unwrap(),
        params: row.try_get("params").unwrap_or(Value::Null),
    }
}

pub async fn replay_batch_result_page(
    pool: &PgPool,
    batch_id: i64,
    offset: i64,
    limit: i64,
) -> Result<Option<(Vec<BatchSetupRow>, i64)>, DbError> {
    let batch = sqlx::query(&format!("select b.id from replay_batches b where b.id = $1 and {BATCH_VISIBLE}"))
        .bind(batch_id as i32)
        .fetch_optional(pool)
        .await?;
    if batch.is_none() {
        return Ok(None);
    }
    let total_row = sqlx::query(
        "select coalesce(sum(case when jsonb_typeof(setups) = 'array' \
         then jsonb_array_length(setups) else 0 end), 0)::bigint as total \
         from replay_runs where batch_id = $1",
    )
    .bind(batch_id as i32)
    .fetch_one(pool)
    .await?;
    let total: i64 = total_row.try_get("total")?;
    let rows = sqlx::query(
        "select s.value as setup, r.exchange_code, r.category, r.symbol, r.algorithm_id, r.algorithm_version, r.params \
         from replay_runs r \
         cross join lateral jsonb_array_elements(case when jsonb_typeof(r.setups) = 'array' \
         then r.setups else '[]'::jsonb end) with ordinality as s(value, ordinality) \
         where r.batch_id = $1 \
         order by (s.value->>'closeTimeUnix')::bigint desc, r.id asc, s.ordinality asc \
         limit $2 offset $3",
    )
    .bind(batch_id as i32)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    let setups = rows.iter().map(batch_setup_from_row).collect();
    Ok(Some((setups, total)))
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveSetupRow {
    pub id: i64,
    pub exchange_code: String,
    pub category: String,
    pub symbol: String,
    pub algorithm_id: String,
    pub algorithm_version: Option<String>,
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
    pub close_price: String,
}

pub async fn live_setups_snapshot(pool: &PgPool) -> Result<i64, DbError> {
    let row = sqlx::query("select coalesce(max(id), 0)::int as id from live_setups")
        .fetch_one(pool)
        .await?;
    Ok(i64::from(row.try_get::<i32, _>("id")?))
}

pub async fn complete_run_from_cache_by_key(
    pool: &PgPool,
    run_id: i64,
    cache_key: &str,
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(CACHE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let cached = sqlx::query(
        "select warmup_minutes, processed_minutes, quality, quality_source_run_id, computed_at \
         from replay_cache where cache_key = $1",
    )
    .bind(cache_key)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(cached) = cached else {
        tx.commit().await?;
        return Ok(false);
    };
    let warmup_minutes: i32 = cached.try_get("warmup_minutes")?;
    let processed_minutes: i32 = cached.try_get("processed_minutes")?;
    let quality: Option<Value> = cached.try_get("quality")?;
    let quality_source_run_id: Option<i32> = cached.try_get("quality_source_run_id")?;
    let computed_at: DateTime<Utc> = cached.try_get("computed_at")?;
    sqlx::query(
        "update replay_runs set status = 'done', cache_hit = true, quality = $2, \
         quality_source_run_id = $3, quality_computed_at = $4, \
         setups = (select setups from replay_cache where cache_key = $5), \
         warmup_minutes = $6, processed_minutes = $7, updated_at = now() \
         where id = $1 and status = 'running'",
    )
    .bind(run_id as i32)
    .bind(&quality)
    .bind(quality_source_run_id)
    .bind(computed_at)
    .bind(cache_key)
    .bind(warmup_minutes)
    .bind(processed_minutes)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveSetupFull {
    pub id: i64,
    pub exchange_code: String,
    pub category: String,
    pub symbol: String,
    pub algorithm_id: String,
    pub algorithm_version: Option<String>,
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
    pub close_price: String,
    pub params: Value,
    pub details: Option<Value>,
    pub origin: String,
    pub adaptive_slot_id: Option<i64>,
    pub adaptive_generation_id: Option<i64>,
    pub recommendation: Option<Value>,
    pub fixed_recommendation: Option<Value>,
    pub trade_outcome: Option<Value>,
    pub external_name: String,
}

pub async fn live_setups_search(
    pool: &PgPool,
    snapshot_id: i64,
    q: Option<&str>,
    offset: i64,
    limit: i64,
    hide_gate_failed: bool,
) -> Result<(i64, Vec<LiveSetupFull>), DbError> {
    live_setups_search_filtered(pool, snapshot_id, offset, limit, hide_gate_failed,
        &LiveSetupFilter { q: q.map(str::to_owned), ..Default::default() }).await
}

/// Operation-owned filters shared by history and numerical analytics. An empty
/// study list is an explicit empty selection; None means all, including WATCH.
#[derive(Debug, Default, Clone)]
pub struct LiveSetupFilter {
    pub one_per_instrument_minute: bool,
    pub q: Option<String>,
    pub algorithm_id: Option<String>,
    pub from_unix: Option<i64>,
    pub to_unix: Option<i64>,
    pub studies: Option<Vec<i64>>,
}

pub fn push_live_setup_filters(query: &mut sqlx::QueryBuilder<'_, sqlx::Postgres>, filter: &LiveSetupFilter) {
    if let Some(q) = &filter.q {
        query.push(" and strpos(lower(concat_ws(' ', symbol, exchange_code, algorithm_id)), lower(")
            .push_bind(q.clone()).push(")) > 0");
    }
    if let Some(algorithm) = &filter.algorithm_id {
        query.push(" and algorithm_id = ").push_bind(algorithm.clone());
    }
    if let Some(from) = filter.from_unix {
        query.push(" and close_time >= to_timestamp(").push_bind(from as f64).push(")");
    }
    if let Some(to) = filter.to_unix {
        query.push(" and close_time < to_timestamp(").push_bind(to as f64).push(")");
    }
    if let Some(studies) = &filter.studies {
        // Only a nonempty selection preserves signals without profile provenance.
        if !studies.is_empty() {
            query.push(" and ((adaptive_slot_id is null and adaptive_generation_id is null and adaptive_generation_archive is null and recommendation is null) or ");
        } else {
            query.push(" and (");
        }
        // CASE avoids casts of malformed legacy values; numeric also safely
        // handles a 19-digit value outside bigint without losing valid IDs.
        query.push("(case when (recommendation->>'studyId') ~ '^[0-9]{1,19}$' then (recommendation->>'studyId')::numeric end) = any(")
            .push_bind(studies.clone()).push("::bigint[]))");
    }
}

// Pick before outcome visibility and numerical eligibility, never from a single page.
pub fn push_live_selection(query: &mut sqlx::QueryBuilder<'_, sqlx::Postgres>, filter: &LiveSetupFilter, snapshot_id: Option<i64>) {
    if filter.one_per_instrument_minute {
        query.push(" and id in (select distinct on (exchange_code, category, symbol, date_trunc('minute', close_time)) id from live_setups where true");
    }
    if let Some(id) = snapshot_id {
        query.push(" and id <= ").push_bind(id as i32);
    }
    push_live_setup_filters(query, filter);
    if filter.one_per_instrument_minute {
        query.push(" order by exchange_code, category, symbol, date_trunc('minute', close_time),
            case when recommendation #>> '{expectancy,forecastR,status}' = 'available'
                 and jsonb_typeof(recommendation #> '{expectancy,forecastR,value}') = 'number'
                 then (recommendation #>> '{expectancy,forecastR,value}')::numeric end desc nulls last,
            close_time desc, id desc)");
    }
}

const LIVE_SETUP_COLUMNS: &str = "id, exchange_code, category, symbol, algorithm_id, algorithm_version, open_time, close_time, close_price, params, details, adaptive_slot_id, coalesce(adaptive_generation_id,(adaptive_generation_archive->>'generationId')::bigint) as adaptive_generation_id, recommendation, fixed_recommendation, trade_outcome, external_name";

pub async fn live_setups_search_filtered(pool: &PgPool, snapshot_id: i64, offset: i64, limit: i64,
    hide_gate_failed: bool, filter: &LiveSetupFilter) -> Result<(i64, Vec<LiveSetupFull>), DbError> {
    let mut count = sqlx::QueryBuilder::new("select count(*)::bigint from live_setups where true");
    push_live_selection(&mut count, filter, Some(snapshot_id));
    if hide_gate_failed { count.push(" and trade_outcome->>'status' is distinct from 'gate_failed'"); }
    let total = count.build_query_scalar::<i64>().fetch_one(pool).await?;
    let mut page = sqlx::QueryBuilder::new(format!("select {LIVE_SETUP_COLUMNS} from live_setups where true"));
    push_live_selection(&mut page, filter, Some(snapshot_id));
    if hide_gate_failed { page.push(" and trade_outcome->>'status' is distinct from 'gate_failed'"); }
    page.push(" order by close_time desc, id desc offset ").push_bind(offset).push(" limit ").push_bind(limit);
    let rows = page.build().fetch_all(pool).await?;
    Ok((total, rows.iter().map(live_setup_full).collect::<Result<_, _>>()?))
}

pub async fn get_live_setup_full(pool: &PgPool, id: i64) -> Result<Option<LiveSetupFull>, DbError> {
    let sql = format!("select {LIVE_SETUP_COLUMNS} from live_setups where id=$1");
    sqlx::query(&sql).bind(id as i32).fetch_optional(pool).await?.as_ref().map(live_setup_full).transpose()
}

fn live_setup_full(row: &PgRow) -> Result<LiveSetupFull, DbError> {
            Ok(LiveSetupFull {
                id: i64::from(row.try_get::<i32, _>("id")?),
                exchange_code: row.try_get("exchange_code")?,
                category: row.try_get("category")?,
                symbol: row.try_get("symbol")?,
                algorithm_id: row.try_get("algorithm_id")?,
                algorithm_version: row.try_get("algorithm_version")?,
                open_time: row.try_get("open_time")?,
                close_time: row.try_get("close_time")?,
                close_price: row.try_get("close_price")?,
                params: row.try_get("params")?,
                details: row.try_get("details")?,
                origin: if row.try_get::<Option<i64>, _>("adaptive_slot_id")?.is_some() {
                    "continuous".into()
                } else {
                    "manual".into()
                },
                adaptive_slot_id: row.try_get("adaptive_slot_id")?,
                adaptive_generation_id: row.try_get("adaptive_generation_id")?,
                recommendation: row.try_get("recommendation")?,
                fixed_recommendation: row.try_get("fixed_recommendation")?,
                trade_outcome: row.try_get("trade_outcome")?,
                external_name: row
                    .try_get::<Option<String>, _>("external_name")?
                    .unwrap_or_else(|| {
                        crate::algorithm_name(&row.get::<String, _>("algorithm_id"))
                    }),
            })
}

pub async fn last_live_setup_open_time(
    pool: &PgPool,
    exchange: &str,
    category: &str,
    symbol: &str,
    algorithm_id: &str,
    algorithm_version: &str,
    params: &Value,
    fixed_profile_id: Option<i64>,
) -> Result<Option<i64>, DbError> {
    let row = sqlx::query(
        "select open_time from live_setups where exchange_code = $1 and category = $2 \
         and symbol = $3 and algorithm_id = $4 and algorithm_version = $5 \
         and params = $6::jsonb and adaptive_slot_id is null \
         and fixed_profile_id is not distinct from $7 order by open_time desc limit 1",
    )
    .bind(exchange)
    .bind(category)
    .bind(symbol)
    .bind(algorithm_id)
    .bind(algorithm_version)
    .bind(params)
    .bind(fixed_profile_id)
    .fetch_optional(pool)
    .await?;
    match row {
        Some(row) => Ok(Some(
            row.try_get::<DateTime<Utc>, _>("open_time")?.timestamp(),
        )),
        None => Ok(None),
    }
}

pub async fn insert_live_setup(
    pool: &PgPool,
    exchange: &str,
    category: &str,
    symbol: &str,
    setup: &setups_domain::SpikeSetup,
) -> Result<Option<i64>, DbError> {
    let params = serde_json::to_value(&setup.params).unwrap_or(Value::Null);
    let details = setup
        .details
        .as_ref()
        .map(|value| serde_json::to_value(value).unwrap_or(Value::Null));
    let open_time =
        DateTime::<Utc>::from_timestamp(setup.open_time_unix, 0).unwrap_or_else(Utc::now);
    let close_time =
        DateTime::<Utc>::from_timestamp(setup.close_time_unix, 0).unwrap_or_else(Utc::now);
    let mut tx = pool.begin().await?;
    let fixed = crate::continuous::outbox::fixed_recommendation_in(&mut tx, &setup.algorithm_id).await?;
    let row = sqlx::query(
        "insert into live_setups (exchange_code, category, symbol, algorithm_id, algorithm_version, \
         params, open_time, close_time, close_price, details, external_name, fixed_recommendation) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, coalesce((select value->>'externalName' from settings where key='algorithm:'||$4),$11),$12) \
         on conflict (exchange_code, category, symbol, algorithm_id, algorithm_version, open_time) where adaptive_slot_id is null and fixed_profile_id is null \
         and algorithm_id not in ('triangles_bullish','triangles_bearish') \
         do nothing returning id",
    )
    .bind(exchange)
    .bind(category)
    .bind(symbol)
    .bind(&setup.algorithm_id)
    .bind(&setup.algorithm_version)
    .bind(&params)
    .bind(open_time)
    .bind(close_time)
    .bind(&setup.close_price)
    .bind(details)
    .bind(crate::algorithm_name(&setup.algorithm_id))
    .bind(fixed)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    match row {
        Some(row) => Ok(Some(i64::from(row.try_get::<i32, _>("id")?))),
        None => Ok(None),
    }
}

pub struct PreflightCacheEntry {
    pub cache_key: String,
    pub computed_at: DateTime<Utc>,
    pub quality: Option<Value>,
    pub setup_count: i64,
}

pub async fn preflight_cache_metadata(
    pool: &PgPool,
    keys: &[String],
) -> Result<Vec<PreflightCacheEntry>, DbError> {
    let rows = sqlx::query(
        "select cache_key, computed_at, quality, jsonb_array_length(setups) as setup_count \
         from replay_cache where cache_key = any($1)",
    )
    .bind(keys)
    .fetch_all(pool)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(PreflightCacheEntry {
                cache_key: row.try_get("cache_key")?,
                computed_at: row.try_get("computed_at")?,
                quality: row.try_get("quality")?,
                setup_count: i64::from(row.try_get::<i32, _>("setup_count")?),
            })
        })
        .collect()
}

pub async fn live_setups_page(
    pool: &PgPool,
    snapshot_id: i64,
    after: Option<(DateTime<Utc>, i64)>,
    limit: i64,
) -> Result<Vec<LiveSetupRow>, DbError> {
    let query = if after.is_some() {
        "select id, exchange_code, category, symbol, algorithm_id, algorithm_version, open_time, close_time, close_price \
         from live_setups where id <= $1 and (close_time, id) > ($3, $4) \
         order by close_time asc, id asc limit $2"
    } else {
        "select id, exchange_code, category, symbol, algorithm_id, algorithm_version, open_time, close_time, close_price \
         from live_setups where id <= $1 \
         order by close_time asc, id asc limit $2"
    };
    let mut statement = sqlx::query(query)
        .bind(snapshot_id as i32)
        .bind(limit as i32);
    if let Some((close_time, id)) = after {
        statement = statement.bind(close_time).bind(id as i32);
    }
    let rows = statement.fetch_all(pool).await?;
    rows.iter()
        .map(|row| {
            Ok(LiveSetupRow {
                id: i64::from(row.try_get::<i32, _>("id")?),
                exchange_code: row.try_get("exchange_code")?,
                category: row.try_get("category")?,
                symbol: row.try_get("symbol")?,
                algorithm_id: row.try_get("algorithm_id")?,
                algorithm_version: row.try_get("algorithm_version")?,
                open_time: row.try_get("open_time")?,
                close_time: row.try_get("close_time")?,
                close_price: row.try_get("close_price")?,
            })
        })
        .collect()
}
