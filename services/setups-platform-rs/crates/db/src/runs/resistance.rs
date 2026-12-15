//! Native manual replay storage on the existing queue/cache tables. No legacy
//! params/setup conversions. The worker owns one checkpoint in RAM; restart
//! retains the existing explicit failed-running policy, not a fictitious resume.
use crate::{DbError, ReplayRun, admission::*, replay_run_from_row, unix_to_ts};
use serde_json::{Value, json};
use setups_detector::ResistanceShortSetup;
use setups_domain::{
    ResistanceShortParams,
    resistance::{
        RESISTANCE_SHORT_ALGORITHM_ID as ID, RESISTANCE_SHORT_ALGORITHM_VERSION as VERSION,
    },
};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use std::collections::BTreeSet;

pub const MAX_OUTPUT_BYTES: i64 = 16 * 1024 * 1024;

/// Cancellation never decodes native rows as legacy AlgorithmParams.
pub async fn cancel(pool: &PgPool, id: i64) -> Result<(), DbError> {
    let id = i32::try_from(id)
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| DbError::Json("invalid_native_replay_id".into()))?;
    sqlx::query("update replay_runs set status=case when status='queued' then 'cancelled' else 'cancel_requested' end,updated_at=now() where id=$1 and origin='manual' and algorithm_id=$2 and status in ('queued','running','cancel_requested')")
        .bind(id).bind(ID).execute(pool).await?;
    Ok(())
}
const CACHE_LOCK: i64 = 72_423_411;
#[derive(Debug, Clone)]
pub struct Run {
    pub id: i64,
    pub instrument: AdmissionInstrument,
    pub from_unix: i64,
    pub to_unix: i64,
    pub params: ResistanceShortParams,
    pub cache_hit: bool,
}
pub enum Claimed {
    Legacy(ReplayRun),
    Native(Run),
}
impl Run {
    fn decode(row: &PgRow) -> Result<Self, DbError> {
        let params: ResistanceShortParams =
            serde_json::from_value(row.try_get("params")?).map_err(crate::json_error)?;
        params
            .validate()
            .map_err(|_| DbError::Json("invalid native replay params".into()))?;
        if row.try_get::<String, _>("algorithm_version")? != VERSION {
            return Err(DbError::Json("unsupported native replay version".into()));
        }
        Ok(Self {
            id: i64::from(row.try_get::<i32, _>("id")?),
            instrument: AdmissionInstrument {
                exchange: row.try_get("exchange_code")?,
                category: row.try_get("category")?,
                symbol: row.try_get("symbol")?,
            },
            from_unix: row
                .try_get::<chrono::DateTime<chrono::Utc>, _>("from_ts")?
                .timestamp(),
            to_unix: row
                .try_get::<chrono::DateTime<chrono::Utc>, _>("to_ts")?
                .timestamp(),
            params,
            cache_hit: row.try_get("cache_hit")?,
        })
    }
    pub fn cache_key(&self) -> String {
        cache_key(&self.instrument, self.from_unix, self.to_unix, &self.params)
    }
}
pub fn cache_key(
    instrument: &AdmissionInstrument,
    from: i64,
    to: i64,
    params: &ResistanceShortParams,
) -> String {
    // Typed serialization includes every effective nested default and keeps
    // native keys separate from legacy ts-stringified parameter aliases.
    format!(
        "{ID}@{VERSION}/native-v1|{}|{from}-{to}|{}",
        json!([instrument.exchange, instrument.category, instrument.symbol]),
        serde_json::to_value(params).expect("typed native params")
    )
}
pub fn work_minutes(canonical_start: i64, to: i64) -> i64 {
    to.saturating_sub(canonical_start).saturating_add(59) / 60
}

pub(crate) fn reservation_work_minutes(canonical_start: Option<i64>, to: i64) -> i64 {
    let start = canonical_start
        .filter(|start| (0..to).contains(start) && start % 60 == 0)
        .unwrap_or(0);
    work_minutes(start, to).max(0)
}

fn reserve_work_minutes(entries: impl IntoIterator<Item = (Option<i64>, bool)>, to: i64) -> i64 {
    entries
        .into_iter()
        .filter(|(_, cache_hit)| !cache_hit)
        .fold(0_i64, |total, (start, _)| {
            total.saturating_add(reservation_work_minutes(start, to))
        })
}

pub(crate) fn reservation_quality(canonical_start: Option<i64>) -> Value {
    json!({"source":{"canonicalStart":canonical_start}})
}

pub(crate) async fn budget(
    tx: &mut Transaction<'_, Postgres>,
    limits: &ReplayAdmissionLimits,
    jobs: i64,
    work: i64,
    exclude: Option<i64>,
) -> Result<(), QueueError> {
    let pending:i64=sqlx::query_scalar("select (select count(*) from replay_runs where origin='manual' and status in ('queued','running','cancel_requested'))+(select count(*) from study_actualizations where status in ('queued','running'))").fetch_one(&mut **tx).await?;
    if pending.saturating_add(jobs) > limits.max_pending_runs {
        return Err(admission(
            AdmissionResource::QueueJobs,
            limits.max_pending_runs,
            pending.saturating_add(jobs),
        ));
    }
    if work > limits.max_work_minutes {
        return Err(admission(
            AdmissionResource::WorkMinutes,
            limits.max_work_minutes,
            work,
        ));
    }
    let reserved = active_reservation_bytes(&mut **tx, limits, exclude).await?;
    let requested = database_bytes(&mut **tx)
        .await?
        .saturating_add(reserved)
        .saturating_add(work.saturating_mul(limits.estimated_bytes_per_work_minute))
        .saturating_add(jobs.saturating_mul(4096));
    if requested > limits.max_database_bytes {
        return Err(admission(
            AdmissionResource::DatabaseBytes,
            limits.max_database_bytes,
            requested,
        ));
    }
    Ok(())
}
pub async fn reserve(
    pool: &PgPool,
    instruments: &[AdmissionInstrument],
    canonical_starts: &[Option<i64>],
    from: i64,
    to: i64,
    params: &ResistanceShortParams,
    limits: &ReplayAdmissionLimits,
    status: ReserveStatus,
) -> Result<Vec<Run>, QueueError> {
    params
        .validate()
        .map_err(|_| QueueError::Json("invalid native replay params".into()))?;
    if instruments.is_empty()
        || instruments.len() > 1000
        || canonical_starts.len() != instruments.len()
        || from < 0
        || from >= to
        || to > 4_102_444_800
    {
        return Err(QueueError::Json("invalid native replay request".into()));
    }
    let mut seen = BTreeSet::new();
    let mut unique = Vec::new();
    for (index, instrument) in instruments.iter().enumerate() {
        if [
            &instrument.exchange,
            &instrument.category,
            &instrument.symbol,
        ]
        .iter()
        .any(|s| s.is_empty() || s.len() > 128 || s.chars().any(|c| c.is_control() || c == '/'))
        {
            return Err(QueueError::Json("invalid native instrument".into()));
        }
        if seen.insert((
            &instrument.exchange,
            &instrument.category,
            &instrument.symbol,
        )) {
            unique.push((instrument, canonical_starts[index]));
        }
    }
    let keys: Vec<String> = unique
        .iter()
        .map(|(instrument, _)| cache_key(instrument, from, to, params))
        .collect();
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let hits: Vec<String> =
        sqlx::query_scalar("select cache_key from replay_cache where cache_key=any($1)")
            .bind(&keys)
            .fetch_all(&mut *tx)
            .await?;
    let work = reserve_work_minutes(
        unique
            .iter()
            .zip(&keys)
            .map(|((_, start), key)| (*start, hits.contains(key))),
        to,
    );
    budget(&mut tx, limits, unique.len() as i64, work, None).await?;
    let batch: Option<i32> = if unique.len() > 1 {
        Some(sqlx::query_scalar("insert into replay_batches(exchange_code,category,algorithm_id,algorithm_version,params,from_ts,to_ts,instrument_count) values($1,$2,$3,$4,$5,$6,$7,$8) returning id")
            .bind(&unique[0].0.exchange).bind(&unique[0].0.category).bind(ID).bind(VERSION).bind(json!(params)).bind(unix_to_ts(from)).bind(unix_to_ts(to)).bind(unique.len() as i32).fetch_one(&mut *tx).await?)
    } else {
        None
    };
    let mut runs = Vec::with_capacity(unique.len());
    for ((instrument, canonical_start), key) in unique.into_iter().zip(keys) {
        let cache_hit = hits.contains(&key);
        let quality = (!cache_hit).then(|| reservation_quality(canonical_start));
        let row=sqlx::query("insert into replay_runs(exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status,cache_hit,batch_id,quality) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) returning *")
            .bind(&instrument.exchange).bind(&instrument.category).bind(&instrument.symbol).bind(unix_to_ts(from)).bind(unix_to_ts(to)).bind(ID).bind(VERSION).bind(json!(params)).bind(status.as_str()).bind(cache_hit).bind(batch).bind(quality).fetch_one(&mut *tx).await?;
        runs.push(Run::decode(&row)?);
    }
    tx.commit().await?;
    Ok(runs)
}

pub async fn admit_captured_miss(
    pool: &PgPool,
    run: &Run,
    canonical_start: i64,
    limits: &ReplayAdmissionLimits,
) -> Result<(), QueueError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let status: String =
        sqlx::query_scalar("select status from replay_runs where id=$1 for update")
            .bind(run.id as i32)
            .fetch_one(&mut *tx)
            .await?;
    if status != "running" {
        return Ok(());
    }
    budget(
        &mut tx,
        limits,
        0,
        reservation_work_minutes(Some(canonical_start), run.to_unix),
        Some(run.id),
    )
    .await?;
    sqlx::query(
        "update replay_runs set cache_hit=false,quality=coalesce(quality,'{}'::jsonb)||$2,updated_at=now() where id=$1 and status='running'",
    )
    .bind(run.id as i32)
    .bind(reservation_quality(Some(canonical_start)))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Same lock, FIFO, SKIP LOCKED and capacity accounting as legacy replay. The
/// dispatch boundary decodes native rows before any legacy AlgorithmParams.
pub async fn claim(pool: &PgPool, capacity: i64) -> Result<Option<Claimed>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let active:i64=sqlx::query_scalar("select (select count(*) from replay_runs where origin='manual' and status in ('running','cancel_requested'))+(select count(*) from study_actualizations where status='running')").fetch_one(&mut *tx).await?;
    if active >= capacity {
        return Ok(None);
    }
    let row=sqlx::query("select * from replay_runs where origin='manual' and status='queued' order by id for update skip locked limit 1").fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let native = row.try_get::<String, _>("algorithm_id")? == ID;
    let decoded = if native {
        Run::decode(&row).map(Claimed::Native)
    } else {
        replay_run_from_row(&row).map(Claimed::Legacy)
    };
    let id: i32 = row.try_get("id")?;
    if let Err(error) = decoded {
        if native {
            sqlx::query("update replay_runs set status='failed',error='invalid_native_replay_record',updated_at=now() where id=$1").bind(id).execute(&mut *tx).await?;
            tx.commit().await?;
        }
        return Err(error);
    }
    sqlx::query("update replay_runs set status='running',updated_at=now() where id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(decoded?))
}
pub async fn save_page(
    pool: &PgPool,
    run: &Run,
    setups: &[ResistanceShortSetup],
    quality: &Value,
    warmup: i64,
    processed: i64,
    intervals: &[(i64, i64, String)],
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    let status: String =
        sqlx::query_scalar("select status from replay_runs where id=$1 for update")
            .bind(run.id as i32)
            .fetch_one(&mut *tx)
            .await?;
    if status != "running" {
        return Ok(false);
    }
    let output = json!(setups);
    let updated=sqlx::query("update replay_runs set setups=coalesce(setups,'[]'::jsonb)||$2::jsonb,quality=$3,quality_source_run_id=id,warmup_minutes=$4,processed_minutes=$5,updated_at=now() where id=$1 and octet_length((coalesce(setups,'[]'::jsonb)||$2::jsonb)::text)<=$6")
        .bind(run.id as i32).bind(output).bind(quality).bind(warmup).bind(processed).bind(MAX_OUTPUT_BYTES).execute(&mut *tx).await?;
    if updated.rows_affected() != 1 {
        return Err(DbError::Json("native_replay_output_limit".into()));
    }
    for (from, to, reason) in intervals {
        sqlx::query("insert into replay_quality_intervals(run_id,from_unix,to_unix,reason) values($1,$2,$3,$4)").bind(run.id as i32).bind(from).bind(to).bind(reason).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(true)
}
pub async fn publish(pool: &PgPool, run: &Run, generation: &str) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    let status: String =
        sqlx::query_scalar("select status from replay_runs where id=$1 for update")
            .bind(run.id as i32)
            .fetch_one(&mut *tx)
            .await?;
    if status != "running" {
        return Ok(false);
    }
    sqlx::query("update replay_runs set status='done',quality_computed_at=now(),updated_at=now() where id=$1").bind(run.id as i32).execute(&mut *tx).await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(CACHE_LOCK)
        .execute(&mut *tx)
        .await?;
    let current: Option<Value> =
        sqlx::query_scalar("select value from settings where key='replay-cache-generation'")
            .fetch_optional(&mut *tx)
            .await?;
    if current
        .as_ref()
        .and_then(|v| v["generation"].as_str())
        .unwrap_or("initial")
        == generation
    {
        sqlx::query("savepoint native_cache_publish")
            .execute(&mut *tx)
            .await?;
        let cached=sqlx::query("insert into replay_cache(cache_key,exchange_code,category,symbol,algorithm_id,algorithm_version,params,from_ts,to_ts,setups,warmup_minutes,processed_minutes,quality,quality_source_run_id,computed_at) select $2,exchange_code,category,symbol,algorithm_id,algorithm_version,params,from_ts,to_ts,coalesce(setups,'[]'),coalesce(warmup_minutes,0),coalesce(processed_minutes,0),quality,id,now() from replay_runs where id=$1 on conflict(cache_key) do update set setups=excluded.setups,warmup_minutes=excluded.warmup_minutes,processed_minutes=excluded.processed_minutes,quality=excluded.quality,quality_source_run_id=excluded.quality_source_run_id,computed_at=excluded.computed_at")
            .bind(run.id as i32).bind(run.cache_key()).execute(&mut *tx).await;
        if cached.is_err() {
            sqlx::query("rollback to savepoint native_cache_publish")
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "update replay_runs set error='native_cache_publication_failed' where id=$1",
            )
            .bind(run.id as i32)
            .execute(&mut *tx)
            .await?;
        }
    }
    tx.commit().await?;
    Ok(true)
}
