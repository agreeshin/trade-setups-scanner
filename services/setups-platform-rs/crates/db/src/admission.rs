use crate::{CacheQuery, DbError, ReplayRun, canonical_cache_key, replay_run_from_row, unix_to_ts};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use setups_domain::{AlgorithmParams, SPIKE_ALGORITHM_ID, SPIKE_DROP_ALGORITHM_ID, parameter_metadata::AlgorithmIdentity};
use setups_domain::triangles::{DirectionalTrianglesParams, VersionedTrianglesParams, directional_identity};
use sqlx::postgres::{PgPool, PgRow};
use sqlx::{PgConnection, Row};
use std::collections::HashSet;
use std::fmt;

pub(crate) const QUEUE_LOCK_KEY: i64 = 72_423_412;
const PENDING: [&str; 3] = ["queued", "running", "cancel_requested"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayAdmissionLimits {
    pub max_pending_runs: i64,
    pub max_work_minutes: i64,
    pub max_database_bytes: i64,
    pub estimated_bytes_per_work_minute: i64,
}

impl Default for ReplayAdmissionLimits {
    fn default() -> Self {
        ReplayAdmissionLimits {
            max_pending_runs: 10_000,
            max_work_minutes: 5_270_400_000,
            max_database_bytes: 50 * 1024 * 1024 * 1024,
            estimated_bytes_per_work_minute: 128,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionResource {
    QueueJobs,
    WorkMinutes,
    DatabaseBytes,
}

impl AdmissionResource {
    pub fn as_str(self) -> &'static str {
        match self {
            AdmissionResource::QueueJobs => "queue_jobs",
            AdmissionResource::WorkMinutes => "work_minutes",
            AdmissionResource::DatabaseBytes => "database_bytes",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayAdmissionError {
    pub resource: AdmissionResource,
    pub limit: i64,
    pub requested: i64,
}

impl fmt::Display for ReplayAdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "replay {} limit exceeded: requested {}, limit {}",
            self.resource.as_str(),
            self.requested,
            self.limit
        )
    }
}

impl std::error::Error for ReplayAdmissionError {}

#[derive(Debug)]
pub enum QueueError {
    Db(DbError),
    Admission(ReplayAdmissionError),
    Json(String),
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueueError::Db(error) => write!(f, "{error}"),
            QueueError::Admission(error) => write!(f, "{error}"),
            QueueError::Json(message) => write!(f, "json error: {message}"),
        }
    }
}

impl std::error::Error for QueueError {}

impl From<DbError> for QueueError {
    fn from(error: DbError) -> Self {
        QueueError::Db(error)
    }
}

impl From<sqlx::Error> for QueueError {
    fn from(error: sqlx::Error) -> Self {
        QueueError::Db(DbError::Sqlx(error))
    }
}

impl From<serde_json::Error> for QueueError {
    fn from(error: serde_json::Error) -> Self {
        QueueError::Json(error.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionInstrument {
    pub exchange: String,
    pub category: String,
    pub symbol: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReplayAdmissionInput {
    pub identity: AlgorithmIdentity,
    pub instruments: Vec<AdmissionInstrument>,
    pub from_unix: i64,
    pub to_unix: i64,
    pub params: AlgorithmParams,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveStatus {
    Queued,
    Running,
}

impl ReserveStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ReserveStatus::Queued => "queued",
            ReserveStatus::Running => "running",
        }
    }
}

pub fn replay_work_minutes(from_unix: i64, to_unix: i64, params: &AlgorithmParams) -> i64 {
    replay_work_minutes_with_baseline(from_unix, to_unix, params.baseline_long_days())
}

fn replay_work_minutes_with_baseline(from_unix: i64, to_unix: i64, baseline_long_days: u32) -> i64 {
    (to_unix - from_unix + 59) / 60 + i64::from(baseline_long_days) * 24 * 60
}

fn supported_directional_replay(id: &str, version: &str) -> bool {
    directional_identity::<true>(id, version).is_some() || directional_identity::<false>(id, version).is_some()
}

fn saved_replay_work_minutes(
    algorithm_id: &str,
    algorithm_version: &str,
    from_unix: i64,
    to_unix: i64,
    params: &serde_json::Value,
) -> Result<i64, QueueError> {
    fn canonical<const B: bool>(id: &str, version: &str, params: &serde_json::Value) -> bool {
        VersionedTrianglesParams::<B>::decode(id, version, params.clone())
            .and_then(serde_json::to_value).is_ok_and(|value| value == *params)
    }
    let long = DirectionalTrianglesParams::<true>::IDENTITY;
    let short = DirectionalTrianglesParams::<false>::IDENTITY;
    if algorithm_id == long.algorithm_id || algorithm_id == short.algorithm_id {
        let valid = if algorithm_id == long.algorithm_id {
            canonical::<true>(algorithm_id, algorithm_version, params)
        } else {
            canonical::<false>(algorithm_id, algorithm_version, params)
        };
        if from_unix < 0 || from_unix >= to_unix || from_unix % 60 != 0 || to_unix % 60 != 0
            || !valid
        {
            return Err(QueueError::Json("invalid_directional_replay_binding".into()));
        }
        // Before market I/O the first saved candle is unknown. Reserve the prefix once, across all TFs.
        return Ok(crate::runs::resistance::reservation_work_minutes(None, to_unix));
    }
    #[cfg(any(test, feature = "replay-test-support"))]
    {
        if let Some(module) = setups_detector::replay_test_support::replay_module(algorithm_id, algorithm_version) {
            let warmup = (module.warmup_minutes)(params).map_err(|error| QueueError::Json(error.into()))?;
            return Ok((to_unix - from_unix + 59) / 60 + warmup);
        }
    }
    // Keep persisted estimator versions independent of the current detector versions.
    if (algorithm_id, algorithm_version) == (SPIKE_ALGORITHM_ID, "1.0.0") {
        // This writer predates the gap settings required by AlgorithmParams.
        let baseline = params.get("baselineLongDays")
            .and_then(serde_json::Value::as_u64)
            .and_then(|days| u32::try_from(days).ok())
            .ok_or_else(|| QueueError::Json("invalid_historical_spike_baseline_long_days".into()))?;
        return Ok(replay_work_minutes_with_baseline(from_unix, to_unix, baseline));
    }
    if !matches!(
        (algorithm_id, algorithm_version),
        (SPIKE_ALGORITHM_ID, "1.1.0" | "1.1.1") | (SPIKE_DROP_ALGORITHM_ID, "1.1.1")
    ) {
        return Err(QueueError::Json("unsupported_replay_reservation_estimator".into()));
    }
    let params = AlgorithmParams::deserialize(params)?;
    if params.algorithm_id() != algorithm_id {
        return Err(QueueError::Json("replay_algorithm_identity_mismatch".into()));
    }
    Ok(replay_work_minutes(from_unix, to_unix, &params))
}

pub(crate) fn admission(resource: AdmissionResource, limit: i64, requested: i64) -> QueueError {
    QueueError::Admission(ReplayAdmissionError {
        resource,
        limit,
        requested,
    })
}

fn work_minutes_of(row: &PgRow) -> Result<i64, QueueError> {
    let from = row.try_get::<DateTime<Utc>, _>("from_ts")?.timestamp();
    let to = row.try_get::<DateTime<Utc>, _>("to_ts")?.timestamp();
    let algorithm: String = row.try_get("algorithm_id")?;
    if algorithm == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
        let quality: Option<serde_json::Value> = row.try_get("quality")?;
        let start = quality
            .as_ref()
            .and_then(|q| q["source"]["canonicalStart"].as_i64());
        return Ok(crate::runs::resistance::reservation_work_minutes(start, to));
    }
    let params: serde_json::Value = row.try_get("params")?;
    let version: String = row.try_get("algorithm_version")?;
    let conservative = saved_replay_work_minutes(&algorithm, &version, from, to, &params)?;
    if algorithm == DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id
        || algorithm == DirectionalTrianglesParams::<false>::IDENTITY.algorithm_id
    {
        let quality: Option<serde_json::Value> = row.try_get("quality")?;
        let start = quality.and_then(|q| q["source"]["canonicalStart"].as_i64());
        return Ok(crate::runs::resistance::reservation_work_minutes(start, to));
    }
    Ok(conservative)
}

#[derive(Clone, Copy)]
pub enum DirectionalInput {
    Cached,
    Ready(i64),
    Empty,
}

/// None means a prospective hit vanished: release both locks before resolving the market.
pub async fn reserve_directional_replay(
    pool: &PgPool, identity: AlgorithmIdentity, instruments: &[AdmissionInstrument],
    (from, to): (i64, i64), params: &serde_json::Value, starts: &[DirectionalInput],
    limits: &ReplayAdmissionLimits,
) -> Result<Option<Vec<ReplayRun>>, QueueError> {
    use crate::runs::resistance::{budget, reservation_quality, reservation_work_minutes};
    let first = instruments.first().ok_or_else(|| QueueError::Json("invalid_directional_confirmation".into()))?;
    let mut seen = HashSet::new();
    if !supported_directional_replay(identity.algorithm_id, identity.version)
        || instruments.len() > 1000 || starts.len() != instruments.len()
        || instruments.iter().any(|i| i.exchange != first.exchange || i.category != first.category
            || !seen.insert(&i.symbol) || [&i.exchange,&i.category,&i.symbol].iter().any(|s|
                s.trim().is_empty() || s.len()>128 || s.chars().any(|c| c.is_control() || c=='/')))
        || starts.iter().any(|&s| matches!(s, DirectionalInput::Ready(t) if t < 0 || t >= to || t % 60 != 0))
    { return Err(QueueError::Json("invalid_directional_replay_binding".into())); }
    let AlgorithmIdentity { algorithm_id, version } = identity;
    saved_replay_work_minutes(algorithm_id, version, from, to, params)?;
    let keys: Vec<_> = instruments.iter().map(|i| crate::module_replay_cache_key((algorithm_id, version),
        (&i.exchange, &i.category, &i.symbol), (from, to), params.clone())).collect();
    let symbols: Vec<_> = instruments.iter().map(|i| i.symbol.as_str()).collect();
    let mut tx = begin_replay_readmission(pool).await?;
    sqlx::query("select pg_advisory_xact_lock($1)").bind(crate::runs::CACHE_LOCK_KEY).execute(&mut *tx).await?;
    let hits: HashSet<String> = sqlx::query_scalar("select c.symbol from replay_cache c
        join unnest($1::text[], $4::text[]) k(key,symbol) on c.cache_key=k.key and c.symbol=k.symbol
        where c.exchange_code=$2 and c.category=$3 and c.algorithm_id=$5 and c.algorithm_version=$6
        and c.params=$7 and c.from_ts=$8 and c.to_ts=$9")
        .bind(&keys).bind(&first.exchange).bind(&first.category).bind(&symbols)
        .bind(algorithm_id).bind(version).bind(params).bind(unix_to_ts(from)).bind(unix_to_ts(to))
        .fetch_all(&mut *tx).await?.into_iter().collect();
    let mut work = 0i64;
    for (i, &start) in instruments.iter().zip(starts) {
        if hits.contains(&i.symbol) { continue; }
        match start {
            DirectionalInput::Cached => {
                tx.rollback().await?;
                return Ok(None);
            }
            DirectionalInput::Ready(t) => work = work.saturating_add(reservation_work_minutes(Some(t), to)),
            DirectionalInput::Empty => (),
        }
    }
    if hits.is_empty() && starts.iter().all(|s| matches!(s, DirectionalInput::Empty)) {
        return Err(QueueError::Json("no_usable_data".into()));
    }
    budget(&mut tx, limits, instruments.len() as i64, work, None).await?;
    let batch: Option<i32> = if instruments.len() > 1 {
        Some(sqlx::query_scalar("insert into replay_batches(exchange_code,category,algorithm_id,algorithm_version,
            params,from_ts,to_ts,instrument_count) values($1,$2,$3,$4,$5,$6,$7,$8) returning id")
            .bind(&first.exchange).bind(&first.category).bind(algorithm_id).bind(version).bind(params)
            .bind(unix_to_ts(from)).bind(unix_to_ts(to)).bind(instruments.len() as i32).fetch_one(&mut *tx).await?)
    } else { None };
    let mut runs = Vec::with_capacity(instruments.len());
    for (i, &start) in instruments.iter().zip(starts) {
        let hit = hits.contains(&i.symbol);
        // Empty inputs are terminal evidence for this batch, never reusable cache entries.
        let empty = !hit && matches!(start, DirectionalInput::Empty);
        let quality = match start {
            DirectionalInput::Empty if !hit => Some(serde_json::json!({
                "kind":"triangles/replay-v1", "status":"no_usable_data", "complete":true,
                "source":{"canonicalStart":null}, "evaluatedMinutes":0, "unavailableMinutes":(to-from)/60
            })),
            DirectionalInput::Ready(t) if !hit => Some(reservation_quality(Some(t))),
            _ => None,
        };
        let row = sqlx::query("insert into replay_runs
            (exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status,cache_hit,quality,batch_id,quality_computed_at,setups)
            values ($1,$2,$3,$4,$5,$6,$7,$8,case when $12 then 'done' else 'queued' end,$9,$10,$11,
                case when $12 then now() end,case when $12 then '[]'::jsonb end) returning *")
            .bind(&i.exchange).bind(&i.category).bind(&i.symbol)
            .bind(unix_to_ts(from)).bind(unix_to_ts(to)).bind(algorithm_id).bind(version).bind(params)
            .bind(hit).bind(quality).bind(batch).bind(empty).fetch_one(&mut *tx).await?;
        runs.push(replay_run_from_row(&row)?);
    }
    tx.commit().await?;
    Ok(Some(runs))
}

pub(crate) async fn active_reservation_bytes(
    tx: &mut PgConnection,
    limits: &ReplayAdmissionLimits,
    exclude_run_id: Option<i64>,
) -> Result<i64, QueueError> {
    let rows = sqlx::query(
        "select from_ts, to_ts, params,algorithm_id,algorithm_version,quality from replay_runs \
         where origin='manual' and status = any($1) and cache_hit = false and ($2::int4 is null or id <> $2)",
    )
    .bind(PENDING.as_slice())
    .bind(exclude_run_id.map(|id| id as i32))
    .fetch_all(&mut *tx)
    .await?;
    let mut total: i64 = 0;
    for row in rows {
        total = total.saturating_add(work_minutes_of(&row)?
            .saturating_mul(limits.estimated_bytes_per_work_minute).saturating_add(4096));
    }
    let continuous:i64=sqlx::query_scalar("select coalesce(sum(g.reserved_bytes),0)::bigint + coalesce(sum(greatest(coalesce(a.reserved_bytes,0)-coalesce(a.snapshot_bytes,0)-coalesce(octet_length(a.checkpoint),0),0)),0)::bigint from continuous_generations g left join continuous_runtime_artifacts a on a.generation_id=g.id where g.status='running'").fetch_one(&mut *tx).await?;
    let actual:i64=sqlx::query_scalar("select coalesce(sum(reserved_bytes),0)::bigint from study_actualizations where status in ('queued','running')").fetch_one(&mut *tx).await?;
    let manual:i64=sqlx::query_scalar("select coalesce(sum(greatest(reserved_bytes-snapshot_bytes-coalesce(octet_length(checkpoint),0),0)),0)::bigint from manual_runtime_artifacts").fetch_one(&mut *tx).await?;
    total = total.saturating_add(continuous).saturating_add(actual).saturating_add(manual);
    Ok(total)
}

pub(crate) async fn database_bytes(tx: &mut PgConnection) -> Result<i64, QueueError> {
    let row = sqlx::query("select pg_database_size(current_database())::bigint as bytes")
        .fetch_one(tx)
        .await?;
    Ok(row.try_get("bytes")?)
}

pub async fn reserve_replay_runs(
    pool: &PgPool,
    input: &ReplayAdmissionInput,
    limits: &ReplayAdmissionLimits,
    initial_status: ReserveStatus,
) -> Result<Vec<ReplayRun>, QueueError> {
    let AlgorithmIdentity { algorithm_id, version: algorithm_version } = input.identity;
    if algorithm_id != input.params.algorithm_id()
        || algorithm_version != input.params.algorithm_version()
    {
        return Err(QueueError::Json("replay_algorithm_identity_mismatch".into()));
    }
    let params = serde_json::to_value(&input.params)?;
    reserve_saved_replay_runs(
        pool, input.identity, &input.instruments, (input.from_unix, input.to_unix), &params,
        |instrument| canonical_cache_key(&CacheQuery {
            exchange_code: instrument.exchange.clone(),
            category: instrument.category.clone(),
            symbol: instrument.symbol.clone(),
            algorithm_id: algorithm_id.into(),
            algorithm_version: algorithm_version.into(),
            params: input.params.clone(),
            from_unix: input.from_unix,
            to_unix: input.to_unix,
        }),
        limits, initial_status,
    ).await
}

#[cfg(feature = "replay-test-support")]
pub async fn reserve_module_replay_runs(
    pool: &PgPool,
    module: &setups_detector::replay_test_support::ReplayModule,
    instruments: &[AdmissionInstrument],
    range: (i64, i64),
    params: &serde_json::Value,
    limits: &ReplayAdmissionLimits,
) -> Result<Vec<ReplayRun>, QueueError> {
    let identity = module.identity;
    reserve_saved_replay_runs(pool, identity, instruments, range, params, |instrument| {
        crate::module_replay_cache_key(
            (identity.algorithm_id, identity.version), (&instrument.exchange, &instrument.category, &instrument.symbol),
            range, params.clone(),
        )
    }, limits, ReserveStatus::Queued).await
}

async fn reserve_saved_replay_runs(
    pool: &PgPool,
    identity: AlgorithmIdentity,
    instruments: &[AdmissionInstrument],
    (from_unix, to_unix): (i64, i64),
    params: &serde_json::Value,
    cache_key: impl FnMut(&AdmissionInstrument) -> String,
    limits: &ReplayAdmissionLimits,
    initial_status: ReserveStatus,
) -> Result<Vec<ReplayRun>, QueueError> {
    let AlgorithmIdentity { algorithm_id, version: algorithm_version } = identity;
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let count_row = sqlx::query(
        "select ((select count(*) from replay_runs where origin='manual' and status = any($1))+(select count(*) from study_actualizations where status in ('queued','running')))::bigint as n",
    )
    .bind(PENDING.as_slice())
    .fetch_one(&mut *tx)
    .await?;
    let pending_count: i64 = count_row.try_get("n")?;
    let requested_runs = pending_count + instruments.len() as i64;
    if requested_runs > limits.max_pending_runs {
        return Err(admission(
            AdmissionResource::QueueJobs,
            limits.max_pending_runs,
            requested_runs,
        ));
    }
    let cache_keys: Vec<String> = instruments.iter().map(cache_key).collect();
    let cached_rows = sqlx::query("select cache_key from replay_cache where cache_key = any($1)")
        .bind(&cache_keys)
        .fetch_all(&mut *tx)
        .await?;
    let cached: HashSet<String> = cached_rows
        .iter()
        .map(|row| row.try_get::<String, _>("cache_key"))
        .collect::<Result<HashSet<_>, _>>()?;
    let missing_runs = cache_keys
        .iter()
        .filter(|key| !cached.contains(*key))
        .count() as i64;
    let work_minutes = saved_replay_work_minutes(algorithm_id, algorithm_version, from_unix, to_unix, params)? * missing_runs;
    if work_minutes > limits.max_work_minutes {
        return Err(admission(
            AdmissionResource::WorkMinutes,
            limits.max_work_minutes,
            work_minutes,
        ));
    }
    let database_bytes_now = database_bytes(&mut tx).await?;
    let reserved_bytes = active_reservation_bytes(&mut tx, limits, None).await?;
    let estimated_bytes =
        work_minutes * limits.estimated_bytes_per_work_minute + missing_runs * 4096;
    let requested_bytes = database_bytes_now
        .saturating_add(reserved_bytes)
        .saturating_add(estimated_bytes);
    if requested_bytes > limits.max_database_bytes {
        return Err(admission(
            AdmissionResource::DatabaseBytes,
            limits.max_database_bytes,
            requested_bytes,
        ));
    }
    let batch_id: Option<i32> = if instruments.len() > 1 {
        let first = &instruments[0];
        let row = sqlx::query(
            "insert into replay_batches \
             (exchange_code, category, algorithm_id, algorithm_version, params, from_ts, to_ts, instrument_count) \
             values ($1, $2, $3, $4, $5, $6, $7, $8) returning id",
        )
        .bind(&first.exchange)
        .bind(&first.category)
        .bind(algorithm_id)
        .bind(algorithm_version)
        .bind(params)
        .bind(unix_to_ts(from_unix))
        .bind(unix_to_ts(to_unix))
        .bind(instruments.len() as i32)
        .fetch_one(&mut *tx)
        .await?;
        Some(row.try_get("id")?)
    } else {
        None
    };
    let mut runs = Vec::with_capacity(instruments.len());
    for (instrument, key) in instruments.iter().zip(&cache_keys) {
        let row = sqlx::query(
            "insert into replay_runs \
             (exchange_code, category, symbol, from_ts, to_ts, algorithm_id, algorithm_version, params, status, cache_hit, batch_id) \
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) \
             returning id, batch_id, exchange_code, category, symbol, from_ts, to_ts, algorithm_id, algorithm_version, params, status, cache_hit",
        )
        .bind(&instrument.exchange)
        .bind(&instrument.category)
        .bind(&instrument.symbol)
        .bind(unix_to_ts(from_unix))
        .bind(unix_to_ts(to_unix))
        .bind(algorithm_id)
        .bind(algorithm_version)
        .bind(params)
        .bind(initial_status.as_str())
        .bind(cached.contains(key))
        .bind(batch_id)
        .fetch_one(&mut *tx)
        .await?;
        runs.push(replay_run_from_row(&row)?);
    }
    tx.commit().await?;
    Ok(runs)
}

pub async fn enqueue_replay_runs(
    pool: &PgPool,
    input: &ReplayAdmissionInput,
    limits: &ReplayAdmissionLimits,
) -> Result<Vec<ReplayRun>, QueueError> {
    reserve_replay_runs(pool, input, limits, ReserveStatus::Queued).await
}

pub async fn begin_replay_readmission(pool: &PgPool) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

pub async fn admit_replay_cache_miss(
    pool: &PgPool,
    run: &ReplayRun,
    limits: &ReplayAdmissionLimits,
) -> Result<(), QueueError> {
    let mut tx = begin_replay_readmission(pool).await?;
    let row = sqlx::query("select cache_hit, status from replay_runs where id = $1 for update")
        .bind(run.id as i32)
        .fetch_one(&mut *tx)
        .await?;
    let cache_hit: bool = row.try_get("cache_hit")?;
    let status: String = row.try_get("status")?;
    if !cache_hit || !PENDING.contains(&status.as_str()) {
        tx.commit().await?;
        return Ok(());
    }
    admit_locked_replay_miss(&mut tx, run, limits).await?;
    tx.commit().await?;
    Ok(())
}

/// Caller holds the queue lock and has checked the claimed row under FOR UPDATE.
pub async fn admit_locked_replay_miss(
    tx: &mut PgConnection, run: &ReplayRun, limits: &ReplayAdmissionLimits,
) -> Result<(), QueueError> {
    let work_minutes = saved_replay_work_minutes(
        &run.algorithm_id, &run.algorithm_version, run.from_ts.timestamp(), run.to_ts.timestamp(), &run.params,
    )?;
    if work_minutes > limits.max_work_minutes {
        return Err(admission(
            AdmissionResource::WorkMinutes,
            limits.max_work_minutes,
            work_minutes,
        ));
    }
    let database_bytes_now = database_bytes(tx).await?;
    let reserved_bytes = active_reservation_bytes(tx, limits, Some(run.id)).await?;
    let estimated_bytes = work_minutes.saturating_mul(limits.estimated_bytes_per_work_minute).saturating_add(4096);
    let requested_bytes = database_bytes_now
        .saturating_add(reserved_bytes)
        .saturating_add(estimated_bytes);
    if requested_bytes > limits.max_database_bytes {
        return Err(admission(
            AdmissionResource::DatabaseBytes,
            limits.max_database_bytes,
            requested_bytes,
        ));
    }
    sqlx::query("update replay_runs set cache_hit = false, updated_at = now() where id = $1")
        .bind(run.id as i32)
        .execute(tx)
        .await?;
    Ok(())
}

pub async fn cancel_replay_run(
    pool: &PgPool,
    run_id: i64,
) -> Result<Option<ReplayRun>, QueueError> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        "select id, batch_id, exchange_code, category, symbol, from_ts, to_ts, algorithm_id, algorithm_version, params, status, cache_hit, origin \
         from replay_runs where id = $1 for update",
    )
    .bind(run_id as i32)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.commit().await?;
        return Ok(None);
    };
    let run = replay_run_from_row(&row)?;
    if row.try_get::<String, _>("origin")? == "continuous" {
        return Ok(Some(run));
    }
    if !PENDING.contains(&run.status.as_str()) {
        tx.commit().await?;
        return Ok(Some(run));
    }
    let new_status = if run.status == "queued" {
        "cancelled"
    } else {
        "cancel_requested"
    };
    if new_status == "cancelled"
        && supported_directional_replay(&run.algorithm_id, &run.algorithm_version)
    {
        let empty = setups_detector::quality::ReplayQualityTracker::new(run.from_ts.timestamp(), run.to_ts.timestamp(), 0);
        sqlx::query("update replay_runs set quality=$2,quality_source_run_id=id,processed_minutes=0,warmup_minutes=0
            where id=$1 and origin='manual' and status='queued'")
            .bind(run.id as i32).bind(serde_json::to_value(empty.quality())?).execute(&mut *tx).await?;
    }
    let updated = sqlx::query(
        "update replay_runs set status = $2, updated_at = now() where id = $1 \
         returning id, batch_id, exchange_code, category, symbol, from_ts, to_ts, algorithm_id, algorithm_version, params, status, cache_hit",
    )
    .bind(run_id as i32)
    .bind(new_status)
    .fetch_one(&mut *tx)
    .await?;
    let updated = replay_run_from_row(&updated)?;
    tx.commit().await?;
    Ok(Some(updated))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeOutcome {
    Purged {
        runs_deleted: u64,
        batches_deleted: u64,
        cache_deleted: u64,
        quality_intervals_deleted: u64,
    },
    Active {
        active: i64,
        queued_cancelled: u64,
        running_cancel_requested: u64,
    },
}

pub async fn purge_replay_runs(pool: &PgPool) -> Result<PurgeOutcome, QueueError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let count_row = sqlx::query(
        "select count(*)::bigint as n from replay_runs where origin='manual' and status = any($1)",
    )
    .bind(["running", "cancel_requested"].as_slice())
    .fetch_one(&mut *tx)
    .await?;
    let active: i64 = count_row.try_get("n")?;
    if active > 0 {
        let queued = sqlx::query(
            "update replay_runs set status = 'cancelled', updated_at = now() where origin='manual' and status = 'queued'",
        )
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let running = sqlx::query(
            "update replay_runs set status = 'cancel_requested', updated_at = now() where origin='manual' and status = 'running'",
        )
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        return Ok(PurgeOutcome::Active {
            active,
            queued_cancelled: queued,
            running_cancel_requested: running,
        });
    }
    let quality_intervals_deleted = sqlx::query("delete from replay_quality_intervals where run_id in (select id from replay_runs where origin='manual')")
        .execute(&mut *tx)
        .await?
        .rows_affected();
    let cache_deleted = sqlx::query("delete from replay_cache")
        .execute(&mut *tx)
        .await?
        .rows_affected();
    let runs_deleted = sqlx::query("delete from replay_runs where origin='manual'")
        .execute(&mut *tx)
        .await?
        .rows_affected();
    let batches_deleted = sqlx::query("delete from replay_batches where origin='manual'")
        .execute(&mut *tx)
        .await?
        .rows_affected();
    tx.commit().await?;
    Ok(PurgeOutcome::Purged {
        runs_deleted,
        batches_deleted,
        cache_deleted,
        quality_intervals_deleted,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteRunOutcome {
    Deleted { quality_intervals_deleted: u64 },
    Active,
    Referenced,
}

pub async fn delete_replay_run(
    pool: &PgPool,
    run_id: i64,
) -> Result<Option<DeleteRunOutcome>, QueueError> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(QUEUE_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let row = sqlx::query("select status,continuous_generation_id,origin from replay_runs where id = $1")
        .bind(run_id as i32)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(row) = row else {
        tx.commit().await?;
        return Ok(None);
    };
    let status: String = row.try_get("status")?;
    if row.try_get::<String,_>("origin")? == "study_actual" || row
        .try_get::<Option<i64>, _>("continuous_generation_id")?
        .is_some()
    {
        return Ok(Some(DeleteRunOutcome::Referenced));
    }
    if PENDING.contains(&status.as_str()) {
        tx.commit().await?;
        return Ok(Some(DeleteRunOutcome::Active));
    }
    let quality_intervals_deleted =
        sqlx::query("delete from replay_quality_intervals where run_id = $1")
            .bind(run_id as i32)
            .execute(&mut *tx)
            .await?
            .rows_affected();
    sqlx::query("delete from replay_runs where id = $1")
        .bind(run_id as i32)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(DeleteRunOutcome::Deleted {
        quality_intervals_deleted,
    }))
}

pub async fn interrupt_queued_runs(pool: &PgPool) -> Result<u64, QueueError> {
    let result = sqlx::query(
        "update replay_runs set status = 'cancelled', updated_at = now() where origin='manual' and status = 'queued'",
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a fresh disposable replay_module_*_test database on a local socket"]
    async fn module_json_survives_reservation_and_cache_lookup() {
        let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
            .unwrap().parse().unwrap();
        assert!(options.get_socket().is_some());
        assert!(options.get_database().is_some_and(|name| {
            name.starts_with("replay_module_") && name.ends_with("_test")
        }));
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(1)
            .connect_with(options).await.unwrap();
        let baseline = include_str!("../migrations/0010_baseline.sql").lines()
            .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout")
                && !line.contains("set_config('search_path'"))
            .collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&baseline).execute(&pool).await.unwrap();
        sqlx::raw_sql("create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null); insert into kysely_migration values('0009_legacy','fixture')")
            .execute(&pool).await.unwrap();
        crate::migrate::ensure_migrations(&pool).await.unwrap();

        use setups_detector::replay_test_support::FIXTURE;
        let identity = FIXTURE.identity;
        let instruments = [AdmissionInstrument { exchange: "bybit".into(), category: "linear".into(), symbol: "TEST".into() }];
        let params = (FIXTURE.defaults)();
        assert!(AlgorithmParams::deserialize(&params).is_err());
        let range = (60, 121);
        let key = |inst: &AdmissionInstrument| crate::module_replay_cache_key(
            (identity.algorithm_id, identity.version), (&inst.exchange, &inst.category, &inst.symbol), range, params.clone(),
        );
        let limits = ReplayAdmissionLimits::default();
        let constrained = ReplayAdmissionLimits { max_work_minutes: 8, ..limits };
        let denied = reserve_saved_replay_runs(&pool, identity, &instruments, range, &params, key, &constrained, ReserveStatus::Queued).await;
        assert!(matches!(denied, Err(QueueError::Admission(error))
            if error.resource == AdmissionResource::WorkMinutes && error.requested == 9));
        let runs = reserve_saved_replay_runs(&pool, identity, &instruments, range, &params, key, &limits, ReserveStatus::Queued).await.unwrap();
        let run = &runs[0];
        assert!(!run.cache_hit);
        assert_eq!(run.params, params);
        let from_row = crate::module_replay_cache_key(
            (&run.algorithm_id, &run.algorithm_version), (&run.exchange_code, &run.category, &run.symbol),
            (run.from_ts.timestamp(), run.to_ts.timestamp()), run.params.clone(),
        );
        assert_eq!(from_row, key(&instruments[0]));
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(active_reservation_bytes(&mut tx, &limits, None).await.unwrap(),
            9 * limits.estimated_bytes_per_work_minute + 4096);
        tx.rollback().await.unwrap();
        sqlx::query("insert into replay_cache (cache_key,exchange_code,category,symbol,algorithm_id,algorithm_version,params,from_ts,to_ts,setups,warmup_minutes,processed_minutes) select $2,exchange_code,category,symbol,algorithm_id,algorithm_version,params,from_ts,to_ts,'[]',7,2 from replay_runs where id=$1")
            .bind(run.id as i32).bind(from_row).execute(&pool).await.unwrap();
        let cached = reserve_saved_replay_runs(&pool, identity, &instruments, range, &params, key, &constrained, ReserveStatus::Queued).await.unwrap();
        assert!(cached[0].cache_hit);
        assert_eq!(sqlx::query("delete from replay_cache where cache_key=$1")
            .bind(key(&instruments[0])).execute(&pool).await.unwrap().rows_affected(), 1);
        let denied = admit_replay_cache_miss(&pool, &cached[0], &constrained).await;
        assert!(matches!(denied, Err(QueueError::Admission(error))
            if error.resource == AdmissionResource::WorkMinutes && error.requested == 9));
        admit_replay_cache_miss(&pool, &cached[0], &limits).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(active_reservation_bytes(&mut tx, &limits, None).await.unwrap(),
            2 * (9 * limits.estimated_bytes_per_work_minute + 4096));
        tx.rollback().await.unwrap();
    }

    #[test]
    fn work_minutes_ceil_and_baseline_match_ts() {
        let params = AlgorithmParams::Spike(setups_domain::SpikeParams::default());
        assert_eq!(replay_work_minutes(0, 60, &params), 1 + 30 * 1440);
        assert_eq!(replay_work_minutes(0, 61, &params), 2 + 30 * 1440);
        assert_eq!(replay_work_minutes(0, 59, &params), 1 + 30 * 1440);
        let AlgorithmParams::Spike(mut small) = params else {
            unreachable!();
        };
        small.baseline_long_days = 1;
        assert_eq!(
            replay_work_minutes(0, 3600, &AlgorithmParams::Spike(small)),
            60 + 1440
        );
    }

    #[test]
    fn default_limits_match_ts_constants() {
        let limits = ReplayAdmissionLimits::default();
        assert_eq!(limits.max_pending_runs, 10_000);
        assert_eq!(limits.max_work_minutes, 5_270_400_000);
        assert_eq!(limits.max_database_bytes, 50 * 1024 * 1024 * 1024);
        assert_eq!(limits.estimated_bytes_per_work_minute, 128);
    }

    #[test]
    fn historical_spike_work_requires_saved_integer_baseline() {
        assert_eq!(saved_replay_work_minutes(SPIKE_ALGORITHM_ID, "1.0.0", 0, 61,
            &serde_json::json!({"baselineLongDays": 7})).unwrap(), 2 + 7 * 1440);
        for params in [serde_json::json!({}), serde_json::json!({"baselineLongDays": "7"}),
            serde_json::json!({"baselineLongDays": u64::from(u32::MAX) + 1})] {
            assert!(matches!(saved_replay_work_minutes(SPIKE_ALGORITHM_ID, "1.0.0", 0, 61, &params),
                Err(QueueError::Json(message)) if message == "invalid_historical_spike_baseline_long_days"));
        }
    }

    #[test]
    fn saved_replay_directional_prefix_is_shared_and_identity_bound() {
        use setups_domain::triangles::{DirectionalTrianglesParams, TrianglesParams};
        use serde_json::json;
        let input = json!({"timeframes":["15m","1h"]});
        let bull = json!(serde_json::from_value::<DirectionalTrianglesParams<true>>(input.clone()).unwrap());
        let bear = json!(serde_json::from_value::<DirectionalTrianglesParams<false>>(input).unwrap());
        for (id, params, other) in [("triangles_bullish",&bull,&bear),("triangles_bearish",&bear,&bull)] {
            let work = |version, p| saved_replay_work_minutes(id,version,660,12960,p);
            assert_eq!(work("1",params).unwrap(),216);
            assert!(work("2",params).is_err());
            for bad in [other, &json!(TrianglesParams::default()), &json!({})] {
                assert!(work("1",bad).is_err());
            }
        }
    }

    #[test]
    fn saved_replay_work_keeps_legacy_estimate_and_rejects_bad_params() {
        for params in [
            AlgorithmParams::default(),
            AlgorithmParams::SpikeDrop(setups_domain::SpikeDropParams::default()),
        ] {
            let mut saved = serde_json::to_value(&params).unwrap();
            saved["legacyExtra"] = serde_json::json!(true);
            let id = params.algorithm_id();
            assert_eq!(saved_replay_work_minutes(id, "1.1.1", 0, 61, &saved).unwrap(), 2 + 30 * 1440);
            for (id, version) in [(id, "unknown"), ("unknown", "1.1.1")] {
                assert!(matches!(saved_replay_work_minutes(id, version, 0, 61, &saved),
                    Err(QueueError::Json(message)) if message == "unsupported_replay_reservation_estimator"));
            }
            let other = if id == SPIKE_ALGORITHM_ID { SPIKE_DROP_ALGORITHM_ID } else { SPIKE_ALGORITHM_ID };
            assert!(matches!(saved_replay_work_minutes(other, "1.1.1", 0, 61, &saved),
                Err(QueueError::Json(message)) if message == "replay_algorithm_identity_mismatch"));
            saved["baselineLongDays"] = serde_json::json!("bad");
            assert!(matches!(saved_replay_work_minutes(id, "1.1.1", 0, 61, &saved), Err(QueueError::Json(_))));
        }
    }

    #[test]
    fn admission_error_message_matches_ts() {
        let error = ReplayAdmissionError {
            resource: AdmissionResource::QueueJobs,
            limit: 10_000,
            requested: 10_001,
        };
        assert_eq!(
            error.to_string(),
            "replay queue_jobs limit exceeded: requested 10001, limit 10000"
        );
    }
}
