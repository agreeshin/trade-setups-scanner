use chrono::{DateTime, Utc};
use sqlx::{Connection, Error, PgConnection};

#[derive(Clone, Copy)]
pub struct Limits {
    pub aggregation: super::aggregation::Limits,
    pub jobs: i64,
    pub minutes: i64,
    pub bytes: i64,
    pub bytes_per_minute: i64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            aggregation: Default::default(),
            jobs: 100,
            minutes: 2_635_200,
            bytes: 100 * 1024 * 1024 * 1024,
            bytes_per_minute: 512,
        }
    }
}

#[derive(Debug)]
pub enum AdmissionError {
    Database(Error),
    Limit {
        resource: &'static str,
        limit: i64,
        requested: i64,
    },
}
impl From<Error> for AdmissionError {
    fn from(e: Error) -> Self {
        Self::Database(e)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Claim {
    Cancelled(i32),
    Running {
        id: i32,
        instrument_id: i32,
        symbol: String,
        next: DateTime<Utc>,
        end: DateTime<Utc>,
    },
}

pub async fn claim_backfill(
    db: &mut PgConnection,
    can_run_history: bool,
) -> Result<Option<Claim>, Error> {
    // Inspect the oldest job before applying fresh-data pressure: cancellation needs no HTTP.
    let row=sqlx::query_as::<_,(i32,bool,i32,String,DateTime<Utc>,DateTime<Utc>)>(
        "WITH candidate AS (
            SELECT id FROM backfill_jobs WHERE status IN ('queued','cancel_requested')
            ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
        ) UPDATE backfill_jobs j SET updated_at=statement_timestamp(),
            status=CASE WHEN j.status='queued' THEN 'running' ELSE 'cancelled' END
          FROM candidate c,instruments i WHERE j.id=c.id AND i.id=j.instrument_id
            AND (($1 AND j.status='queued') OR (j.status='cancel_requested' AND cardinality(j.requested_by)=0))
          RETURNING j.id,j.status='cancelled',j.instrument_id,i.symbol,
            coalesce(j.checkpoint_ts+interval '1 minute',j.from_ts),j.to_ts")
        .bind(can_run_history).fetch_optional(db).await?;
    Ok(
        row.map(|(id, cancelled, instrument_id, symbol, next, end)| {
            if cancelled {
                Claim::Cancelled(id)
            } else {
                Claim::Running {
                    id,
                    instrument_id,
                    symbol,
                    next,
                    end,
                }
            }
        }),
    )
}

/// Inclusive minute opens, bounded to one backfill batch. Never scan the full job here.
pub async fn missing_ranges(
    db: &mut PgConnection,
    instrument_id: i32,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<Vec<(DateTime<Utc>, DateTime<Utc>)>, Error> {
    if [from, to]
        .iter()
        .any(|t| t.timestamp() % 60 != 0 || t.timestamp_subsec_nanos() != 0)
        || !(0..super::MAX_BATCH_ROWS as i64).contains(&(to - from).num_minutes())
    {
        return Err(Error::Protocol("invalid backfill minute window".into()));
    }
    sqlx::query_as("WITH covered AS (
        SELECT tstzrange(open_time,open_time+interval '1 minute') AS span
        FROM candles WHERE instrument_id=$1 AND open_time BETWEEN $2 AND $3
        UNION ALL
        SELECT tstzrange(greatest(from_ts,$2),least(to_ts,$3)+interval '1 minute')
        FROM gap_verifications WHERE instrument_id=$1 AND kind='no_trade' AND from_ts<=$3 AND to_ts>=$2
    ), missing AS (
        SELECT tstzmultirange(tstzrange($2,$3+interval '1 minute')) -
            coalesce(range_agg(span),'{}'::tstzmultirange) AS spans FROM covered
    ) SELECT lower(r),upper(r)-interval '1 minute' FROM missing,LATERAL unnest(spans) r ORDER BY lower(r)")
        .bind(instrument_id).bind(from).bind(to).fetch_all(db).await
}

pub(crate) const GAP_LIMIT: usize = 256;

/// Inclusive internal gaps only. An explicit repair must never extend stored history.
pub async fn internal_gaps(
    db: &mut PgConnection,
    instrument_id: i32,
) -> Result<Vec<(DateTime<Utc>, DateTime<Utc>)>, Error> {
    sqlx::query_as(
        "WITH points AS (
        SELECT open_time,lag(open_time) OVER (ORDER BY open_time) AS prev
        FROM candles WHERE instrument_id=$1
    ), gaps AS (
        SELECT range_agg(tstzrange(prev+interval '1 minute',open_time)) AS spans
        FROM points WHERE open_time > prev+interval '1 minute'
    ), verified AS (
        SELECT range_agg(tstzrange(from_ts,to_ts+interval '1 minute')) AS spans
        FROM gap_verifications WHERE instrument_id=$1 AND kind='no_trade'
    ) SELECT lower(r),upper(r)-interval '1 minute' FROM gaps,verified,
        LATERAL unnest(gaps.spans-coalesce(verified.spans,'{}'::tstzmultirange)) r
        ORDER BY lower(r) LIMIT $2",
    )
    .bind(instrument_id)
    .bind(GAP_LIMIT as i64)
    .fetch_all(db)
    .await
}

pub async fn collect_once(
    db: &mut PgConnection,
    now: DateTime<Utc>,
    limits: Limits,
) -> Result<(), Error> {
    use chrono::DurationRound;
    let minute = chrono::TimeDelta::minutes(1);
    let last = now
        .duration_trunc(minute)
        .map_err(|e| Error::InvalidArgument(e.to_string()))?
        - minute;
    super::targets::advance_tails(db, now).await?;
    let mut after = 0;
    loop {
        let rows=sqlx::query_as::<_,(i32,DateTime<Utc>)>("SELECT instrument_id,tail_next_ts FROM collection_targets
            WHERE enabled AND tail_next_ts <= $1 AND instrument_id > $2 ORDER BY instrument_id LIMIT 64")
            .bind(last).bind(after).fetch_all(&mut *db).await?;
        if rows.is_empty() {
            return Ok(());
        }
        for (id, from) in rows {
            after = id;
            match request_backfill(db, id, from, last, "continuous", limits).await {
                Ok(_) | Err(AdmissionError::Limit { .. }) => {}
                Err(AdmissionError::Database(e)) => return Err(e),
            }
        }
    }
}

/// Both endpoints are inclusive closed minute opens, as stored in backfill_jobs.
pub async fn request_backfill(
    db: &mut PgConnection,
    id: i32,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    owner: &str,
    limits: Limits,
) -> Result<i32, AdmissionError> {
    admit(db, id, from, to, owner, limits, false)
        .await?
        .ok_or_else(|| Error::Protocol("missing backfill job".into()).into())
}

async fn admit(
    db: &mut PgConnection,
    id: i32,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    owner: &str,
    limits: Limits,
    skip_covered: bool,
) -> Result<Option<i32>, AdmissionError> {
    if from > to
        || [from, to]
            .iter()
            .any(|t| t.timestamp() % 60 != 0 || t.timestamp_subsec_nanos() != 0)
        || limits.bytes_per_minute < 0
    {
        return Err(Error::InvalidArgument("invalid backfill interval or estimate".into()).into());
    }
    // A savepoint cannot release the outer transaction's advisory lock.
    let mut inspect = skip_covered || db.is_in_transaction();
    loop {
        let work = if inspect {
            let n: i64 = sqlx::query_scalar(include_str!("missing_minutes.sql"))
                .bind(id)
                .bind(from)
                .bind(to)
                .fetch_one(&mut *db)
                .await?;
            if n < 0 {
                return Err(Error::Protocol("negative missing minute count".into()).into());
            }
            if skip_covered && n == 0 {
                return Ok(None);
            }
            Some(n)
        } else {
            None
        };
        let mut tx = db.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(72423413)")
            .execute(&mut *tx)
            .await?;
        let existing=sqlx::query_scalar::<_,i32>("UPDATE backfill_jobs SET
            requested_by=CASE WHEN $4=ANY(requested_by) THEN requested_by ELSE array_append(requested_by,$4) END,
            status=CASE WHEN status='cancel_requested' THEN 'queued' ELSE status END, updated_at=statement_timestamp()
            WHERE id=(SELECT id FROM backfill_jobs WHERE instrument_id=$1 AND from_ts<=$2 AND to_ts>=$3
                AND status IN ('queued','running','cancel_requested') ORDER BY id LIMIT 1 FOR UPDATE) RETURNING id")
            .bind(id).bind(from).bind(to).bind(owner).fetch_optional(&mut *tx).await?;
        if let Some(job) = existing {
            tx.commit().await?;
            return Ok(Some(job));
        }
        let (jobs,reserved):(i64,i64)=sqlx::query_as("SELECT count(*),coalesce(sum(extract(epoch FROM (to_ts-from_ts))/60+1),0)::bigint FROM backfill_jobs WHERE status IN ('queued','running','cancel_requested')").fetch_one(&mut *tx).await?;
        if jobs >= limits.jobs {
            return Err(AdmissionError::Limit {
                resource: "queue_jobs",
                limit: limits.jobs,
                requested: jobs + 1,
            });
        }
        let Some(minutes) = work else {
            tx.commit().await?;
            inspect = true;
            continue;
        };
        if minutes > limits.minutes {
            return Err(AdmissionError::Limit {
                resource: "work_minutes",
                limit: limits.minutes,
                requested: minutes,
            });
        }
        let size: i64 = sqlx::query_scalar("SELECT pg_database_size(current_database())")
            .fetch_one(&mut *tx)
            .await?;
        let requested = size
            .saturating_add(
                reserved
                    .saturating_add(minutes)
                    .saturating_mul(limits.bytes_per_minute),
            )
            .saturating_add((jobs + 1).saturating_mul(4096));
        if requested > limits.bytes.min(9_007_199_254_740_991) {
            return Err(AdmissionError::Limit {
                resource: "database_bytes",
                limit: limits.bytes,
                requested,
            });
        }
        let job=sqlx::query_scalar("INSERT INTO backfill_jobs(instrument_id,from_ts,to_ts,requested_by) VALUES ($1,$2,$3,ARRAY[$4]::text[]) RETURNING id").bind(id).bind(from).bind(to).bind(owner).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        return Ok(Some(job));
    }
}

pub async fn dispatch_plan(
    pool: &sqlx::PgPool,
    plan: impl Into<Option<i32>>,
    limits: Limits,
) -> Result<(), Error> {
    let plan = plan.into();
    let ids=sqlx::query_as::<_,(i32,i32)>("SELECT i.plan_id,i.instrument_id FROM backfill_plan_items i JOIN backfill_plans p ON p.id=i.plan_id
        WHERE ($1::int IS NULL OR i.plan_id=$1) AND p.status='active' AND i.status='pending'
        ORDER BY i.updated_at,i.plan_id,i.instrument_id LIMIT 64").bind(plan).fetch_all(pool).await?;
    let mut plans = std::collections::BTreeSet::new();
    for (plan, id) in ids {
        plans.insert(plan);
        let mut tx = pool.begin().await?;
        let Some((from,to,mut owner,version))=sqlx::query_as::<_,(DateTime<Utc>,DateTime<Utc>,String,i32)>("SELECT from_ts,to_ts,requested_by,workflow_version FROM backfill_plans WHERE id=$1 AND status='active' FOR UPDATE").bind(plan).fetch_optional(&mut *tx).await? else{continue;};
        if version == 1 {
            owner.push_str(&format!(":plan:{plan}"));
        }
        if sqlx::query("SELECT 1 FROM backfill_plan_items WHERE plan_id=$1 AND instrument_id=$2 AND status='pending' FOR UPDATE").bind(plan).bind(id).fetch_optional(&mut *tx).await?.is_none(){continue;}
        match admit(&mut tx, id, from, to, &owner, limits, version == 1).await {
            Ok(job) => {
                sqlx::query("UPDATE backfill_plan_items SET status='enqueued',job_id=$3,raw_ready=($3::int IS NULL),aggregation_status=CASE WHEN $3 IS NULL THEN 'pending' ELSE 'waiting_raw' END,error=NULL,updated_at=statement_timestamp() WHERE plan_id=$1 AND instrument_id=$2").bind(plan).bind(id).bind(job).execute(&mut *tx).await?;
            }
            Err(AdmissionError::Database(e)) => return Err(e),
            Err(AdmissionError::Limit {
                resource,
                requested,
                limit,
            }) => {
                sqlx::query("UPDATE backfill_plan_items SET status=$3,error=$4,updated_at=statement_timestamp() WHERE plan_id=$1 AND instrument_id=$2").bind(plan).bind(id).bind(if resource=="work_minutes"{"failed"}else{"pending"}).bind(format!("{resource}_exceeded:{requested}:{limit}")).execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
    }
    if !plans.is_empty() {
        sqlx::query("UPDATE backfill_plans p SET status='completed',updated_at=now() WHERE id=ANY($1) AND status='active' AND NOT EXISTS(SELECT FROM backfill_plan_items WHERE plan_id=p.id AND status='pending')").bind(plans.into_iter().collect::<Vec<_>>()).execute(pool).await?;
    }
    super::aggregation::advance(pool, plan, &limits.aggregation).await
}
