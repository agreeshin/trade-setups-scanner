use chrono::{DateTime, Utc};
use sqlx::{Connection, Error, PgConnection};

#[derive(Clone, Copy)]
pub struct Limits {
    pub jobs: i64,
    pub minutes: i64,
    pub bytes: i64,
    pub bytes_per_minute: i64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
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

/// Both endpoints are inclusive closed minute opens, as stored in backfill_jobs.
pub async fn request_backfill(
    db: &mut PgConnection,
    id: i32,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    owner: &str,
    limits: Limits,
) -> Result<i32, AdmissionError> {
    if from > to
        || [from, to]
            .iter()
            .any(|t| t.timestamp() % 60 != 0 || t.timestamp_subsec_nanos() != 0)
        || limits.bytes_per_minute < 0
    {
        return Err(Error::InvalidArgument("invalid backfill interval or estimate".into()).into());
    }
    // A savepoint cannot release the outer transaction's advisory lock.
    let mut inspect = db.is_in_transaction();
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
            return Ok(job);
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
        return Ok(job);
    }
}
