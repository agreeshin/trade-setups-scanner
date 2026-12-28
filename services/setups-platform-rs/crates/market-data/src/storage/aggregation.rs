use sqlx::{Error, Postgres, Transaction};

use super::targets::FRAMES;
use sha2::{Digest, Sha256};

#[derive(Clone, Copy)]
pub struct Limits {
    pub jobs: i64,
    pub live_reserve: i64,
    pub minutes: i64,
    pub bytes: i64,
    pub raw_reserve: i64,
    pub targets: i64,
    pub page_size: i64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            jobs: 100,
            live_reserve: 0,
            minutes: 5_270_400,
            bytes: 100 << 30,
            raw_reserve: 5 << 30,
            targets: 4096,
            page_size: 1000,
        }
    }
}

/// The scheduler supplies the disk/fresh-data budget and history owner availability.
pub async fn claim_history(
    db: &mut sqlx::PgConnection,
    allowed: bool,
    lease_ms: i32,
) -> Result<Option<sqlx::postgres::PgRow>, Error> {
    if !allowed {
        return Ok(None);
    }
    if !(1..=300_000).contains(&lease_ms) {
        return Err(Error::InvalidArgument("invalid aggregation lease".into()));
    }
    sqlx::query("WITH candidate AS (
        SELECT id FROM aggregation_jobs WHERE kind='history' AND
          ((status='queued' AND not_before<=now()) OR (status='running' AND lease_until<now()))
        ORDER BY updated_at,id FOR UPDATE SKIP LOCKED LIMIT 1
    ) UPDATE aggregation_jobs j SET status='running',lease_token=gen_random_uuid(),error=NULL,
        lease_until=now()+$1::int*interval '1 millisecond',updated_at=now()
        FROM candidate c WHERE j.id=c.id RETURNING j.id::text,lease_token::text,instrument_id,timeframes,
        from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,checkpoint,source_epoch::text,source_generation,idempotency_key")
        .bind(lease_ms).fetch_optional(db).await
}

pub(super) async fn advance(
    pool: &sqlx::PgPool,
    only: Option<i32>,
    limits: &Limits,
) -> Result<(), Error> {
    let page=sqlx::query_as::<_,(i32,i32)>("SELECT i.plan_id,i.instrument_id FROM backfill_plan_items i
        JOIN backfill_plans p ON p.id=i.plan_id LEFT JOIN backfill_jobs r ON r.id=i.job_id
        WHERE ($1::int IS NULL OR p.id=$1) AND p.workflow_version=1 AND p.status<>'cancelled'
        AND i.status='enqueued' AND i.aggregation_job_id IS NULL AND (i.raw_ready OR r.status='done')
        AND i.aggregation_status IN ('waiting_raw','pending','throttled')
        ORDER BY i.updated_at,i.plan_id,i.instrument_id LIMIT 64").bind(only).fetch_all(pool).await?;
    for (plan, id) in page {
        let mut tx = pool.begin().await?;
        // All smaller frames fit inside UTC days. Only weeks and months can cross each other.
        let Some((from,to,lo,hi))=sqlx::query_as::<_,(i64,i64,i64,i64)>("SELECT extract(epoch FROM from_ts)::bigint,extract(epoch FROM to_ts)::bigint+60,
            extract(epoch FROM least(date_trunc('week',from_ts AT TIME ZONE 'UTC'),date_trunc('month',from_ts AT TIME ZONE 'UTC')))::bigint,
            extract(epoch FROM greatest(date_trunc('week',to_ts AT TIME ZONE 'UTC')+interval '1 week',date_trunc('month',to_ts AT TIME ZONE 'UTC')+interval '1 month'))::bigint
            FROM backfill_plans WHERE id=$1 AND workflow_version=1 AND status<>'cancelled' FOR UPDATE")
            .bind(plan).fetch_optional(&mut *tx).await? else{continue};
        if sqlx::query("SELECT 1 FROM backfill_plan_items WHERE plan_id=$1 AND instrument_id=$2 AND status='enqueued' AND aggregation_job_id IS NULL FOR UPDATE").bind(plan).bind(id).fetch_optional(&mut *tx).await?.is_none(){continue;}
        let key = format!("backfill-plan:{plan}:instrument:{id}:all-v1");
        let hash = format!(
            "{:x}",
            Sha256::digest(serde_json::json!([id, FRAMES, from, to]).to_string())
        );
        sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
            .execute(&mut *tx)
            .await?;
        let mut job = None;
        let mut status = "pending";
        let mut error = None;
        if from < 0 || from >= to || to > 4102444800 || from % 60 != 0 || to % 60 != 0 {
            status = "failed";
            error = Some(String::from("invalid_range"));
        } else if let Some((existing, same)) = sqlx::query_as::<_, (String, bool)>(
            "SELECT id::text,request_hash=$2 FROM aggregation_jobs WHERE idempotency_key=$1",
        )
        .bind(&key)
        .bind(&hash)
        .fetch_optional(&mut *tx)
        .await?
        {
            if same {
                job = Some(existing)
            } else {
                status = "failed";
                error = Some(String::from("idempotency_conflict"));
            }
        } else if let Some(reason) = history_rejection(&mut tx, id, (hi - lo) / 60, limits).await? {
            status = "throttled";
            error = Some(reason);
        } else {
            job=Some(sqlx::query_scalar("INSERT INTO aggregation_jobs(id,instrument_id,kind,idempotency_key,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
                SELECT gen_random_uuid(),$1,'history',$2,$3,$4,$5,$6,$7,$8,$7,epoch FROM candle_source_identity WHERE id=1 RETURNING id::text")
                .bind(id).bind(key).bind(hash).bind(&FRAMES[..]).bind(from).bind(to).bind(lo).bind(hi).fetch_one(&mut *tx).await?);
            sqlx::query("INSERT INTO aggregation_targets(instrument_id,timeframe,enabled) SELECT $1,unnest($2::text[]),false ON CONFLICT(instrument_id,timeframe) DO NOTHING").bind(id).bind(&FRAMES[..]).execute(&mut *tx).await?;
        }
        sqlx::query("UPDATE backfill_plan_items SET raw_ready=true,aggregation_job_id=$3::text::uuid,aggregation_status=$4,aggregation_error=$5,updated_at=statement_timestamp() WHERE plan_id=$1 AND instrument_id=$2")
            .bind(plan).bind(id).bind(job).bind(status).bind(error).execute(&mut *tx).await?;
        tx.commit().await?;
    }
    Ok(())
}

/// Call after taking the shared admission lock and checking the idempotency key.
/// Keep that transaction through insertion so capacity cannot be spent twice.
pub async fn history_rejection(
    tx: &mut Transaction<'_, Postgres>,
    instrument: i32,
    minutes: i64,
    limits: &Limits,
) -> Result<Option<String>, Error> {
    sqlx::query_scalar(include_str!("history_capacity.sql"))
        .bind(instrument)
        .bind(minutes)
        .bind(limits.jobs)
        .bind(limits.live_reserve)
        .bind(limits.minutes)
        .bind(limits.bytes)
        .bind(limits.raw_reserve)
        .bind(limits.targets)
        .bind(limits.page_size)
        .fetch_one(&mut **tx)
        .await
}
