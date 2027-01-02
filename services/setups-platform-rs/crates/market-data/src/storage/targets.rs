use chrono::DurationRound;
use sqlx::{Error, PgPool, Postgres, Transaction};

pub const FRAMES: [&str; 11] = [
    "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
];

pub async fn advance_tails(
    db: &mut sqlx::PgConnection,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<u64, Error> {
    let through = now
        .duration_trunc(chrono::TimeDelta::minutes(1))
        .map_err(|e| Error::InvalidArgument(e.to_string()))?;
    // Both endpoints count: 30 minutes behind the last closed bar means 31 real bars.
    Ok(sqlx::query(
        "UPDATE collection_targets t SET tail_next_ts = $1
        WHERE t.enabled AND t.tail_next_ts >= $1::timestamptz - interval '31 minutes'
          AND t.tail_next_ts < $1
          AND (SELECT count(*) FROM candles c WHERE c.instrument_id=t.instrument_id
               AND c.open_time >= t.tail_next_ts AND c.open_time < $1)
              = extract(epoch FROM ($1::timestamptz - t.tail_next_ts)) / 60",
    )
    .bind(through)
    .execute(db)
    .await?
    .rows_affected())
}

pub async fn mirror(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[i32],
    enabled: bool,
) -> Result<(), Error> {
    if !ids.is_empty() {
        sqlx::query(include_str!("mirror_targets.sql"))
            .bind(ids)
            .bind(enabled)
            .bind(&FRAMES[..])
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(super) fn valid_live(cp: &serde_json::Value) -> bool {
    cp["version"] == 1
        && cp["accumulators"].is_object()
        && cp.get("live").is_none_or(valid_progress)
}

pub fn valid_progress(v: &serde_json::Value) -> bool {
    let minute = |v: &serde_json::Value| {
        v.as_i64()
            .is_some_and(|t| (0..=9_007_199_254_740_991).contains(&t) && t % 60 == 0)
    };
    v["version"] == 1
        && matches!(v["phase"].as_str(), Some("bootstrap" | "catchup" | "fresh"))
        && minute(&v["goalUnix"])
        && v["started"].is_boolean()
        && v["admitted"].is_boolean()
        && v["floors"].as_object().is_some_and(|m| {
            m.iter()
                .all(|(k, f)| FRAMES.contains(&k.as_str()) && minute(f))
        })
}

/// Admit one finite live warmup under the same lock as history reservations.
pub async fn admit_live(
    pool: &PgPool,
    limits: super::aggregation::Limits,
    now: i64,
) -> Result<bool, Error> {
    admit_live_on(&mut *pool.acquire().await?, limits, now).await
}

pub(super) async fn admit_live_on(
    db: &mut sqlx::PgConnection,
    limits: super::aggregation::Limits,
    now: i64,
) -> Result<bool, Error> {
    use serde_json::json;
    use sqlx::{Connection, Row};
    let mut tx = db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
        .execute(&mut *tx)
        .await?;
    const FULL: &str = "SELECT j.id::text,j.instrument_id,j.timeframes,j.checkpoint,j.cursor_unix,j.from_unix,j.effective_from_unix
        FROM aggregation_jobs j JOIN collection_targets c USING(instrument_id)
        LEFT JOIN instrument_watermarks w USING(instrument_id)
        WHERE j.kind='live' AND (j.status='queued' OR (j.status='running' AND j.lease_until<now()))
          AND c.enabled AND NOT coalesce((checkpoint#>>'{live,admitted}')::boolean,false)
          AND (coalesce(checkpoint#>>'{live,phase}','fresh')<>'fresh' OR extract(epoch FROM w.latest_open_time)+60-j.cursor_unix>$1)
          AND (j.not_before<=now() OR extract(epoch FROM w.latest_open_time)+60>j.cursor_unix)
          /* admission_prefix */
        ORDER BY j.updated_at,j.id LIMIT 1 FOR UPDATE OF j";
    static PREFIX: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        FULL.replace(
            "/* admission_prefix */",
            "AND j.id IN (SELECT id FROM aggregation_jobs WHERE kind='live' AND status IN ('queued','running')
                ORDER BY updated_at,id LIMIT 16)",
        )
    });
    let lag = (limits.page_size * 60).max(120);
    let mut job = sqlx::query(&PREFIX).bind(lag).fetch_optional(&mut *tx).await?;
    // The oldest jobs may already be admitted or waiting for data.
    if job.is_none() {
        job = sqlx::query(FULL).bind(lag).fetch_optional(&mut *tx).await?;
    }
    let Some(job) = job else {
        tx.commit().await?;
        return Ok(false);
    };
    let current = now - now.rem_euclid(60);
    let mut cp: serde_json::Value = job.try_get("checkpoint")?;
    let frames: Vec<String> = job.try_get("timeframes")?;
    let mut cursor: i64 = job.try_get("cursor_unix")?;
    let invalid = || Error::Protocol("invalid live checkpoint".into());
    if !valid_live(&cp) || frames.is_empty() {
        return Err(invalid());
    }
    let legacy = cp.get("live").is_none();
    if legacy {
        let started = cursor > job.try_get::<i64, _>("effective_from_unix")?
            || cp["accumulators"] != json!({});
        cp["live"] = json!({"version":1,"floors":{},"phase":if started{"catchup"}else{"bootstrap"},"goalUnix":if started{current}else{0},"admitted":false,"started":started});
    }
    let started = cp["live"]["started"] == true;
    let mut progress = cp["live"].clone();
    let mut end = current + 60;
    for tf in frames {
        let bounds = |t| crate::aggregation::Accumulator::bounds(&tf, t).map_err(|_| invalid());
        let (open, close) = bounds(current)?;
        end = end.max(close);
        if legacy && started {
            cp["live"]["floors"][&tf] = bounds(job.try_get("from_unix")?)?.0.into();
        }
        progress["floors"][&tf] = cp["live"]["floors"][&tf].as_i64().unwrap_or(open).into();
    }
    if !started {
        cursor = progress["floors"]
            .as_object()
            .ok_or_else(invalid)?
            .values()
            .filter_map(|f| f.as_i64())
            .min()
            .ok_or_else(invalid)?;
    }
    let goal = current.max(cursor);
    let minutes = (goal - cursor) / 60;
    let allowed = has_capacity(
        &mut tx,
        limits,
        minutes,
        Some(job.try_get("instrument_id")?),
    )
    .await?;
    if allowed {
        if progress["phase"] == "fresh" {
            progress["phase"] = json!("catchup");
        }
        progress["goalUnix"] = goal.into();
        progress["started"] = true.into();
        progress["admitted"] = true.into();
        cp["live"] = progress;
    }
    // Revoke the expired Fresh token under the row lock, even if catchup must wait.
    sqlx::query("UPDATE aggregation_jobs SET status='queued',lease_token=NULL,lease_until=NULL,
        checkpoint=$2,error=CASE WHEN $3 THEN NULL ELSE 'waiting_live_capacity' END,updated_at=now(),
        cursor_unix=CASE WHEN $4 THEN $5 ELSE cursor_unix END,from_unix=CASE WHEN $4 THEN $5 ELSE from_unix END,
        effective_from_unix=CASE WHEN $4 THEN $5 ELSE effective_from_unix END,to_unix=CASE WHEN $4 THEN $6 ELSE to_unix END,
        effective_to_unix=CASE WHEN $4 THEN $7 ELSE effective_to_unix END WHERE id=$1::text::uuid")
        .bind(job.try_get::<String,_>("id")?).bind(cp).bind(allowed).bind(allowed&&!started).bind(cursor).bind(current+60).bind(end).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(allowed)
}

pub(super) async fn has_capacity(
    tx: &mut Transaction<'_, Postgres>,
    limits: super::aggregation::Limits,
    minutes: i64,
    live: Option<i32>,
) -> Result<bool, Error> {
    if minutes > limits.minutes {
        return Ok(false);
    }
    sqlx::query_scalar::<_,bool>("WITH derived AS (
        SELECT count(*) pending,coalesce(sum(greatest(0,(CASE WHEN kind='live' THEN (checkpoint#>>'{live,goalUnix}')::bigint ELSE effective_to_unix END)-cursor_unix)/60),0) minutes
        FROM aggregation_jobs WHERE status IN ('queued','running') AND (kind IN ('history','repair') OR (kind='live' AND (checkpoint#>>'{live,admitted}')::boolean))
        ), raw AS (SELECT coalesce(sum((greatest(0,extract(epoch FROM (to_ts-from_ts))/60)+1)*512+4096),0) bytes
        FROM backfill_jobs WHERE status IN ('queued','running','cancel_requested'))
        SELECT pending<$1 AND ($2::int IS NULL OR (SELECT count(*) FROM collection_targets WHERE enabled AND instrument_id<=$2)<=$3)
        AND pg_database_size(current_database())+raw.bytes+(derived.minutes+$4::bigint)*512+$5::bigint<=$6::bigint FROM derived,raw")
        .bind(limits.jobs).bind(live).bind(limits.targets).bind(minutes).bind(limits.raw_reserve).bind(limits.bytes).fetch_one(&mut **tx).await
}

pub async fn reconcile_live(pool: &PgPool, now: i64) -> Result<(), Error> {
    reconcile_page(pool, now, &mut 0).await
}

pub async fn reconcile_page(pool: &PgPool, now: i64, after: &mut i32) -> Result<(), Error> {
    use serde_json::json;
    use sqlx::Row;
    reconcile_collection_targets(pool).await?;
    let current = now - now.rem_euclid(60);
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
        .execute(&mut *tx)
        .await?;
    let rows=sqlx::query_as::<_,(i32,Vec<String>,i64)>("SELECT t.instrument_id,array_agg(t.timeframe ORDER BY t.timeframe),max(t.revision)
        FROM aggregation_targets t JOIN collection_targets c USING(instrument_id)
        WHERE c.enabled AND t.enabled AND NOT EXISTS(SELECT FROM aggregation_jobs j WHERE j.instrument_id=t.instrument_id
            AND j.kind='live' AND j.status IN ('queued','running'))
        GROUP BY t.instrument_id ORDER BY t.instrument_id<=$1,t.instrument_id LIMIT 128").bind(*after).fetch_all(&mut *tx).await?;
    let mut batch = Vec::with_capacity(rows.len());
    for (instrument, frames, revision) in rows {
        *after = instrument;
        let intent = format!("live-intent:{revision}");
        let prior=sqlx::query("SELECT id::text,timeframes,cursor_unix,from_unix,effective_from_unix,checkpoint,updated_at::text AS stamp,
            source_epoch=(SELECT epoch FROM candle_source_identity WHERE id=1) AS compatible,
            status='failed' AND request_hash=$2 AS retry,
            updated_at<=now()-interval '30 seconds' AND not_before<=now() AND lease_token IS NULL AND lease_until IS NULL
            AND NOT EXISTS(SELECT FROM aggregation_fences WHERE job_id=j.id) AS ready,
            EXISTS(SELECT FROM aggregation_jobs f WHERE f.instrument_id=$1 AND f.kind='live' AND f.status='failed' AND f.request_hash=$2) AS has_failure
            FROM aggregation_jobs j WHERE instrument_id=$1 AND kind='live' AND status IN ('failed','cancelled') ORDER BY j.updated_at DESC LIMIT 2 FOR UPDATE")
            .bind(instrument).bind(&intent).fetch_all(&mut *tx).await?;
        let mut floors = json!({});
        let mut start = current;
        let mut reuse = None::<String>;
        if let Some(p) = prior.first() {
            let cp: serde_json::Value = p.try_get("checkpoint")?;
            let retry: bool = p.try_get("retry")?;
            let compatible: bool = p.try_get("compatible")?;
            if !valid_live(&cp) || retry != p.try_get::<bool, _>("has_failure")? {
                continue;
            }
            if retry {
                if !compatible
                    || !p.try_get::<bool, _>("ready")?
                    || frames.len() != FRAMES.len()
                    || cp.get("live").is_none()
                {
                    continue;
                }
                if let Some(older) = prior.get(1) {
                    if older.try_get::<String, _>("stamp")? == p.try_get::<String, _>("stamp")? {
                        continue;
                    }
                    if older.try_get::<bool, _>("retry")? {
                        reuse = Some(p.try_get("id")?);
                    }
                }
            }
            let previous: Vec<String> = p.try_get("timeframes")?;
            let cursor: i64 = p.try_get("cursor_unix")?;
            for tf in &frames {
                let pinned = cp["live"]["floors"][tf].as_i64();
                if compatible
                    && previous.contains(tf)
                    && (pinned.is_some()
                        || cp["accumulators"].get(tf).is_some()
                        || cursor > p.try_get::<i64, _>("effective_from_unix")?)
                {
                    let open = |t| {
                        crate::aggregation::Accumulator::bounds(tf, t)
                            .map(|b| b.0)
                            .map_err(|_| Error::Protocol("invalid live boundary".into()))
                    };
                    let floor = pinned
                        .unwrap_or(open(p.try_get("from_unix")?)?)
                        .max(open(current.min(cursor))?);
                    floors[tf] = json!(floor);
                    start = start.min(floor);
                }
            }
        }
        let mut end = current + 60;
        for tf in &frames {
            let bounds = crate::aggregation::Accumulator::bounds(tf, current)
                .map_err(|_| Error::Protocol("invalid live timeframe".into()))?;
            end = end.max(bounds.1);
        }
        let phase = if floors == json!({}) {
            "bootstrap"
        } else {
            "catchup"
        };
        let cp = json!({"version":1,"accumulators":{},"live":{"version":1,"floors":floors,"phase":phase,"goalUnix":0,"admitted":false,"started":false}});
        batch.push(json!({"instrument":instrument,"frames":frames,"intent":intent,"ceiling":end,"lo":start,"cp":cp,"reuse":reuse}));
    }
    if !batch.is_empty() {
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,checkpoint,source_epoch,error)
            SELECT coalesce(reuse,gen_random_uuid()),instrument,'live',intent,frames,lo,$2::bigint+60,lo,ceiling,lo,cp,
            (SELECT epoch FROM candle_source_identity WHERE id=1),'waiting_live_admission'
            FROM jsonb_to_recordset($1) AS b(instrument int,frames text[],intent text,ceiling bigint,lo bigint,cp jsonb,reuse uuid)
            ON CONFLICT(id) DO UPDATE SET status='queued',updated_at=now(),not_before=now(),idempotency_key=NULL,
            timeframes=excluded.timeframes,from_unix=excluded.from_unix,to_unix=excluded.to_unix,effective_from_unix=excluded.effective_from_unix,
            effective_to_unix=excluded.effective_to_unix,cursor_unix=excluded.cursor_unix,checkpoint=excluded.checkpoint,
            source_generation=NULL,error=excluded.error WHERE aggregation_jobs.status='failed' AND aggregation_jobs.request_hash=excluded.request_hash")
            .bind(sqlx::types::Json(batch)).bind(current).execute(&mut *tx).await?;
    }
    tx.commit().await
}

/// One aggregation poll. Candidate IDs are hints, not authority to enable collection.
pub async fn reconcile_collection_targets(pool: &PgPool) -> Result<(), Error> {
    let ids=sqlx::query_scalar::<_,i32>("SELECT instrument_id FROM (
        SELECT c.instrument_id FROM collection_targets c WHERE EXISTS (
            SELECT 1 FROM unnest($1::text[]) AS f(frame)
            LEFT JOIN aggregation_targets a ON a.instrument_id=c.instrument_id AND a.timeframe=f.frame
            WHERE a.enabled IS DISTINCT FROM c.enabled)
        UNION SELECT a.instrument_id FROM aggregation_targets a WHERE a.enabled
            AND NOT EXISTS (SELECT 1 FROM collection_targets c WHERE c.instrument_id=a.instrument_id AND c.enabled)
        ) candidates ORDER BY instrument_id LIMIT 128").bind(&FRAMES[..]).fetch_all(pool).await?;
    if ids.is_empty() {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
        .execute(&mut *tx)
        .await?;
    let rows = sqlx::query_as::<_, (i32, bool)>(
        "SELECT id,coalesce(c.enabled,false) FROM unnest($1::int[]) AS id
        LEFT JOIN collection_targets c ON c.instrument_id=id ORDER BY id",
    )
    .bind(&ids)
    .fetch_all(&mut *tx)
    .await?;
    for enabled in [false, true] {
        let group: Vec<_> = rows
            .iter()
            .filter_map(|&(id, state)| (state == enabled).then_some(id))
            .collect();
        mirror(&mut tx, &group, enabled).await?;
    }
    tx.commit().await
}
