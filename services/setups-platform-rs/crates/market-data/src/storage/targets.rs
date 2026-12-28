use sqlx::{Error, PgPool, Postgres, Transaction};

pub(super) const FRAMES: [&str; 11] = [
    "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
];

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

fn valid_live(cp: &serde_json::Value) -> bool {
    let minute = |v: &serde_json::Value| {
        v.as_i64()
            .is_some_and(|t| (0..=9_007_199_254_740_991).contains(&t) && t % 60 == 0)
    };
    cp["version"] == 1
        && cp["accumulators"].is_object()
        && cp.get("live").is_none_or(|v| {
            v["version"] == 1
                && matches!(v["phase"].as_str(), Some("bootstrap" | "catchup" | "fresh"))
                && minute(&v["goalUnix"])
                && v["started"].is_boolean()
                && v["admitted"].is_boolean()
                && v["floors"].as_object().is_some_and(|m| {
                    m.iter()
                        .all(|(k, f)| FRAMES.contains(&k.as_str()) && minute(f))
                })
        })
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
