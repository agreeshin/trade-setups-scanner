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

/// Bootstrap only new instruments. Terminal jobs need checkpoint-aware recovery.
pub async fn reconcile_live(pool: &PgPool, now: i64) -> Result<(), Error> {
    reconcile_collection_targets(pool).await?;
    let current = now - now.rem_euclid(60);
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
        .execute(&mut *tx)
        .await?;
    let rows=sqlx::query_as::<_,(i32,Vec<String>,i64)>("SELECT t.instrument_id,array_agg(t.timeframe ORDER BY t.timeframe),max(t.revision)
        FROM aggregation_targets t JOIN collection_targets c USING(instrument_id)
        WHERE c.enabled AND t.enabled AND NOT EXISTS(SELECT FROM aggregation_jobs j WHERE j.instrument_id=t.instrument_id
            AND j.kind='live' AND j.status IN ('queued','running','cancelled','failed'))
        GROUP BY t.instrument_id ORDER BY t.instrument_id LIMIT 128").fetch_all(&mut *tx).await?;
    let mut batch = Vec::with_capacity(rows.len());
    for (instrument, frames, revision) in rows {
        let mut end = current + 60;
        for tf in &frames {
            let bounds = crate::aggregation::Accumulator::bounds(tf, current)
                .map_err(|_| Error::Protocol("invalid live timeframe".into()))?;
            end = end.max(bounds.1);
        }
        batch.push(serde_json::json!({"instrument":instrument,"frames":frames,"intent":format!("live-intent:{revision}"),"ceiling":end}));
    }
    if !batch.is_empty() {
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,checkpoint,source_epoch,error)
            SELECT gen_random_uuid(),instrument,'live',intent,frames,$2,$2::bigint+60,$2,ceiling,$2,
            '{\"version\":1,\"accumulators\":{},\"live\":{\"version\":1,\"floors\":{},\"phase\":\"bootstrap\",\"goalUnix\":0,\"admitted\":false,\"started\":false}}'::jsonb,
            (SELECT epoch FROM candle_source_identity WHERE id=1),'waiting_live_admission'
            FROM jsonb_to_recordset($1) AS b(instrument int,frames text[],intent text,ceiling bigint) ON CONFLICT DO NOTHING")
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
