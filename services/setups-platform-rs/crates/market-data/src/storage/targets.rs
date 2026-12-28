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
