use super::{Failure, database};
use axum::{
    Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Single {
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Bulk {
    instrument_ids: Vec<i32>,
    enabled: bool,
    #[serde(default)]
    only_missing: bool,
}

fn invalid() -> Failure {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":"invalid collection target"})),
    )
}

pub(super) async fn single(
    State(pool): State<PgPool>,
    path: Result<Path<i32>, PathRejection>,
    body: Result<Json<Single>, JsonRejection>,
) -> Result<Json<Value>, Failure> {
    let Path(id) = path.map_err(|_| invalid())?;
    let Json(Single { enabled }) = body.map_err(|_| invalid())?;
    if id < 1 {
        return Err(invalid());
    }
    apply(&pool, &[id], enabled, false).await?;
    Ok(Json(json!({"instrumentId":id,"enabled":enabled})))
}

pub(super) async fn bulk(
    State(pool): State<PgPool>,
    body: Result<Json<Bulk>, JsonRejection>,
) -> Result<Json<Value>, Failure> {
    let Json(Bulk {
        mut instrument_ids,
        enabled,
        only_missing,
    }) = body.map_err(|_| invalid())?;
    if !(1..=1000).contains(&instrument_ids.len()) {
        return Err(invalid());
    }
    instrument_ids.sort_unstable();
    if instrument_ids[0] < 1 || instrument_ids.windows(2).any(|p| p[0] == p[1]) {
        return Err(invalid());
    }
    let updated = apply(&pool, &instrument_ids, enabled, only_missing).await?;
    Ok(Json(json!({"updated":updated,"enabled":enabled})))
}

async fn apply(
    pool: &PgPool,
    ids: &[i32],
    enabled: bool,
    only_missing: bool,
) -> Result<usize, Failure> {
    let mut tx = pool.begin().await.map_err(database)?;
    sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    let found =
        sqlx::query("SELECT id FROM instruments WHERE id=ANY($1) ORDER BY id FOR KEY SHARE")
            .bind(ids)
            .fetch_all(&mut *tx)
            .await
            .map_err(database)?;
    if found.len() != ids.len() {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"error":"instrument_not_found"})),
        ));
    }
    // Acquire job and fence ownership before touching raw targets, as in the canonical writer.
    sqlx::query("WITH owners AS MATERIALIZED (
        SELECT id FROM aggregation_jobs WHERE instrument_id=ANY($1) AND status IN ('queued','running')
        AND (kind='live' OR (kind='history' AND idempotency_key LIKE 'live-warmup:window:%'))
        ORDER BY instrument_id,id FOR UPDATE
    ), locked AS MATERIALIZED (
        SELECT job_id FROM aggregation_fences WHERE job_id IN (SELECT id FROM owners)
        ORDER BY instrument_id,job_id FOR UPDATE
    ) SELECT (SELECT count(*) FROM owners),(SELECT count(*) FROM locked)").bind(ids).execute(&mut *tx).await.map_err(database)?;
    let insert = if only_missing {
        "INSERT INTO collection_targets(instrument_id,enabled) SELECT unnest($1::int[]),$2 ON CONFLICT(instrument_id) DO NOTHING RETURNING instrument_id"
    } else {
        "INSERT INTO collection_targets(instrument_id,enabled) SELECT unnest($1::int[]),$2 ON CONFLICT(instrument_id) DO UPDATE SET enabled=excluded.enabled,updated_at=statement_timestamp() RETURNING instrument_id"
    };
    let written = sqlx::query_scalar::<_, i32>(insert)
        .bind(ids)
        .bind(enabled)
        .fetch_all(&mut *tx)
        .await
        .map_err(database)?;
    if !written.is_empty() {
        sqlx::query(include_str!("mirror_targets.sql"))
            .bind(&written)
            .bind(enabled)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
    }
    tx.commit().await.map_err(database)?;
    Ok(written.len())
}
