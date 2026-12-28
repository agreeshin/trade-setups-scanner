use super::{Failure, Json, PgPool, Query, QueryRejection, State, StatusCode, Value, json};
use chrono::{SecondsFormat, Utc};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Input {
    instrument_id: i32,
    timeframe: String,
    from_unix: i64,
    to_unix: i64,
    #[serde(default)]
    include_partial: bool,
    #[serde(default)]
    include_current: bool,
    limit: Option<i64>,
    after_unix: Option<i64>,
    cutoff_unix: Option<i64>,
    snapshot_epoch: Option<String>,
    snapshot_revision: Option<String>,
}

fn error(status: StatusCode, code: &str, message: &str) -> Failure {
    (status, Json(json!({"error":code,"message":message})))
}

fn db(e: sqlx::Error) -> Failure {
    let (status, _) = super::database(e);
    (status, Json(json!({"error":"aggregation_request_failed"})))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct HeadQuery {
    instrument_id: i32,
    timeframe: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Selection {
    instrument_id: i32,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct LiveQuery {
    instrument_id: Option<i32>,
    after_instrument_id: Option<i32>,
    limit: Option<i64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct JobsQuery {
    instrument_id: Option<i32>,
    limit: Option<i64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct HistoryRequest {
    instrument_id: i32,
    from_unix: i64,
    to_unix: i64,
    idempotency_key: String,
    #[serde(default = "all_frames")]
    timeframes: Vec<String>,
}

fn all_frames() -> Vec<String> {
    market_data::storage::targets::FRAMES
        .iter()
        .map(|tf| tf.to_string())
        .collect()
}

pub(super) async fn create(
    State(pool): State<PgPool>,
    axum::Extension(limits): axum::Extension<market_data::storage::backfill::Limits>,
    body: Result<Json<HistoryRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<(StatusCode, Json<Value>), Failure> {
    use market_data::{
        aggregation::Accumulator,
        storage::{
            aggregation::{history_rejection, insert_history},
            targets::FRAMES,
        },
    };
    use sha2::{Digest, Sha256};
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_aggregation_request",
            "Invalid aggregation job",
        )
    };
    let Json(HistoryRequest {
        instrument_id: id,
        from_unix: from,
        to_unix: to,
        idempotency_key: key,
        timeframes,
    }) = body.map_err(|_| invalid())?;
    if id < 1
        || !(1..=128).contains(&key.len())
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
        || ![from, to]
            .iter()
            .all(|t| (0..=4_102_444_800).contains(t) && t % 60 == 0)
        || !(1..=FRAMES.len()).contains(&timeframes.len())
    {
        return Err(invalid());
    }
    let frames: Vec<_> = FRAMES
        .iter()
        .copied()
        .filter(|tf| timeframes.iter().any(|s| s == tf))
        .collect();
    if frames.len() != timeframes.len() {
        return Err(invalid());
    }
    if to <= from || to - from > 1830 * 86400 || to > Utc::now().timestamp() / 60 * 60 {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "invalid_range",
            "Expected closed minutes in [fromUnix,toUnix), maximum 1830 days",
        ));
    }
    let (mut lo, mut hi) = (from, to);
    for tf in &frames {
        lo = lo.min(Accumulator::bounds(tf, from).map_err(|_| invalid())?.0);
        hi = hi.max(Accumulator::bounds(tf, to - 60).map_err(|_| invalid())?.1);
    }
    let hash = format!(
        "{:x}",
        Sha256::digest(json!([id, frames, from, to]).to_string())
    );
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let job = if let Some((existing, same)) = sqlx::query_as::<_, (String, bool)>(
        "SELECT id::text,request_hash=$2 FROM aggregation_jobs WHERE idempotency_key=$1",
    )
    .bind(&key)
    .bind(&hash)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db)?
    {
        if !same {
            return Err(error(
                StatusCode::CONFLICT,
                "idempotency_conflict",
                "The idempotency key belongs to another request",
            ));
        }
        existing
    } else {
        let enabled=sqlx::query_scalar::<_,bool>("SELECT coalesce(c.enabled,false) FROM instruments i LEFT JOIN collection_targets c ON c.instrument_id=i.id WHERE i.id=$1").bind(id).fetch_optional(&mut *tx).await.map_err(db)?.ok_or_else(||error(StatusCode::NOT_FOUND,"instrument_not_found","Instrument not found"))?;
        if key.starts_with("live-warmup:window:") && !enabled {
            return Err(error(
                StatusCode::CONFLICT,
                "collection_disabled",
                "Window warmup requires enabled live collection",
            ));
        }
        if let Some(reason) = history_rejection(&mut tx, id, (hi - lo) / 60, &limits.aggregation)
            .await
            .map_err(db)?
        {
            return Err(error(
                StatusCode::TOO_MANY_REQUESTS,
                &reason,
                if reason == "target_limit" {
                    "Aggregation instrument budget exceeded"
                } else {
                    "Aggregation admission is waiting for queue/disk capacity; raw disk reserve is protected"
                },
            ));
        }
        insert_history(&mut tx, id, &key, &hash, &frames, from..to, lo..hi)
            .await
            .map_err(db)?
    };
    let result = load_job(&mut *tx, job).await?;
    tx.commit().await.map_err(db)?;
    Ok((StatusCode::ACCEPTED, result))
}

pub(super) async fn jobs(
    State(pool): State<PgPool>,
    query: Result<Query<JobsQuery>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_aggregation_request",
            "Invalid aggregation jobs query",
        )
    };
    let Query(q) = query.map_err(|_| invalid())?;
    let limit = q.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) || q.instrument_id.is_some_and(|id| id < 1) {
        return Err(invalid());
    }
    let jobs: Vec<Value> = sqlx::query_scalar(&format!(
        "{JOB_SELECT} WHERE $1::int IS NULL OR instrument_id=$1 ORDER BY created_at DESC LIMIT $2"
    ))
    .bind(q.instrument_id)
    .bind(limit)
    .fetch_all(&pool)
    .await
    .map_err(db)?;
    Ok(Json(json!({"jobs":jobs})))
}

const JOB_SELECT: &str = "SELECT jsonb_build_object(
        'id',id,'instrumentId',instrument_id,'kind',kind,'timeframes',timeframes,
        'fromUnix',from_unix,'toUnix',to_unix,'effectiveFromUnix',effective_from_unix,
        'effectiveToUnix',effective_to_unix,'cursorUnix',cursor_unix,'status',status,'error',error,
        'sourceEpoch',source_epoch,'sourceGeneration',source_generation::text,
        'createdAt',to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'),
        'updatedAt',to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'))
        FROM aggregation_jobs";

fn job_id(path: Result<super::Path<String>, super::PathRejection>) -> Result<String, Failure> {
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_aggregation_request",
            "Invalid aggregation job UUID",
        )
    };
    let super::Path(id) = path.map_err(|_| invalid())?;
    if id.len() != 36
        || !id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
    {
        return Err(invalid());
    }
    Ok(id)
}

pub(super) async fn cancel(
    State(pool): State<PgPool>,
    path: Result<super::Path<String>, super::PathRejection>,
) -> Result<Json<Value>, Failure> {
    let id = job_id(path)?;
    let mut tx = pool.begin().await.map_err(db)?;
    let kind: Option<String> =
        sqlx::query_scalar("SELECT kind FROM aggregation_jobs WHERE id=$1::text::uuid FOR UPDATE")
            .bind(&id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
    match kind.as_deref() {
        None => {
            return Err(error(
                StatusCode::NOT_FOUND,
                "job_not_found",
                "Aggregation job not found",
            ));
        }
        Some("history") => {}
        _ => {
            return Err(error(
                StatusCode::CONFLICT,
                "managed_job",
                "Live jobs are managed through targets",
            ));
        }
    }
    sqlx::query("UPDATE aggregation_jobs SET status='cancelled',lease_token=NULL,lease_until=NULL,updated_at=clock_timestamp()
        WHERE id=$1::text::uuid AND status IN ('queued','running')").bind(&id).execute(&mut *tx).await.map_err(db)?;
    sqlx::query("DELETE FROM aggregation_fences WHERE job_id=$1::text::uuid")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let response = load_job(&mut *tx, id).await?;
    tx.commit().await.map_err(db)?;
    Ok(response)
}

pub(super) async fn job(
    State(pool): State<PgPool>,
    path: Result<super::Path<String>, super::PathRejection>,
) -> Result<Json<Value>, Failure> {
    load_job(&pool, job_id(path)?).await
}

async fn load_job(executor: impl sqlx::PgExecutor<'_>, id: String) -> Result<Json<Value>, Failure> {
    let job: Value = sqlx::query_scalar(&format!("{JOB_SELECT} WHERE id=$1::text::uuid"))
        .bind(id)
        .fetch_optional(executor)
        .await
        .map_err(db)?
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                "job_not_found",
                "Aggregation job not found",
            )
        })?;
    Ok(Json(json!({"job":job})))
}

pub(super) async fn live(
    State(pool): State<PgPool>,
    capacity: Option<
        axum::Extension<std::sync::Arc<market_data::storage::aggregation::capacity::Capacity>>,
    >,
    query: Result<Query<LiveQuery>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    use market_data::storage::targets::{FRAMES, valid_progress};
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_aggregation_request",
            "Invalid live query",
        )
    };
    let Query(q) = query.map_err(|_| invalid())?;
    let limit = q.limit.unwrap_or(50);
    if !(1..=100).contains(&limit)
        || q.instrument_id.is_some_and(|i| i < 1)
        || q.after_instrument_id.is_some_and(|i| i < 1)
    {
        return Err(invalid());
    }
    let now = Utc::now().timestamp();
    let closed = now - now % 60;
    let opens = FRAMES
        .iter()
        .map(|tf| {
            market_data::aggregation::Accumulator::bounds(tf, closed)
                .map(|b| b.0)
                .map_err(|_| invalid())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let rows = sqlx::query_as::<_, (Value, Option<Value>)>(include_str!("live.sql"))
        .bind(q.instrument_id)
        .bind(q.after_instrument_id.unwrap_or(0))
        .bind(limit + 1)
        .bind(closed)
        .bind(&FRAMES[..])
        .bind(opens)
        .fetch_all(&pool)
        .await
        .map_err(db)?;
    let mut items: Vec<Value> = Vec::new();
    let mut next = None;
    for (item, progress) in rows {
        if items.len() == limit as usize {
            next = Some(items[limit as usize - 1]["instrumentId"].clone());
            break;
        }
        if progress.as_ref().is_some_and(|v| !valid_progress(v)) {
            return Err(error(
                StatusCode::CONFLICT,
                "incompatible_live_checkpoint",
                "Incompatible saved live progress",
            ));
        }
        items.push(item);
    }
    let mut overview = json!({"version":1,"control":"collection_targets","checkedAt":chrono::DateTime::from_timestamp(now,0).unwrap().to_rfc3339_opts(SecondsFormat::Millis,true),"timeframes":FRAMES,"items":items,"nextAfterInstrumentId":next});
    if let Some(axum::Extension(controller)) = capacity {
        let mut snapshot = controller.snapshot();
        // Keep Rust-only pressure sources internal to the controller.
        snapshot.limited_by = match snapshot.limited_by {
            Some("fresh" | "foreground" | "memory" | "unknown") => Some("recovery"),
            reason => reason,
        };
        overview["catchupCapacity"] = json!(snapshot);
    }
    Ok(Json(overview))
}

pub(super) async fn managed(
    path: Result<super::Path<i32>, super::PathRejection>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Failure {
    use market_data::storage::targets::FRAMES;
    let invalid = error(
        StatusCode::BAD_REQUEST,
        "invalid_aggregation_request",
        "Invalid aggregation target",
    );
    let (Ok(super::Path(id)), Ok(Json(Value::Object(fields)))) = (path, body) else {
        return invalid;
    };
    if id < 1
        || !fields.get("enabled").is_some_and(Value::is_boolean)
        || fields
            .keys()
            .any(|k| !matches!(k.as_str(), "enabled" | "timeframes"))
    {
        return invalid;
    }
    if let Some(value) = fields.get("timeframes") {
        let Some(frames) = value.as_array() else {
            return invalid;
        };
        if !(1..=FRAMES.len()).contains(&frames.len())
            || frames.iter().enumerate().any(|(i, f)| {
                !f.as_str().is_some_and(|tf| FRAMES.contains(&tf)) || frames[..i].contains(f)
            })
        {
            return invalid;
        }
    }
    error(
        StatusCode::CONFLICT,
        "managed_live_targets",
        "All HTF live periods follow ordinary raw collection targets; independent HTF changes are not supported",
    )
}

pub(super) async fn status(
    State(pool): State<PgPool>,
    query: Result<Query<Selection>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let id = selection_id(query)?;
    let settings = load_targets(&pool, id).await?;
    let response:Value=sqlx::query_scalar("SELECT jsonb_build_object('targets',$2::jsonb,
        'pendingJobs',(SELECT count(*) FROM aggregation_jobs WHERE instrument_id=$1 AND status IN ('queued','running')),
        'dirtyInstruments',count(*),'dirtyBytes',coalesce(sum(pg_column_size(spans)),0),
        'oldestDirtyAt',to_char(min(updated_at) AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'))
        FROM aggregation_dirty WHERE instrument_id=$1")
        .bind(id).bind(settings).fetch_one(&pool).await.map_err(db)?;
    Ok(Json(response))
}

pub(super) async fn targets(
    State(pool): State<PgPool>,
    query: Result<Query<Selection>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let targets = load_targets(&pool, selection_id(query)?).await?;
    Ok(Json(json!({"targets":targets})))
}

fn selection_id(query: Result<Query<Selection>, QueryRejection>) -> Result<i32, Failure> {
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_aggregation_request",
            "Invalid instrumentId",
        )
    };
    let Query(q) = query.map_err(|_| invalid())?;
    if q.instrument_id < 1 {
        return Err(invalid());
    }
    Ok(q.instrument_id)
}

async fn load_targets(pool: &PgPool, id: i32) -> Result<Value, Failure> {
    sqlx::query_scalar("SELECT coalesce((SELECT jsonb_agg(jsonb_build_object(
        'instrumentId',instrument_id,'timeframe',timeframe,'enabled',enabled,'revision',revision::text,
        'updatedAt',to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')) ORDER BY timeframe)
        FROM aggregation_targets WHERE instrument_id=i.id),'[]'::jsonb) FROM instruments i WHERE i.id=$1")
        .bind(id).fetch_optional(pool).await.map_err(db)?
        .ok_or_else(||error(StatusCode::NOT_FOUND,"instrument_not_found","Instrument not found"))
}

pub(super) async fn heads(
    State(pool): State<PgPool>,
    query: Result<Query<HeadQuery>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_aggregation_request",
            "Invalid aggregate query",
        )
    };
    let Query(HeadQuery {
        instrument_id,
        timeframe,
    }) = query.map_err(|_| invalid())?;
    if instrument_id < 1 || !market_data::storage::targets::FRAMES.contains(&timeframe.as_str()) {
        return Err(invalid());
    }
    let now = Utc::now().timestamp();
    let (from_unix, to_unix) =
        market_data::aggregation::Accumulator::bounds(&timeframe, now - now % 60)
            .map_err(|_| invalid())?;
    page::<false>(
        pool,
        Input {
            instrument_id,
            timeframe,
            from_unix,
            to_unix,
            include_partial: false,
            include_current: true,
            limit: Some(1),
            after_unix: None,
            cutoff_unix: None,
            snapshot_epoch: None,
            snapshot_revision: None,
        },
        true,
    )
    .await
}

pub(super) async fn read<const COVERAGE: bool>(
    State(pool): State<PgPool>,
    query: Result<Query<Input>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let bad = |code, msg| error(StatusCode::BAD_REQUEST, code, msg);
    let invalid = || bad("invalid_aggregation_request", "Invalid aggregate query");
    let Query(q) = query.map_err(|_| invalid())?;
    let limit = q.limit.unwrap_or(200);
    if q.instrument_id < 1
        || !market_data::storage::targets::FRAMES.contains(&q.timeframe.as_str())
        || !(1..=1000).contains(&limit)
        || [
            Some(q.from_unix),
            Some(q.to_unix),
            q.after_unix,
            q.cutoff_unix,
        ]
        .into_iter()
        .flatten()
        .any(|v| !(0..=4102444800).contains(&v) || v % 60 != 0)
        || q.snapshot_epoch
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.chars().count() > 128)
        || q.snapshot_revision.as_ref().is_some_and(|s| {
            s.is_empty() || s.len() > 128 || !s.bytes().all(|b| b.is_ascii_digit())
        })
    {
        return Err(invalid());
    }
    if !(1..=1830 * 86400).contains(&(q.to_unix - q.from_unix)) {
        return Err(bad(
            "invalid_range",
            "Expected [fromUnix,toUnix), maximum 1830 days",
        ));
    }
    if q.snapshot_epoch.is_some() != q.snapshot_revision.is_some() {
        return Err(bad(
            "invalid_snapshot",
            "Provide both snapshotEpoch and snapshotRevision",
        ));
    }
    if q.after_unix
        .is_some_and(|a| !(q.from_unix..q.to_unix).contains(&a) || q.snapshot_epoch.is_none())
    {
        return Err(bad(
            "invalid_cursor",
            "Cursor must belong to the requested range and include its snapshot",
        ));
    }
    page::<COVERAGE>(pool, q, false).await
}

async fn page<const COVERAGE: bool>(
    pool: PgPool,
    mut q: Input,
    head_only: bool,
) -> Result<Json<Value>, Failure> {
    let bad = |code, msg| error(StatusCode::BAD_REQUEST, code, msg);
    let limit = q.limit.unwrap_or(200);
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let Some((epoch,enabled))=sqlx::query_as::<_,(String,bool)>("SELECT (SELECT epoch::text FROM candle_source_identity WHERE id=1),coalesce(t.enabled,false) FROM instruments i LEFT JOIN aggregation_targets t ON t.instrument_id=i.id AND t.timeframe=$2 WHERE i.id=$1")
        .bind(q.instrument_id).bind(&q.timeframe).fetch_optional(&mut *tx).await.map_err(db)? else{return Err(error(StatusCode::NOT_FOUND,"instrument_not_found","Instrument not found"))};
    // A disabled target may still own a head from an earlier UTC period.
    if head_only && let Some((lo,hi))=sqlx::query_as::<_,(i64,i64)>("SELECT open_time_unix,end_time_unix FROM aggregation_heads WHERE instrument_id=$1 AND timeframe=$2")
        .bind(q.instrument_id).bind(&q.timeframe).fetch_optional(&mut *tx).await.map_err(db)? {
        q.from_unix=lo.max(0);
        q.to_unix=hi;
    }
    let now = Utc::now().timestamp();
    let cutoff = q.cutoff_unix.unwrap_or(now);
    if cutoff > now {
        return Err(bad(
            "invalid_cutoff",
            "cutoffUnix must not be in the future",
        ));
    }
    if cutoff < now && (q.include_current || q.include_partial) {
        return Err(error(
            StatusCode::CONFLICT,
            "cutoff_requires_raw_snapshot",
            "Past partial cutoffs require reconstruction from a frozen raw snapshot",
        ));
    }
    // Snapshot covers the requested range, not just the visible page.
    let revision:String=sqlx::query_scalar("SELECT coalesce(max(revision),0)::text FROM aggregated_candles WHERE instrument_id=$1 AND timeframe=$2 AND open_time_unix>=$3 AND open_time_unix<$4")
        .bind(q.instrument_id).bind(&q.timeframe).bind(q.from_unix).bind(q.to_unix).fetch_one(&mut *tx).await.map_err(db)?;
    if q.snapshot_epoch.is_some_and(|s| s != epoch)
        || q.snapshot_revision.is_some_and(|s| s != revision)
    {
        return Err(error(
            StatusCode::CONFLICT,
            "aggregate_snapshot_changed",
            "Saved aggregate range changed; restart pagination or retain your frozen input",
        ));
    }
    let rows = sqlx::query_as::<_, (bool, Value)>(include_str!("aggregates.sql"))
        .bind(q.instrument_id)
        .bind(q.timeframe)
        .bind(q.from_unix)
        .bind(q.to_unix)
        .bind(cutoff)
        .bind(q.include_partial)
        .bind(COVERAGE)
        .bind(q.after_unix)
        .bind(limit + 1)
        .bind(q.include_current)
        .bind(now)
        .bind(enabled)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
    tx.commit().await.map_err(db)?;
    let mut candles = Vec::new();
    let mut heads = Vec::new();
    for (current, mut row) in rows {
        for key in ["highTimeUnix", "lowTimeUnix"] {
            let t = row["provenance"][key]
                .as_i64()
                .filter(|v| v.unsigned_abs() <= 9_007_199_254_740_991);
            row[key] = json!(t);
        }
        if current {
            heads.push(row)
        } else {
            candles.push(row)
        }
    }
    let next = if candles.len() > limit as usize {
        candles.pop();
        candles[limit as usize - 1]["openTimeUnix"].as_i64()
    } else {
        None
    };
    Ok(Json(
        json!({"candles":candles,"heads":heads,"snapshot":{"epoch":epoch,"revision":revision},"nextCursorUnix":next,"checkedAt":Utc::now().to_rfc3339_opts(SecondsFormat::Millis,true)}),
    ))
}

#[cfg(test)]
pub(super) async fn test_page(app: &axum::Router, pool: &PgPool) -> Result<(), sqlx::Error> {
    use super::tests::probe;
    let url = "/v1/aggregates/candles?instrumentId=1&timeframe=2m&fromUnix=0&toUnix=480";
    let keys = ["first"];
    probe(app, url, &[], 401).await;
    sqlx::raw_sql("INSERT INTO aggregated_candles(instrument_id,timeframe,open_time_unix,end_time_unix,open,high,low,close,volume,quote_turnover,real_minutes,expected_minutes,quality,provenance)
        SELECT 1,'2m',n,n+120,100,105,98,100.000000000000000001,1.50,150.25,2,2,'{}','{\"highTimeUnix\":60}' FROM (VALUES(0),(120)) a(n);
        INSERT INTO aggregated_candles(instrument_id,timeframe,open_time_unix,end_time_unix,real_minutes,expected_minutes,quality,provenance) VALUES(1,'2m',240,360,0,2,'{}','{}');
        INSERT INTO aggregation_heads(instrument_id,timeframe,open_time_unix,end_time_unix,real_minutes,expected_minutes,quality,provenance) VALUES(1,'2m',360,480,0,2,'{}','{}')").execute(pool).await?;
    let first = probe(app, &format!("{url}&limit=1"), &keys, 200).await;
    assert_eq!(
        first["candles"][0]["candle"]["close"],
        "100.000000000000000001"
    );
    assert_eq!(first["candles"][0]["highTimeUnix"], 60);
    assert_eq!(first["nextCursorUnix"], 0);
    let snap = &first["snapshot"];
    let next = format!(
        "{url}&afterUnix=0&snapshotEpoch={}&snapshotRevision={}",
        snap["epoch"].as_str().unwrap(),
        snap["revision"].as_str().unwrap()
    );
    assert_eq!(
        probe(app, &next, &keys, 200).await["candles"][0]["openTimeUnix"],
        120
    );
    let coverage = probe(
        app,
        &format!(
            "{}&includePartial=true&includeCurrent=true",
            url.replace("candles", "coverage")
        ),
        &keys,
        200,
    )
    .await;
    assert_eq!(coverage["candles"][2].get("candle"), Some(&Value::Null));
    assert_eq!(coverage["heads"][0]["current"], true);
    let heads = "/v1/aggregates/heads?instrumentId=1&timeframe=2m";
    probe(app, heads, &[], 401).await;
    probe(app, &heads.replace("2m", "1m"), &keys, 400).await;
    let saved = probe(app, heads, &keys, 200).await;
    assert_eq!(saved["heads"][0]["openTimeUnix"], 360);
    assert_eq!(saved["heads"][0]["stale"], true);
    assert_eq!(saved["heads"][0]["timeClosed"], true);
    let empty = probe(app, &heads.replace("2m", "1M"), &keys, 200).await;
    assert_eq!(empty["heads"], json!([]));
    assert_eq!(empty["snapshot"]["revision"], "0");
    sqlx::query("INSERT INTO aggregation_targets(instrument_id,timeframe,enabled) VALUES(1,'2m',true) ON CONFLICT(instrument_id,timeframe) DO UPDATE SET enabled=true").execute(pool).await?;
    let enabled = probe(app, heads, &keys, 200).await;
    let targets = "/v1/aggregates/targets?instrumentId=1";
    probe(app, targets, &[], 401).await;
    probe(app, "/v1/aggregates/targets?instrumentId=0", &keys, 400).await;
    assert_eq!(
        probe(
            app,
            "/v1/aggregates/targets?instrumentId=2147483647",
            &keys,
            404
        )
        .await["error"],
        "instrument_not_found"
    );
    sqlx::query("INSERT INTO aggregation_targets(instrument_id,timeframe,enabled,updated_at) VALUES(1,'15m',false,'2024-07-01T00:00:00Z')").execute(pool).await?;
    let settings = probe(app, targets, &keys, 200).await;
    let jobs = "/v1/aggregates/jobs";
    probe(app, jobs, &[], 401).await;
    for query in ["limit=0", "limit=101", "instrumentId=0"] {
        probe(app, &format!("{jobs}?{query}"), &keys, 400).await;
    }
    sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,source_generation,created_at,status)
        SELECT gen_random_uuid(),1,'history','test',ARRAY['2m'],0,120,0,120,120,epoch,9007199254740992::bigint+n,to_timestamp(n),'done'
        FROM candle_source_identity CROSS JOIN generate_series(1,51) n WHERE id=1").execute(pool).await?;
    let page = probe(app, jobs, &keys, 200).await;
    assert_eq!(page["jobs"].as_array().unwrap().len(), 50);
    assert_eq!(page["jobs"][0]["sourceGeneration"], "9007199254741043");
    let id = page["jobs"][0]["id"].as_str().unwrap();
    let detail = format!("{jobs}/{id}");
    probe(app, &detail, &[], 401).await;
    assert_eq!(
        probe(app, &detail, &keys, 200).await,
        json!({"job":page["jobs"][0]})
    );
    let oldest: String =
        sqlx::query_scalar("SELECT id::text FROM aggregation_jobs ORDER BY created_at LIMIT 1")
            .fetch_one(pool)
            .await?;
    assert_eq!(
        probe(app, &format!("{jobs}/{oldest}"), &keys, 200).await["job"]["id"],
        oldest
    );
    assert_eq!(
        probe(app, &format!("{jobs}/bad"), &keys, 400).await["error"],
        "invalid_aggregation_request"
    );
    assert_eq!(
        probe(
            app,
            &format!("{jobs}/00000000-0000-4000-8000-000000000000"),
            &keys,
            404
        )
        .await["error"],
        "job_not_found"
    );
    assert_eq!(page["jobs"][49]["createdAt"], "1970-01-01T00:00:02.000Z");
    assert_eq!(
        probe(app, &format!("{jobs}?instrumentId=1&limit=1"), &keys, 200).await,
        json!({"jobs":[page["jobs"][0]]})
    );
    assert_eq!(
        probe(app, &format!("{jobs}?instrumentId=2"), &keys, 200).await,
        json!({"jobs":[]})
    );
    use super::tests::post_json;
    let cancel = format!("{detail}/cancel");
    let body = json!({});
    post_json(app, &cancel, &body, "wrong", 401).await;
    post_json(app, &format!("{jobs}/bad/cancel"), &body, "first", 400).await;
    post_json(
        app,
        &format!("{jobs}/00000000-0000-4000-8000-000000000000/cancel"),
        &body,
        "first",
        404,
    )
    .await;
    assert_eq!(
        post_json(app, &cancel, &body, "first", 200).await["job"],
        page["jobs"][0]
    );
    sqlx::query("UPDATE aggregation_jobs SET kind='repair',status='queued',cursor_unix=0 WHERE id=$1::text::uuid").bind(id).execute(pool).await?;
    assert_eq!(
        post_json(app, &cancel, &body, "first", 409).await["error"],
        "managed_job"
    );
    sqlx::query(
        "UPDATE aggregation_jobs SET kind='history',source_generation=NULL WHERE id=$1::text::uuid",
    )
    .bind(id)
    .execute(pool)
    .await?;
    use market_data::storage::aggregation::{PageError, claim_history, read_history_page};
    let fence = {
        let mut conn = pool.acquire().await?;
        let running = claim_history(&mut conn, true, 30000).await?.unwrap();
        read_history_page(&mut conn, &running, 120, 10)
            .await
            .unwrap()
            .fence
    };
    let status_url = "/v1/aggregates/status?instrumentId=1";
    probe(app, status_url, &[], 401).await;
    probe(app, "/v1/aggregates/status", &keys, 400).await;
    probe(
        app,
        "/v1/aggregates/status?instrumentId=2147483647",
        &keys,
        404,
    )
    .await;
    let status = probe(app, status_url, &keys, 200).await;
    assert_eq!(status["targets"], settings["targets"]);
    assert_eq!(status["pendingJobs"], 1);
    assert_eq!(status["dirtyInstruments"], 0);
    assert_eq!(status["dirtyBytes"], 0);
    assert_eq!(status.get("oldestDirtyAt"), Some(&Value::Null));
    sqlx::query("INSERT INTO aggregation_dirty(instrument_id,spans,updated_at) VALUES(1,int8multirange(int8range(0,120)),'2024-07-01T00:00:00Z')").execute(pool).await?;
    let status = probe(app, status_url, &keys, 200).await;
    assert_eq!(status["dirtyInstruments"], 1);
    let bytes: i32 = sqlx::query_scalar(
        "SELECT pg_column_size(spans) FROM aggregation_dirty WHERE instrument_id=1",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(status["dirtyBytes"], bytes);
    assert_eq!(status["oldestDirtyAt"], "2024-07-01T00:00:00.000Z");
    let cancelled = post_json(app, &cancel, &body, "first", 200).await;
    assert_eq!(probe(app, status_url, &keys, 200).await["pendingJobs"], 0);
    assert_eq!(cancelled["job"]["status"], "cancelled");
    assert_eq!(
        post_json(app, &cancel, &body, "first", 200).await,
        cancelled
    );
    assert!(matches!(
        fence.publication(&mut *pool.acquire().await?).await,
        Err(PageError::OwnershipLost)
    ));
    assert!(sqlx::query_scalar::<_,bool>("SELECT lease_token IS NULL AND lease_until IS NULL AND NOT EXISTS(SELECT FROM aggregation_fences WHERE job_id=j.id) AND (SELECT count(*) FROM aggregated_candles)=3 FROM aggregation_jobs j WHERE id=$1::text::uuid").bind(id).fetch_one(pool).await?);
    let url_live = "/v1/aggregates/live?instrumentId=1";
    probe(app, url_live, &[], 401).await;
    probe(app, "/v1/aggregates/live?limit=101", &keys, 400).await;
    let overview = probe(app, url_live, &keys, 200).await;
    assert!(overview.get("catchupCapacity").is_none());
    use market_data::storage::aggregation::capacity::{Capacity, Load, Sample};
    let controller = std::sync::Arc::new(Capacity::new(2));
    let monitored = app.clone().layer(axum::Extension(controller.clone()));
    controller.update(Some(Sample {
        cpus: 4,
        memory_slots: 4,
        connection_slots: 4,
        load: Load::Low,
    }));
    assert_eq!(
        probe(&monitored, url_live, &keys, 200).await["catchupCapacity"],
        json!({"configured":2,"cpuCeiling":2,"limit":1,"busy":0,"lastClaimMs":null,"limitedBy":"recovery"})
    );
    controller.foreground(std::time::Duration::from_secs(1));
    let paused = probe(&monitored, url_live, &keys, 200).await;
    assert_eq!(paused["catchupCapacity"]["limit"], 0);
    assert_eq!(paused["catchupCapacity"]["limitedBy"], "recovery");
    let item = &overview["items"][0];
    assert_eq!(item["instrumentId"], 1);
    assert_eq!(item["timeframes"].as_array().unwrap().len(), 11);
    assert_eq!(item["timeframes"][0]["head"]["stale"], true);
    assert_eq!(
        item["timeframes"][0]["state"],
        if item["rawEnabled"] == true {
            "waiting_raw"
        } else {
            "disabled"
        }
    );
    assert_eq!(
        probe(app, &format!("{url_live}&afterInstrumentId=1"), &keys, 200).await["items"],
        json!([])
    );
    let rows = settings["targets"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["timeframe"], "15m");
    assert_eq!(rows[0]["enabled"], false);
    assert_eq!(rows[0]["updatedAt"], "2024-07-01T00:00:00.000Z");
    assert!(rows[0]["revision"].is_string());
    assert_eq!(rows[1]["timeframe"], "2m");
    assert_eq!(rows[1]["enabled"], true);
    use tower::ServiceExt;
    for (id, key, body, status) in [
        (1, "wrong", json!({"enabled":true}), 401),
        (0, "first", json!({"enabled":true}), 400),
        (1, "first", json!({}), 400),
        (1, "first", json!({"enabled":false,"timeframes":[]}), 400),
        (
            1,
            "first",
            json!({"enabled":false,"timeframes":["1m"]}),
            400,
        ),
        (
            1,
            "first",
            json!({"enabled":false,"timeframes":["2m","2m"]}),
            400,
        ),
        (
            1,
            "first",
            json!({"enabled":false,"timeframes":["2m","1M"]}),
            409,
        ),
        (1, "first", json!({"enabled":true}), 409),
    ] {
        let req = super::Request::put(format!("/v1/aggregates/targets/{id}"))
            .header("content-type", "application/json")
            .header("x-api-key", key)
            .body(axum::body::Body::from(body.to_string()))
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), status);
        if status == 409 {
            let bytes = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes).unwrap()["error"],
                "managed_live_targets"
            );
        }
    }
    assert_eq!(probe(app, targets, &keys, 200).await, settings);
    assert_eq!(enabled["heads"][0]["stale"], false);
    assert_eq!(enabled["heads"][0]["liveEnabled"], true);
    probe(app, &format!("{url}&afterUnix=0"), &keys, 400).await;
    probe(
        app,
        &format!("{url}&cutoffUnix=120&includePartial=true"),
        &keys,
        409,
    )
    .await;
    sqlx::query("UPDATE aggregated_candles SET revision=nextval('aggregation_generation_seq') WHERE open_time_unix=0").execute(pool).await?;
    assert_eq!(
        probe(app, &next, &keys, 409).await["error"],
        "aggregate_snapshot_changed"
    );
    let mut limits = market_data::storage::backfill::Limits::default();
    limits.aggregation.jobs = 1;
    let limited = crate::app(pool.clone(), "first", limits);
    let mut input = json!({"instrumentId":1,"fromUnix":60,"toUnix":180,"timeframes":["5m","2m"],"idempotencyKey":"http:1"});
    post_json(&limited, jobs, &input, "wrong", 401).await;
    let (a, b) = tokio::join!(
        post_json(&limited, jobs, &input, "first", 202),
        post_json(&limited, jobs, &input, "first", 202)
    );
    assert_eq!(a, b);
    assert_eq!(a["job"]["effectiveFromUnix"], 0);
    assert_eq!(a["job"]["effectiveToUnix"], 300);
    input["timeframes"] = json!(["2m", "5m"]);
    assert_eq!(post_json(&limited, jobs, &input, "first", 202).await, a);
    input["toUnix"] = json!(240);
    assert_eq!(
        post_json(&limited, jobs, &input, "first", 409).await["error"],
        "idempotency_conflict"
    );
    input["idempotencyKey"] = json!("http:2");
    assert_eq!(
        post_json(&limited, jobs, &input, "first", 429).await["error"],
        "aggregation_capacity"
    );
    input["timeframes"] = json!(["2m", "2m"]);
    post_json(&limited, jobs, &input, "first", 400).await;
    input.as_object_mut().unwrap().remove("timeframes");
    let all = post_json(app, jobs, &input, "first", 202).await;
    assert_eq!(all["job"]["timeframes"].as_array().unwrap().len(), 11);
    assert_eq!(all["job"]["effectiveFromUnix"], -259200);
    assert_eq!(all["job"]["effectiveToUnix"], 2678400);
    sqlx::query("DELETE FROM aggregation_jobs WHERE idempotency_key IN ('http:1','http:2')")
        .execute(pool)
        .await?;
    Ok(())
}
