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
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let Some((epoch,enabled))=sqlx::query_as::<_,(String,bool)>("SELECT (SELECT epoch::text FROM candle_source_identity WHERE id=1),coalesce(t.enabled,false) FROM instruments i LEFT JOIN aggregation_targets t ON t.instrument_id=i.id AND t.timeframe=$2 WHERE i.id=$1")
        .bind(q.instrument_id).bind(&q.timeframe).fetch_optional(&mut *tx).await.map_err(db)? else{return Err(error(StatusCode::NOT_FOUND,"instrument_not_found","Instrument not found"))};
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
    Ok(())
}
