use chrono::{DateTime, TimeDelta, Utc};
use market_data::{
    migrations,
    storage::{InsertResult, MAX_BATCH_ROWS, Observation, insert_candle_batch},
};
use sqlx::{Connection, Error, PgConnection};

fn minute(n: i64) -> DateTime<Utc> {
    "2024-06-30T23:59:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::minutes(n)
}

fn bar(instrument_id: i32, n: i64, close: &str) -> Observation {
    Observation {
        instrument_id,
        open_time: minute(n),
        open: "100".into(),
        high: "105".into(),
        low: "98".into(),
        close: close.into(),
        volume: "1.50".into(),
        quote_turnover: "150.25".into(),
    }
}

async fn connect() -> Result<PgConnection, Error> {
    PgConnection::connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await
}

async fn setup(db: &mut PgConnection) -> Result<(), Error> {
    migrations::run(db).await?;
    sqlx::raw_sql(
        "INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit');
         INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A'),(1,'linear','B');
         INSERT INTO collection_targets(instrument_id,tail_next_ts) VALUES (1,to_timestamp(60)),(2,NULL);
         INSERT INTO aggregation_targets(instrument_id,timeframe,enabled) VALUES (1,'15m',true);",
    ).execute(db).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn precise_first_value_conflicts_and_late_minutes() -> Result<(), Error> {
    let mut db = connect().await?;
    let mut tx = db.begin().await?;
    sqlx::raw_sql(
        "CREATE SCHEMA md_first; SET LOCAL search_path=md_first; SET LOCAL TIME ZONE 'Asia/Tokyo'",
    )
    .execute(&mut *tx)
    .await?;
    setup(&mut tx).await?;
    let price = format!("100.{}1", "0".repeat(123));
    let first = bar(1, 0, &price);
    let mut turnover = first.clone();
    turnover.quote_turnover = "150.250000000000000001".into();
    let batch = [
        bar(1, 1, "103"),
        first.clone(),
        bar(1, 1, "00103.00"),
        turnover,
        bar(1, 0, "100"),
        bar(1, 0, "0100.0"),
    ];
    for inserted in [2, 0] {
        assert_eq!(
            insert_candle_batch(&mut tx, &batch, None).await?,
            InsertResult {
                inserted,
                conflicting: 2
            }
        );
    }
    let stored = sqlx::query_as::<_, (String, String)>(
        "SELECT tableoid::regclass::text,close::text FROM candles ORDER BY open_time",
    )
    .fetch_all(&mut *tx)
    .await?;
    assert_eq!(
        stored,
        [
            ("candles_2024_06".into(), price.clone()),
            ("candles_2024_07".into(), "103".into())
        ]
    );
    let conflicts = sqlx::query_as::<_,(String,String)>("SELECT existing_record->>'close', incoming_record->>'quote_turnover' FROM candle_conflicts")
        .fetch_all(&mut *tx).await?;
    assert_eq!(conflicts, [(price, "150.250000000000000001".into())]);
    assert_eq!(
        insert_candle_batch(&mut tx, &[first, bar(1, -2, "99")], None)
            .await?
            .inserted,
        1
    );
    let ranges = sqlx::query_as::<_, (i64, DateTime<Utc>, DateTime<Utc>)>(
        "SELECT revision,from_ts,to_ts FROM candle_insert_journal ORDER BY revision",
    )
    .fetch_all(&mut *tx)
    .await?;
    assert_eq!(
        ranges,
        [(1, minute(0), minute(2)), (2, minute(-2), minute(-1))]
    );
    let marks = sqlx::query_as::<_,(DateTime<Utc>,DateTime<Utc>,i64,i64,i64)>(
        "SELECT latest_open_time,last_collected_ts,extract(epoch FROM tail_next_ts)::bigint,total_candles,source_revision
         FROM instrument_watermarks JOIN collection_targets USING(instrument_id) JOIN coverage_summaries USING(instrument_id) WHERE instrument_id=1"
    ).fetch_one(&mut *tx).await?;
    assert_eq!(marks, (minute(1), minute(1), 60, 3, 2));
    tx.rollback().await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn coverage_prefix_revision_gap_and_journal_limit() -> Result<(), Error> {
    let mut db = connect().await?;
    let mut tx = db.begin().await?;
    sqlx::raw_sql("CREATE SCHEMA md_coverage; SET LOCAL search_path=md_coverage")
        .execute(&mut *tx)
        .await?;
    setup(&mut tx).await?;
    let rows: Vec<_> = (0..MAX_BATCH_ROWS)
        .map(|i| bar(1, i as i64, "101"))
        .collect();
    assert_eq!(
        insert_candle_batch(&mut tx, &rows, None).await?.inserted,
        MAX_BATCH_ROWS
    );
    sqlx::query("UPDATE coverage_summaries SET build_complete=false,candle_cursor=$1,build_total=1 WHERE instrument_id=1")
        .bind(minute(0)).execute(&mut *tx).await?;
    insert_candle_batch(&mut tx, &[bar(1, -1, "102"), bar(1, 1440, "102")], None).await?;
    let state = "SELECT build_complete,build_total,build_revision,total_candles,source_revision,candle_cursor
                 FROM coverage_summaries WHERE instrument_id=1";
    let prefix: (bool, i64, i64, i64, i64, Option<DateTime<Utc>>) =
        sqlx::query_as(state).fetch_one(&mut *tx).await?;
    assert_eq!(prefix, (false, 2, 2, 1440, 1, Some(minute(0))));
    sqlx::raw_sql("UPDATE candle_insert_heads SET revision=1024 WHERE instrument_id=1;
        INSERT INTO candle_insert_journal SELECT 1,n,to_timestamp(60),to_timestamp(120) FROM generate_series(3,1024) n")
        .execute(&mut *tx).await?;
    insert_candle_batch(&mut tx, &[bar(1, -2, "102")], None).await?;
    let reset: (bool, i64, i64, i64, i64, Option<DateTime<Utc>>) =
        sqlx::query_as(state).fetch_one(&mut *tx).await?;
    assert_eq!(reset, (false, 0, 1025, 1440, 1, None));
    let window: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT count(*),min(j.revision),max(j.revision),max(h.pruned_through_revision)
        FROM candle_insert_journal j JOIN candle_insert_heads h USING(instrument_id)",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(window, (1024, 2, 1025, 1));
    tx.rollback().await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn overlapping_writers_timeout_and_atomic_failure() -> Result<(), Error> {
    let mut db = connect().await?;
    let mut other = connect().await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut db)
        .await?;
    let schema = format!("md_concurrent_{pid}");
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&mut db)
        .await?;
    let result = concurrent(&mut db, &mut other, &schema).await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&mut db)
        .await?;
    result
}

async fn concurrent(
    db: &mut PgConnection,
    other: &mut PgConnection,
    schema: &str,
) -> Result<(), Error> {
    for conn in [&mut *db, &mut *other] {
        sqlx::query(&format!("SET search_path={schema}"))
            .execute(conn)
            .await?;
    }
    setup(db).await?;
    insert_candle_batch(db, &[bar(1, 0, "101")], None).await?;
    let a = [bar(2, 1, "102"), bar(1, 1, "103")];
    let b = [bar(1, 1, "104"), bar(2, 1, "105")];
    let (a, b) = tokio::join!(
        insert_candle_batch(db, &a, Some(5000)),
        insert_candle_batch(other, &b, Some(5000))
    );
    let (a, b) = (a?, b?);
    assert_eq!(
        (a.inserted + b.inserted, a.conflicting + b.conflicting),
        (2, 2)
    );
    assert!(a.inserted == 0 || b.inserted == 0);
    let mut blocker = other.begin().await?;
    sqlx::query("SELECT 1 FROM instrument_watermarks WHERE instrument_id=1 FOR UPDATE")
        .execute(&mut *blocker)
        .await?;
    let error = insert_candle_batch(db, &[bar(1, 2, "100")], Some(100))
        .await
        .unwrap_err();
    blocker.rollback().await?;
    assert!(matches!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("55P03" | "57014")
    ));
    // Fail the last statement, after raw rows, conflicts, journal and HTF dirtiness.
    sqlx::query("ALTER TABLE collection_targets ADD CONSTRAINT stop_advance CHECK(last_collected_ts < '2024-07-01 00:01:00+00')").execute(&mut *db).await?;
    let error = insert_candle_batch(
        db,
        &[bar(1, 0, "99"), bar(1, 3, "100"), bar(2, 3, "101")],
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("23514")
    );
    let counts: (i64,i64,i64,i64,DateTime<Utc>,i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM candles),(SELECT count(*) FROM candle_conflicts),
                (SELECT count(*) FROM candle_insert_journal), (SELECT sum(total_candles)::bigint FROM coverage_summaries),
                (SELECT max(latest_open_time) FROM instrument_watermarks), (SELECT upper(spans) FROM aggregation_dirty WHERE instrument_id=1)"
    ).fetch_one(other).await?;
    assert_eq!(counts, (3, 2, 3, 3, minute(1), minute(2).timestamp()));
    Ok(())
}
