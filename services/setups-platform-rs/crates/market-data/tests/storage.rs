use chrono::{DateTime, TimeDelta, Utc};
use market_data::storage::read::coverage::{Gap, RangeQuery};
use market_data::storage::read::tail::{TailError, TailQuery};
use market_data::storage::read::{GuardInput, Purpose, Snapshot, Status};
use market_data::storage::summaries::{
    build_coverage_summary_page as build_page, coverage_summaries,
};
use market_data::{
    migrations,
    storage::{InsertResult, MAX_BATCH_ROWS, Observation, insert_candle_batch},
};
use serde_json::{Value, json};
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
async fn repair_budget_resume() -> Result<(), Error> {
    use market_data::{backfill::run_gap_once, bybit::gate::Gate};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_repair_budget; SET search_path=md_repair_budget")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    insert_candle_batch(
        &mut db,
        &[bar(1, 0, "101"), bar(1, 1442, "101"), bar(1, 201443, "101")],
        None,
    )
    .await?;
    sqlx::query("INSERT INTO gap_repair_jobs(instrument_id) VALUES(1)")
        .execute(&mut *db)
        .await?;
    drop(db);
    let (stop, interrupted) = tokio::sync::watch::channel(());
    let app = axum::Router::new().route(
        "/v5/market/kline",
        axum::routing::get(
            move |axum::extract::Query(q): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >| {
                let stop = stop.clone();
                async move {
                    if q["start"] == minute(1001).timestamp_millis().to_string() {
                        stop.send(()).unwrap();
                    }
                    let list = if q["start"] == minute(0).timestamp_millis().to_string() {
                        json!([[q["start"], "100", "105", "98", "101", "1", "100"]])
                    } else {
                        json!([])
                    };
                    axum::Json(json!({"retCode":0,"result":{"list":list}}))
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = reqwest::Url::parse(&format!("http://{}", listener.local_addr()?)).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let gate = Gate::new(tokio::time::Instant::now());
    let (_stop, rx) = tokio::sync::watch::channel(());
    let (fresh, buffer) = market_data::bybit::websocket::channel(64);
    for n in 0..64 {
        fresh.enqueue(vec![bar(1, n, "101")]).unwrap();
    }
    assert!(!run_gap_once(&pool, &client, &base, &gate, &rx, &fresh.pressure).await?);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM gap_repair_jobs")
            .fetch_one(&pool)
            .await?,
        "queued"
    );
    drop(buffer);
    assert!(!run_gap_once(&pool, &client, &base, &gate, &interrupted, &fresh.pressure).await?);
    assert_eq!(
        sqlx::query_as::<_, (String, i32, i32)>(
            "SELECT status,gaps_processed,verified_minutes FROM gap_repair_jobs"
        )
        .fetch_one(&pool)
        .await?,
        ("queued".into(), 0, 1440)
    );
    assert_eq!(
        market_data::storage::backfill::internal_gaps(&mut *pool.acquire().await?, 1).await?[0],
        (minute(1441), minute(1441))
    );
    for (status, gaps, minutes) in [("running", 2, 201440), ("done", 3, 201441)] {
        assert!(run_gap_once(&pool, &client, &base, &gate, &rx, &fresh.pressure).await?);
        assert_eq!(
            sqlx::query_as::<_, (String, i32, i32)>(
                "SELECT status,gaps_processed,verified_minutes FROM gap_repair_jobs"
            )
            .fetch_one(&pool)
            .await?,
            (status.into(), gaps, minutes)
        );
        let remaining =
            market_data::storage::backfill::internal_gaps(&mut *pool.acquire().await?, 1).await?;
        if status == "running" {
            assert_eq!(remaining, [(minute(201442), minute(201442))]);
        } else {
            assert!(remaining.is_empty());
        }
    }
    server.abort();
    sqlx::query("DROP SCHEMA md_repair_budget CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn repair_page_publication() -> Result<(), Error> {
    use market_data::{backfill::run_gap_once, bybit::gate::Gate};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_repair_page; SET search_path=md_repair_page")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    let at = |n: i64| DateTime::from_timestamp((Utc::now().timestamp() / 60 - n) * 60, 0).unwrap();
    let first = at(5);
    let last = first + TimeDelta::minutes(4);
    let mut a = bar(1, 0, "101");
    a.open_time = first;
    let mut b = a.clone();
    b.open_time = last;
    insert_candle_batch(&mut db, &[a, b], None).await?;
    drop(db);
    let app=axum::Router::new().route("/v5/market/kline",axum::routing::get(|axum::extract::Query(q):axum::extract::Query<std::collections::HashMap<String,String>>|async move{
        axum::Json(json!({"retCode":0,"result":{"list":[[q["start"],"100","105","98","102","1.50","150.25"]]}}))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = reqwest::Url::parse(&format!("http://{}", listener.local_addr()?)).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    sqlx::query(
        "INSERT INTO gap_repair_jobs(instrument_id,status) VALUES(1,'running'),(2,'queued')",
    )
    .execute(&pool)
    .await?;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let gate = Gate::new(tokio::time::Instant::now());
    let (_stop, rx) = tokio::sync::watch::channel(());
    let pressure = Default::default();
    let run = || run_gap_once(&pool, &client, &base, &gate, &rx, &pressure);
    let progress = || {
        sqlx::query_as::<_,(String,i32,i32,i32)>("SELECT status,gaps_processed,filled_minutes,verified_minutes FROM gap_repair_jobs WHERE instrument_id=1").fetch_one(&pool)
    };
    sqlx::query(
        "ALTER TABLE gap_repair_jobs ADD CONSTRAINT reject_progress CHECK (filled_minutes=0)",
    )
    .execute(&pool)
    .await?;
    assert!(run().await?);
    assert_eq!(progress().await?, ("failed".into(), 0, 0, 0));
    assert_eq!(
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT (SELECT count(*) FROM candles),(SELECT count(*) FROM gap_verifications)"
        )
        .fetch_one(&pool)
        .await?,
        (2, 0)
    );
    sqlx::raw_sql("ALTER TABLE gap_repair_jobs DROP CONSTRAINT reject_progress; UPDATE gap_repair_jobs SET status='queued' WHERE instrument_id=1").execute(&pool).await?;
    let continued = run().await?;
    let (status, gaps, filled, verified_count) = progress().await?;
    assert_eq!((gaps, filled), (1, 1));
    let verified = sqlx::query_as::<_, (DateTime<Utc>, DateTime<Utc>)>(
        "SELECT from_ts,to_ts FROM gap_verifications WHERE source='repair' AND kind='no_trade'",
    )
    .fetch_all(&pool)
    .await?;
    let cutoff = first + TimeDelta::minutes(2);
    assert_eq!(
        verified,
        [(
            cutoff,
            cutoff + TimeDelta::minutes(i64::from(verified_count) - 1)
        )]
    );
    if at(5) == first {
        assert_eq!(verified_count, 1);
        assert_eq!(status, "queued");
        assert!(!continued);
    }
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT close::text FROM candles ORDER BY open_time")
            .fetch_all(&pool)
            .await?,
        ["101", "102", "101"]
    );
    if !continued {
        assert!(run().await?);
        assert_eq!(progress().await?, ("done".into(), 2, 2, 1));
    }
    assert!(run().await?);
    assert!(sqlx::query_scalar::<_,bool>("SELECT status='failed' AND error IS NOT NULL FROM gap_repair_jobs WHERE instrument_id=2").fetch_one(&pool).await?);
    assert!(!run().await?);
    server.abort();
    sqlx::query("DROP SCHEMA md_repair_page CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn repair_sanity_window() -> Result<(), Error> {
    use market_data::{
        backfill::{RepairError, checked_gaps},
        bybit::gate::Gate,
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_sanity; SET search_path=md_sanity")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    insert_candle_batch(&mut db, &[bar(1, 0, "100"), bar(1, 4, "101")], None).await?;
    drop(db);
    let app = axum::Router::new().route(
        "/v5/market/kline",
        axum::routing::get(
            |axum::extract::Query(q): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >| async move {
                assert_eq!(q["symbol"], "A");
                assert_eq!(q["start"], minute(0).timestamp_millis().to_string());
                let list = if q["end"] == minute(4).timestamp_millis().to_string() {
                    json!([])
                } else {
                    assert_eq!(q["end"], minute(719).timestamp_millis().to_string());
                    json!([[q["start"], "100", "105", "98", "100", "1.50", "150.25"]])
                };
                axum::Json(json!({"retCode":0,"result":{"list":list}}))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = reqwest::Url::parse(&format!("http://{}", listener.local_addr()?)).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let gate = Gate::new(tokio::time::Instant::now());
    let check = |id| checked_gaps(&pool, &client, &base, &gate, id);
    assert!(matches!(check(2).await, Err(RepairError::NoHistory)));
    assert!(matches!(
        check(1).await,
        Err(RepairError::SymbolUnavailable)
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM gap_verifications")
            .fetch_one(&pool)
            .await?,
        0
    );
    insert_candle_batch(&mut *pool.acquire().await?, &[bar(1, 800, "102")], None).await?;
    assert_eq!(
        check(1).await.unwrap(),
        [(minute(1), minute(3)), (minute(5), minute(799))]
    );
    server.abort();
    sqlx::query("DROP SCHEMA md_sanity CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn internal_gap_edges() -> Result<(), Error> {
    use market_data::storage::backfill::internal_gaps;
    let mut db = connect().await?;
    let mut tx = db.begin().await?;
    sqlx::raw_sql("CREATE SCHEMA md_internal; SET LOCAL search_path=md_internal")
        .execute(&mut *tx)
        .await?;
    setup(&mut tx).await?;
    assert!(internal_gaps(&mut tx, 1).await?.is_empty());
    insert_candle_batch(
        &mut tx,
        &[
            bar(1, 0, "100"),
            bar(1, 8, "101"),
            bar(1, 10, "102"),
            bar(2, 2, "100"),
        ],
        None,
    )
    .await?;
    assert!(internal_gaps(&mut tx, 2).await?.is_empty());
    assert_eq!(
        internal_gaps(&mut tx, 1).await?,
        [(minute(1), minute(7)), (minute(9), minute(9))]
    );
    for (a, b) in [(-1, 1), (3, 4), (4, 5), (9, 12)] {
        sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source) VALUES(1,$1,$2,'no_trade','repair')").bind(minute(a)).bind(minute(b)).execute(&mut *tx).await?;
    }
    assert_eq!(
        internal_gaps(&mut tx, 1).await?,
        [(minute(2), minute(2)), (minute(6), minute(7))]
    );
    insert_candle_batch(
        &mut tx,
        &[bar(1, 2, "101"), bar(1, 6, "100"), bar(1, 7, "102")],
        None,
    )
    .await?;
    assert!(internal_gaps(&mut tx, 1).await?.is_empty());
    tx.rollback().await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_tail_partial_retry() -> Result<(), Error> {
    use market_data::{backfill::run_once, bybit::gate::Gate, storage::backfill::collect_once};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_partial; SET search_path=md_partial")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    let now = DateTime::from_timestamp(Utc::now().timestamp().div_euclid(60) * 60, 0).unwrap();
    let first = now - TimeDelta::minutes(3);
    let last = now - TimeDelta::minutes(1);
    sqlx::query("UPDATE collection_targets SET enabled=true,tail_next_ts=$1 WHERE instrument_id=1")
        .bind(first)
        .execute(&mut *db)
        .await?;
    drop(db);
    let (send, mut requests) = tokio::sync::mpsc::channel(4);
    let app = axum::Router::new().route(
        "/v5/market/kline",
        axum::routing::get(
            move |axum::extract::Query(q): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >| async move {
                let start = q["start"].parse::<i64>().unwrap();
                send.try_send((start, q["end"].parse::<i64>().unwrap()))
                    .unwrap();
                let row =
                    |at: i64| json!([at.to_string(), "100", "105", "98", "101", "1.50", "150.25"]);
                let list = if start == first.timestamp_millis() {
                    vec![row(start + 60000), row(start)]
                } else {
                    vec![row(start)]
                };
                axum::Json(json!({"retCode":0,"result":{"list":list}}))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = reqwest::Url::parse(&format!("http://{}", listener.local_addr()?)).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let gate = Gate::new(tokio::time::Instant::now());
    for (from, tail, count) in [(first, last, 2i64), (last, now, 3)] {
        collect_once(&mut *pool.acquire().await?, now, Default::default()).await?;
        let (fresh, buffer) = market_data::bybit::websocket::channel(64);
        for n in 0..64 {
            fresh.enqueue(vec![bar(1, n, "101")]).unwrap();
        }
        let allowed = || fresh.pressure.allows_history();
        assert!(!run_once(&pool, &client, &base, &gate, allowed).await?);
        assert!(requests.try_recv().is_err());
        drop(buffer);
        assert!(run_once(&pool, &client, &base, &gate, allowed).await?);
        assert_eq!(
            requests.try_recv().unwrap(),
            (from.timestamp_millis(), last.timestamp_millis())
        );
        let state=sqlx::query_as::<_,(DateTime<Utc>,i64,i64)>("SELECT tail_next_ts,(SELECT count(*) FROM candles),(SELECT count(*) FROM gap_verifications) FROM collection_targets WHERE instrument_id=1").fetch_one(&pool).await?;
        assert_eq!(state, (tail, count, 0));
    }
    collect_once(&mut *pool.acquire().await?, now, Default::default()).await?;
    assert!(!run_once(&pool, &client, &base, &gate, || true).await?);
    assert!(requests.try_recv().is_err());
    server.abort();
    sqlx::query("DROP SCHEMA md_partial CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_tail_admission() -> Result<(), Error> {
    use market_data::storage::backfill::{Limits, collect_once};
    let mut db = connect().await?;
    let mut tx = db.begin().await?;
    sqlx::raw_sql("CREATE SCHEMA md_collect; SET LOCAL search_path=md_collect")
        .execute(&mut *tx)
        .await?;
    setup(&mut tx).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true,tail_next_ts=$1")
        .bind(minute(0))
        .execute(&mut *tx)
        .await?;
    insert_candle_batch(&mut tx, &[bar(1, 34, "101")], None).await?;
    for jobs in [1, 1, 2] {
        collect_once(
            &mut tx,
            minute(35) + TimeDelta::seconds(59),
            Limits {
                jobs,
                ..Default::default()
            },
        )
        .await?;
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM backfill_jobs")
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(count, jobs);
    }
    let ids=sqlx::query_scalar::<_,i32>("SELECT instrument_id FROM backfill_jobs JOIN collection_targets USING(instrument_id) WHERE from_ts=tail_next_ts AND from_ts=$1 AND to_ts=$2 AND requested_by=ARRAY['continuous']::text[] ORDER BY instrument_id").bind(minute(0)).bind(minute(34)).fetch_all(&mut *tx).await?;
    assert_eq!(ids, [1, 2]);
    tx.rollback().await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_tail_continuity() -> Result<(), Error> {
    use market_data::storage::targets::advance_tails;
    let mut db = connect().await?;
    let mut tx = db.begin().await?;
    sqlx::raw_sql("CREATE SCHEMA md_contiguous; SET LOCAL search_path=md_contiguous")
        .execute(&mut *tx)
        .await?;
    setup(&mut tx).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true,tail_next_ts=$1")
        .bind(minute(0))
        .execute(&mut *tx)
        .await?;
    let rows = (0..32)
        .filter(|n| *n != 15)
        .map(|n| bar(1, n, "100"))
        .collect::<Vec<_>>();
    insert_candle_batch(&mut tx, &rows, None).await?;
    let now = minute(31) + TimeDelta::seconds(59);
    assert_eq!(advance_tails(&mut tx, now).await?, 0);
    insert_candle_batch(&mut tx, &[bar(1, 15, "101")], None).await?;
    assert_eq!(advance_tails(&mut tx, minute(32)).await?, 0);
    assert_eq!(advance_tails(&mut tx, now).await?, 1);
    assert_eq!(advance_tails(&mut tx, now).await?, 0);
    assert_eq!(
        sqlx::query_scalar::<_, DateTime<Utc>>(
            "SELECT tail_next_ts FROM collection_targets ORDER BY instrument_id"
        )
        .fetch_all(&mut *tx)
        .await?,
        [minute(31), minute(0)]
    );
    tx.rollback().await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_tail_restart() -> Result<(), Error> {
    use market_data::bybit::websocket::Subscriptions;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_tail_start; SET search_path=md_tail_start")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true")
        .execute(&mut *db)
        .await?;
    drop(db);
    let (tx, _rx) = market_data::bybit::websocket::channel(1);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", listener.local_addr()?);
    for (n, expected) in [
        (None, None),
        (Some(0), Some(minute(1))),
        (Some(20), Some(minute(1))),
    ] {
        if let Some(n) = n {
            let mut db = pool.acquire().await?;
            insert_candle_batch(&mut db, &[bar(1, n, "100"), bar(2, n, "101")], None).await?;
            if n == 0 {
                sqlx::query("DELETE FROM instrument_watermarks")
                    .execute(&mut *db)
                    .await?;
            }
        }
        Subscriptions::default()
            .refresh(
                &pool,
                &url,
                market_data::bybit::FreshOptions {
                    max_symbols: 2,
                    ws_shard_symbols: 2,
                    ..Default::default()
                },
                || 0,
                &tx,
            )
            .await?;
        let rows = sqlx::query_as::<_, (Option<DateTime<Utc>>, bool)>(
            "SELECT tail_next_ts,tail_initialized FROM collection_targets ORDER BY instrument_id",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(rows[0].0, DateTime::from_timestamp(60, 0));
        assert_eq!(rows[1], (expected, expected.is_some()));
    }
    sqlx::query("DROP SCHEMA md_tail_start CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_background_retry() -> Result<(), Error> {
    use market_data::bybit::FreshOptions;
    use market_data::bybit::{gate::Gate, minutes::fallback};
    use tokio::time::{Duration, Instant, timeout};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_retry_rest; SET search_path=md_retry_rest")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true")
        .execute(&mut *db)
        .await?;
    drop(db);
    let (events, mut seen) = tokio::sync::mpsc::channel(16);
    let app = axum::Router::new().route(
        "/v5/market/kline",
        axum::routing::get(
            move |axum::extract::Query(q): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >| async move {
                let a = q["symbol"] == "A";
                assert_eq!(
                    q["end"].parse::<i64>().unwrap() - q["start"].parse::<i64>().unwrap(),
                    29 * 60000
                );
                events.send((a, Instant::now())).await.unwrap();
                tokio::time::sleep(Duration::from_millis(150)).await;
                axum::Json(json!({"retCode":if a {0}else{10001},"result":{"list":[]}}))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = reqwest::Url::parse(&format!("http://{}", listener.local_addr()?)).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let gate = Gate::new(Instant::now());
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let (stop, rx) = tokio::sync::watch::channel(());
    let options = FreshOptions {
        tick_ms: 100,
        concurrency: 1,
        repair_minutes: 30,
        ..Default::default()
    };
    let check = async {
        let mut first = [None; 2];
        for n in 0..4 {
            let (a, at) = seen.recv().await.unwrap();
            if n == 1 {
                assert!(
                    at.duration_since(first[(!a) as usize].unwrap()) >= Duration::from_millis(150)
                );
            }
            if let Some(start) = first[a as usize].replace(at) {
                let elapsed = at.duration_since(start).as_secs();
                assert!(if a {
                    (10..12).contains(&elapsed)
                } else {
                    (15..20).contains(&elapsed)
                });
            }
        }
        drop(stop);
    };
    let (result, ()) = timeout(Duration::from_secs(22), async {
        let cap = market_data::storage::aggregation::capacity::Capacity::new(0);
        tokio::join!(
            fallback(&pool, &cap, &client, &base, &gate, options, rx),
            check
        )
    })
    .await
    .unwrap();
    server.abort();
    result?;
    sqlx::query("DROP SCHEMA md_retry_rest CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_rest_race() -> Result<(), Error> {
    use market_data::bybit::{gate::Gate, minutes::missing_recent, websocket::write_batch};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_rest_race; SET search_path=md_rest_race")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true")
        .execute(&mut *db)
        .await?;
    let now = minute(5).timestamp_millis() + 3000;
    let window = missing_recent(&mut db, &[1], now, Default::default())
        .await?
        .remove(0);
    drop(db);
    let writer = pool.clone();
    let app = axum::Router::new().route(
        "/v5/market/kline",
        axum::routing::get(
            move |axum::extract::Query(q): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >| async move {
                assert_eq!(q["symbol"], "A");
                assert_eq!(q["start"], minute(0).timestamp_millis().to_string());
                assert_eq!(q["end"], minute(4).timestamp_millis().to_string());
                let (tx, mut rx) = market_data::bybit::websocket::channel(1);
                tx.enqueue(vec![bar(1, 0, "101")]).unwrap();
                assert_eq!(
                    write_batch(&writer, &mut rx, 5000)
                        .await
                        .unwrap()
                        .unwrap()
                        .inserted,
                    1
                );
                let list = (0..5)
                    .map(|n| {
                        json!([
                            minute(n).timestamp_millis().to_string(),
                            "100",
                            "105",
                            "98",
                            "102",
                            "1.50",
                            "150.25"
                        ])
                    })
                    .collect::<Vec<_>>();
                axum::Json(json!({"retCode":0,"result":{"list":list}}))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = reqwest::Url::parse(&format!("http://{}", listener.local_addr()?)).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let result = window
        .repair(
            &reqwest::Client::builder().no_proxy().build().unwrap(),
            &base,
            &Gate::new(tokio::time::Instant::now()),
            &pool,
            "A",
            5000,
        )
        .await;
    server.abort();
    assert_eq!(
        result.unwrap(),
        InsertResult {
            inserted: 4,
            conflicting: 1
        }
    );
    let mut db = pool.acquire().await?;
    assert!(
        missing_recent(&mut db, &[1], now, Default::default())
            .await?
            .is_empty()
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT close::text FROM candles ORDER BY open_time LIMIT 1"
        )
        .fetch_one(&mut *db)
        .await?,
        "101"
    );
    sqlx::query("DROP SCHEMA md_rest_race CASCADE")
        .execute(&mut *db)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_rest_waits_before_locking_target() -> Result<(), Error> {
    use market_data::bybit::{gate::Gate, minutes::missing_recent};
    use sqlx::Connection;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_rest_lock; SET search_path=md_rest_lock")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true")
        .execute(&mut *db)
        .await?;
    insert_candle_batch(&mut db, &[bar(1, 0, "101")], None).await?;
    let window = missing_recent(
        &mut db,
        &[1],
        minute(5).timestamp_millis() + 3000,
        Default::default(),
    )
    .await?
    .remove(0);
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *db)
        .await?;
    drop(db);
    let mut writer = connect().await?;
    sqlx::query("SET search_path=md_rest_lock")
        .execute(&mut writer)
        .await?;
    let mut tx = writer.begin().await?;
    sqlx::query("SELECT FROM instrument_watermarks WHERE instrument_id=1 FOR UPDATE")
        .execute(&mut *tx)
        .await?;
    let app=axum::Router::new().route("/v5/market/kline",axum::routing::get(||async{
        axum::Json(json!({"retCode":0,"result":{"list":[[minute(4).timestamp_millis().to_string(),"100","105","98","102","1.50","150.25"]]}}))
    }));
    let http = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = reqwest::Url::parse(&format!("http://{}", http.local_addr()?)).unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let gate = Gate::new(tokio::time::Instant::now());
    let disable = async {
        while !sqlx::query_scalar::<_, bool>("SELECT pg_backend_pid()=ANY(pg_blocking_pids($1))")
            .bind(pid)
            .fetch_one(&mut *tx)
            .await?
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        sqlx::query("SELECT FROM collection_targets WHERE instrument_id=1 FOR UPDATE NOWAIT")
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE collection_targets SET enabled=false WHERE instrument_id=1")
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    };
    let server = tokio::spawn(async move { axum::serve(http, app).await.unwrap() });
    let result = tokio::time::timeout(std::time::Duration::from_secs(6), async {
        tokio::join!(
            window.repair(&client, &base, &gate, &pool, "A", 5000),
            disable
        )
    })
    .await;
    server.abort();
    let (repair, disabled) = result.unwrap();
    disabled?;
    assert_eq!(repair.unwrap(), InsertResult::default());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM candles")
            .fetch_one(&pool)
            .await?,
        1
    );
    sqlx::query("DROP SCHEMA md_rest_lock CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_window_edges() -> Result<(), Error> {
    use market_data::bybit::minutes::{RepairWindow, missing_recent};
    let mut db = connect().await?;
    let mut tx = db.begin().await?;
    sqlx::raw_sql("CREATE SCHEMA md_recent; SET LOCAL search_path=md_recent")
        .execute(&mut *tx)
        .await?;
    setup(&mut tx).await?;
    let rows = (0..5)
        .map(|n| bar(1, n, "100"))
        .chain([bar(2, 1, "100"), bar(2, 3, "100")])
        .collect::<Vec<_>>();
    insert_candle_batch(&mut tx, &rows, None).await?;
    let now = minute(6).timestamp_millis();
    let window = |instrument_id, start, end| RepairWindow {
        instrument_id,
        start_ms: minute(start).timestamp_millis(),
        end_ms: minute(end).timestamp_millis(),
    };
    assert_eq!(
        missing_recent(&mut tx, &[1, 2], now + 2999, Default::default()).await?,
        [window(2, 0, 4)]
    );
    assert_eq!(
        missing_recent(&mut tx, &[1, 2], now + 3000, Default::default()).await?,
        [window(1, 5, 5), window(2, 2, 5)]
    );
    insert_candle_batch(&mut tx, &[bar(1, 5, "101")], None).await?;
    assert!(
        missing_recent(&mut tx, &[1], now + 3000, Default::default())
            .await?
            .is_empty()
    );
    let options = market_data::bybit::FreshOptions {
        max_symbols: 1,
        repair_minutes: 1,
        fallback_delay_ms: 7000,
        ..Default::default()
    };
    assert!(
        missing_recent(&mut tx, &[1, 2], now, options)
            .await
            .is_err()
    );
    assert_eq!(
        missing_recent(&mut tx, &[2], now + 6999, options).await?,
        [window(2, 4, 4)]
    );
    assert_eq!(
        missing_recent(&mut tx, &[2], now + 7000, options).await?,
        [window(2, 5, 5)]
    );
    tx.rollback().await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn ws_worker_shutdown() -> Result<(), Error> {
    use futures_util::{SinkExt, StreamExt};
    use tokio::time::{Duration, timeout};
    use tokio_tungstenite::tungstenite::Message;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_ws_run; SET search_path=md_ws_run")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    sqlx::raw_sql("CREATE SEQUENCE attempts;
        CREATE FUNCTION fail_twice() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE attempt bigint := nextval('attempts');
        BEGIN
            IF current_setting('statement_timeout')::interval <> interval '1500 milliseconds' THEN
                RAISE EXCEPTION 'unexpected fresh timeout';
            END IF;
            IF attempt = 1 THEN RAISE EXCEPTION 'temporary failure' USING ERRCODE='40001'; END IF;
            IF attempt = 2 THEN PERFORM pg_sleep(3); END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER retry_batch BEFORE INSERT ON candles FOR EACH ROW EXECUTE FUNCTION fail_twice()")
        .execute(&mut *db).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true")
        .execute(&mut *db)
        .await?;
    drop(db);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", listener.local_addr()?);
    let (stop, rx) = tokio::sync::watch::channel(());
    let queue = market_data::bybit::websocket::channel(4096);
    let pressure = queue.0.pressure.clone();
    let options = market_data::bybit::FreshOptions {
        tick_ms: 100,
        max_symbols: 1,
        batch_transaction_timeout_ms: 1500,
        ..Default::default()
    };
    let cap = market_data::storage::aggregation::capacity::Capacity::with_fresh(0, 1);
    let mut wake = cap.subscribe_fresh();
    let run = market_data::bybit::websocket::worker(&pool, &cap, &url, options, rx, queue);
    let feed = async {
        assert!(
            timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err()
        );
        sqlx::query("UPDATE collection_targets SET enabled=false WHERE instrument_id=2")
            .execute(&pool)
            .await
            .unwrap();
        let (socket, _) = timeout(Duration::from_secs(1), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        let request: serde_json::Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(request["args"], json!(["kline.1.A"]));
        ws.send(Message::text(
            r#"{"op":"subscribe","req_id":"closed-1m","success":true}"#,
        ))
        .await
        .unwrap();
        let start = (Utc::now().timestamp() / 60 - 3) * 60000;
        let frame = |start: i64| {
            Message::text(json!({"topic":"kline.1.A","data":[{"confirm":true,"interval":"1","start":start,"end":start+59999,"open":"100","high":"105","low":"98","close":"101","volume":"1.50","turnover":"150.25"}]}).to_string())
        };
        ws.send(frame(start)).await.unwrap();
        while pressure.allows_history() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        while !pressure.allows_history() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            sqlx::query_as::<_, (i64, i64)>(
                "SELECT last_value,(SELECT count(*) FROM candles) FROM attempts"
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            (2, 0)
        );
        assert!(!wake.has_changed().unwrap());
        ws.send(frame(start + 60000)).await.unwrap();
        wake.changed().await.unwrap();
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM candles WHERE instrument_id=1 AND close=101 AND open_time=$1)",
        )
        .bind(DateTime::<Utc>::from_timestamp_millis(start + 60000).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let app = axum::Router::new().route(
            "/v5/market/kline",
            axum::routing::get(
                move |axum::extract::Query(q): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    let mut list = Vec::new();
                    if q["symbol"] == "A" {
                        for ts in [start + 60000, start] {
                            list.push(json!([
                                ts.to_string(),
                                "100",
                                "105",
                                "98",
                                "102",
                                "1.50",
                                "150.25"
                            ]));
                        }
                    }
                    axum::Json(json!({"retCode":0,"result":{"list":list}}))
                },
            ),
        );
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = reqwest::Url::parse(&format!("http://{}", http.local_addr().unwrap())).unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let gate = market_data::bybit::gate::Gate::new(tokio::time::Instant::now());
        let (halt, done) = tokio::sync::watch::channel(());
        let check = async {
            while !sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM candles WHERE instrument_id=1 AND open_time=$1 AND close=102)")
                .bind(DateTime::<Utc>::from_timestamp_millis(start).unwrap()).fetch_one(&pool).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            drop(halt);
        };
        tokio::select! {
            result = axum::serve(http,app) => panic!("REST fixture stopped: {result:?}"),
            result = async {tokio::join!(market_data::bybit::minutes::fallback(&pool,&cap,&client,&base,&gate,options,done),check)} => result.0.unwrap(),
        }
        assert!(wake.has_changed().unwrap());
        wake.borrow_and_update();
        let duplicate = Observation {
            open_time: DateTime::<Utc>::from_timestamp_millis(start + 60000).unwrap(),
            ..bar(1, 1, "101")
        };
        let result =
            insert_candle_batch(&mut pool.acquire().await.unwrap(), &[duplicate], Some(1500))
                .await
                .unwrap();
        assert_eq!((result.inserted, result.conflicting), (0, 0));
        cap.inserted(&result);
        assert!(!wake.has_changed().unwrap());
        assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>("SELECT count(*), count(*) FILTER (WHERE open_time=$1 AND close=101), (SELECT count(*) FROM candle_conflicts) FROM candles WHERE instrument_id=1")
            .bind(DateTime::<Utc>::from_timestamp_millis(start+60000).unwrap()).fetch_one(&pool).await.unwrap(),(2,1,1));
        drop(stop);
        assert!(ws.next().await.is_none_or(|frame| frame.is_err()));
    };
    let (result, ()) = timeout(Duration::from_secs(5), async { tokio::join!(run, feed) })
        .await
        .unwrap();
    result?;
    sqlx::query("DROP SCHEMA md_ws_run CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn ws_membership() -> Result<(), Error> {
    use futures_util::StreamExt;
    use market_data::bybit::websocket::Subscriptions;
    use tokio::time::{Duration, timeout};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_ws_members; SET search_path=md_ws_members")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    sqlx::query("UPDATE collection_targets SET enabled=true")
        .execute(&mut *db)
        .await?;
    drop(db);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", listener.local_addr()?);
    let (tx, _rx) = market_data::bybit::websocket::channel(2);
    let mut subscriptions = Subscriptions::default();
    let wait = Duration::from_secs(3);
    let options = market_data::bybit::FreshOptions {
        max_symbols: 2,
        ws_shard_symbols: 1,
        ..Default::default()
    };
    subscriptions
        .refresh(&pool, &url, options, || 0, &tx)
        .await?;
    let mut sockets = std::collections::HashMap::new();
    for _ in 0..2 {
        let (tcp, _) = timeout(wait, listener.accept()).await.unwrap()?;
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        let msg = timeout(wait, ws.next()).await.unwrap().unwrap().unwrap();
        let req: Value = serde_json::from_slice(&msg.into_data()).unwrap();
        sockets.insert(req["args"][0].as_str().unwrap().to_owned(), ws);
    }
    assert!(
        subscriptions
            .refresh(
                &pool,
                &url,
                market_data::bybit::FreshOptions {
                    max_symbols: 1,
                    ..options
                },
                || 0,
                &tx
            )
            .await
            .is_err()
    );
    sqlx::query("UPDATE collection_targets SET enabled=false WHERE instrument_id=2")
        .execute(&pool)
        .await?;
    subscriptions
        .refresh(&pool, &url, options, || 0, &tx)
        .await?;
    let mut a = sockets.remove("kline.1.A").unwrap();
    let mut b = sockets.remove("kline.1.B").unwrap();
    assert!(
        timeout(wait, b.next())
            .await
            .unwrap()
            .is_none_or(|frame| frame.is_err())
    );
    assert!(timeout(Duration::from_millis(100), a.next()).await.is_err());
    drop(subscriptions);
    assert!(
        timeout(wait, a.next())
            .await
            .unwrap()
            .is_none_or(|frame| frame.is_err())
    );
    sqlx::query("DROP SCHEMA md_ws_members CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn ws_batch_replay() -> Result<(), Error> {
    use futures_util::{SinkExt, StreamExt};
    use market_data::bybit::websocket::{maintain, write_batch};
    use tokio_tungstenite::tungstenite::Message;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await?;
    let mut db = pool.acquire().await?;
    sqlx::raw_sql("CREATE SCHEMA md_ws_batch; SET search_path=md_ws_batch")
        .execute(&mut *db)
        .await?;
    setup(&mut db).await?;
    drop(db);
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", server.local_addr()?);
    let (tx, mut rx) = market_data::bybit::websocket::channel(4);
    let pressure = tx.pressure.clone();
    sqlx::raw_sql("CREATE SEQUENCE attempts;
        CREATE FUNCTION fail_once() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            CASE nextval('attempts')
                WHEN 1 THEN RAISE EXCEPTION 'temporary failure' USING ERRCODE='40001';
                WHEN 2 THEN PERFORM pg_sleep(1.5);
                ELSE NULL;
            END CASE;
            RETURN NEW;
        END $$;
        CREATE TRIGGER retry_batch BEFORE INSERT ON candles FOR EACH ROW EXECUTE FUNCTION fail_once()")
        .execute(&pool).await?;
    let client = tokio::spawn(async move {
        maintain(
            &url,
            &std::collections::HashMap::from([("A".into(), 1), ("B".into(), 2)]),
            || minute(1).timestamp_millis(),
            &tx,
            256 * 1024,
        )
        .await
    });
    let mut ws = tokio_tungstenite::accept_async(server.accept().await?.0)
        .await
        .unwrap();
    ws.next().await.unwrap().unwrap();
    ws.send(Message::text(
        r#"{"op":"subscribe","req_id":"closed-1m","success":true}"#,
    ))
    .await
    .unwrap();
    let start = minute(0).timestamp_millis();
    let price = "100.000000000000000001";
    for (round, inserted) in [2, 0].into_iter().enumerate() {
        for (symbol, close) in [("A", price), ("B", if round == 0 { "101" } else { "102" })] {
            ws.send(Message::text(json!({"topic":format!("kline.1.{symbol}"),"data":[{"confirm":true,"interval":"1","start":start,"end":start+59999,"open":"100","high":"105","low":"98","close":close,"volume":"1.50","turnover":"150.25"}]}).to_string())).await.unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while rx.len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let write = write_batch(&pool, &mut rx, 5000);
        tokio::pin!(write);
        if round == 0 {
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(1100), &mut write)
                    .await
                    .is_err()
            );
            assert!(!pressure.allows_history());
        }
        assert_eq!(
            write.await?,
            Some(InsertResult {
                inserted,
                conflicting: round
            })
        );
        assert!(pressure.allows_history());
        if round == 0 {
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT last_value FROM attempts")
                    .fetch_one(&pool)
                    .await?,
                3
            );
        }
    }
    drop(rx);
    assert_eq!(client.await.unwrap(), Ok(()));
    let stored =
        sqlx::query_scalar::<_, String>("SELECT close::text FROM candles ORDER BY instrument_id")
            .fetch_all(&pool)
            .await?;
    assert_eq!(stored, [price, "101"]);
    // Keep the shared partition creation lock outside the queue age assertion.
    sqlx::query("CREATE TABLE IF NOT EXISTS candles_2024_07 PARTITION OF candles FOR VALUES FROM ('2024-07-01') TO ('2024-08-01')")
        .execute(&pool).await?;
    let options = market_data::bybit::FreshOptions {
        batch_max_rows: 2,
        ..Default::default()
    };
    let (tx, mut rx) = market_data::bybit::websocket::configured_channel(3, options);
    let rows = |n| (1..=n).map(|i| bar(1, i, "101")).collect();
    assert!(tx.enqueue(rows(4)).is_err());
    assert!(rx.is_empty());
    tx.enqueue(rows(3)).unwrap();
    assert!(!tx.pressure.allows_history());
    assert_eq!(
        write_batch(&pool, &mut rx, 5000).await?.unwrap().inserted,
        2
    );
    assert!(tx.pressure.allows_history());
    tx.enqueue(rows(3)).unwrap();
    assert_eq!(rx.len(), 3);
    drop(tx);
    assert_eq!(
        write_batch(&pool, &mut rx, 5000).await?.unwrap().inserted,
        1
    );
    assert_eq!(
        write_batch(&pool, &mut rx, 5000).await?.unwrap().inserted,
        0
    );
    assert!(write_batch(&pool, &mut rx, 5000).await?.is_none());
    let size = json!({"openTime":"2024-07-01T00:00:00.000Z","open":"100","high":"105","low":"98","close":"101","volume":"1.50","quoteTurnover":"150.25"}).to_string().len();
    for (n, limit, inserted) in [(4, size * 2, 2), (6, size * 2 - 1, 1)] {
        let (tx, mut rx) = market_data::bybit::websocket::configured_channel(
            4,
            market_data::bybit::FreshOptions {
                batch_max_bytes: limit,
                ..Default::default()
            },
        );
        tx.enqueue(vec![bar(1, n, "101"), bar(1, n + 1, "101")])
            .unwrap();
        assert_eq!(
            write_batch(&pool, &mut rx, 5000).await?.unwrap().inserted,
            inserted
        );
        if inserted == 1 {
            tx.enqueue(vec![bar(1, n + 1, "101"), bar(1, n + 1, "102")])
                .unwrap();
            assert_eq!(rx.len(), 2);
            drop(tx);
            assert_eq!(
                write_batch(&pool, &mut rx, 5000).await?.unwrap().inserted,
                1
            );
            assert_eq!(
                write_batch(&pool, &mut rx, 5000)
                    .await?
                    .unwrap()
                    .conflicting,
                1
            );
            assert_eq!(
                sqlx::query_scalar::<_, String>(
                    "SELECT close::text FROM candles WHERE instrument_id=1 AND open_time=$1"
                )
                .bind(minute(n + 1))
                .fetch_one(&pool)
                .await?,
                "101"
            );
        }
        assert!(rx.is_empty());
    }
    let (tx, rx) = market_data::bybit::websocket::configured_channel(
        1,
        market_data::bybit::FreshOptions {
            batch_max_bytes: size - 1,
            ..Default::default()
        },
    );
    assert!(tx.enqueue(vec![bar(1, 8, "101")]).is_err());
    assert!(rx.is_empty());
    tx.enqueue(vec![bar(1, 8, "99")]).unwrap();
    sqlx::query("DROP SCHEMA md_ws_batch CASCADE")
        .execute(&pool)
        .await?;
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
    with_connections(concurrent).await
}

async fn with_connections(
    test: impl AsyncFnOnce(&mut PgConnection, &mut PgConnection) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut db = connect().await?;
    let mut other = connect().await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut db)
        .await?;
    let schema = format!("md_concurrent_{pid}");
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&mut db)
        .await?;
    for conn in [&mut db, &mut other] {
        sqlx::query(&format!("SET search_path={schema}"))
            .execute(conn)
            .await?;
    }
    setup(&mut db).await?;
    let result = test(&mut db, &mut other).await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&mut db)
        .await?;
    result
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn catalog_refresh() -> Result<(), Error> {
    use market_data::storage::instruments::ensure_instruments;
    with_connections(async |db,other| {
        assert!(ensure_instruments(db,"empty","linear",&[]).await?.is_empty());
        let symbols=[String::from("ZUSDT"),String::from("AUSDT"),String::from("ZUSDT")];
        let (a,b)=tokio::try_join!(ensure_instruments(db,"catalog","linear",&symbols),ensure_instruments(other,"catalog","linear",&symbols))?;
        assert_eq!(a,b);
        assert_eq!(a.len(),2);
        assert_eq!(a[0].symbol,"AUSDT");
        assert_eq!(a[1].status,"active");
        let id=a[0].id;
        sqlx::query("UPDATE instruments SET status='delisted',delisted_at=to_timestamp(60) WHERE id=$1").bind(id).execute(&mut *db).await?;
        sqlx::query("INSERT INTO collection_targets(instrument_id,enabled) VALUES($1,false)").bind(id).execute(&mut *db).await?;
        let refreshed=ensure_instruments(db,"catalog","linear",&symbols).await?;
        assert_eq!(refreshed[0].id,id);
        assert_eq!(refreshed[0].status,"delisted");
        assert!(sqlx::query_scalar::<_,bool>("SELECT NOT enabled AND delisted_at=to_timestamp(60) FROM instruments JOIN collection_targets ON instrument_id=id WHERE id=$1").bind(id).fetch_one(&mut *db).await?);
        assert_ne!(ensure_instruments(db,"catalog","spot",&symbols).await?[0].id,id);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn bybit_cooldown_restart() -> Result<(), Error> {
    use market_data::bybit::gate::{Gate, Priority};
    use tokio::time::{Duration, Instant, timeout};
    with_connections(async |db,other| {
        let short=Gate::restore(db,Default::default()).await?;
        let long=Gate::restore(other,Default::default()).await?;
        let start=Instant::now();
        tokio::try_join!(short.persist_throttle(&mut *db,start+Duration::from_secs(1),false),long.persist_throttle(&mut *other,start,true))?;
        short.persist_throttle(&mut *db,start+Duration::from_secs(2),false).await?;
        let iso:String=sqlx::query_scalar("SELECT value->>'cooldownUntilIso' FROM service_state WHERE key='bybit_gate'").fetch_one(&mut *other).await?;
        assert_eq!(iso.len(),24);
        assert!(iso.ends_with('Z'));
        assert!(chrono::DateTime::parse_from_rfc3339(&iso).unwrap()>chrono::Utc::now()+chrono::TimeDelta::seconds(590));
        let restored=Gate::restore(db,Default::default()).await?;
        assert!(timeout(Duration::from_millis(25),restored.acquire(Priority::Fresh)).await.is_err());
        sqlx::query(r#"UPDATE service_state SET value='{"cooldownUntilIso":"2020-01-01T00:00:00.000Z"}' WHERE key='bybit_gate'"#).execute(&mut *other).await?;
        let expired=Gate::restore(db,Default::default()).await?;
        drop(timeout(Duration::from_secs(1),expired.acquire(Priority::History)).await.unwrap().unwrap());
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn exclusive_history_claim() -> Result<(), Error> {
    use market_data::storage::backfill::{Claim, claim_backfill};
    with_connections(async |db,other| {
        sqlx::query("INSERT INTO backfill_jobs(instrument_id,from_ts,to_ts,requested_by,status,checkpoint_ts) VALUES
            (1,to_timestamp(0),to_timestamp(120),'{}','cancel_requested',NULL),
            (2,to_timestamp(0),to_timestamp(180),ARRAY['owner'],'queued',to_timestamp(60))").execute(&mut *db).await?;
        assert_eq!(claim_backfill(db,false).await?,Some(Claim::Cancelled(1)));
        assert_eq!(claim_backfill(db,false).await?,None);
        let (a,b)=tokio::try_join!(claim_backfill(db,true),claim_backfill(other,true))?;
        assert_ne!(a.is_some(),b.is_some());
        assert_eq!(a.or(b),Some(Claim::Running{id:2,instrument_id:2,symbol:"B".into(),next:chrono::DateTime::from_timestamp(120,0).unwrap(),end:chrono::DateTime::from_timestamp(180,0).unwrap()}));
        assert_eq!(claim_backfill(db,true).await?,None);
        assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM backfill_jobs ORDER BY id").fetch_all(db).await?,["cancelled","running"]);
        Ok(())
    }).await
}

async fn concurrent(db: &mut PgConnection, other: &mut PgConnection) -> Result<(), Error> {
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

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn pages_and_guards_share_a_snapshot() -> Result<(), Error> {
    with_connections(read_during_insert).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn resumable_summary() -> Result<(), Error> {
    with_connections(check_summary).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn backfill_admission() -> Result<(), Error> {
    with_connections(check_admission).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn backfill_missing_ranges() -> Result<(), Error> {
    use market_data::storage::backfill::missing_ranges;
    with_connections(async |db,other| {
        assert_eq!(missing_ranges(db,1,minute(0),minute(1439)).await?,[(minute(0),minute(1439))]);
        assert!(missing_ranges(db,1,minute(0),minute(1440)).await.is_err());
        insert_candle_batch(other,&[bar(1,1,"100"),bar(1,4,"100"),bar(1,1438,"100"),bar(2,0,"100")],None).await?;
        sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,source) VALUES(1,$1,$2,'test'),(1,$2,$3,'test')")
            .bind(minute(3)).bind(minute(4)).bind(minute(6)).execute(&mut *other).await?;
        assert_eq!(missing_ranges(db,1,minute(0),minute(1439)).await?,[
            (minute(0),minute(0)),(minute(2),minute(2)),(minute(7),minute(1437)),(minute(1439),minute(1439))]);
        assert!(missing_ranges(db,1,minute(4),minute(5)).await?.is_empty());
        insert_candle_batch(other,&[bar(1,2,"100")],None).await?;
        assert!(missing_ranges(db,1,minute(1),minute(6)).await?.is_empty());
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn download_day() -> Result<(), Error> {
    use axum::{Json, Router, extract::Query, response::IntoResponse, routing::get};
    use market_data::{backfill::download_chunk, bybit::gate::Gate};
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await?;
        sqlx::query(&format!("SET search_path={schema}")).execute(&pool).await?;
        insert_candle_batch(db,&[bar(1,1,"101")],None).await?;
        sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,source) VALUES(1,$1,$2,'repair')").bind(minute(2)).bind(minute(1437)).execute(&mut *db).await?;
        let calls=Arc::new(AtomicUsize::new(0));let counter=calls.clone();
        let app=Router::new().route("/v5/market/kline",get(move |Query(q):Query<HashMap<String,String>>|{
            let n=counter.fetch_add(1,Ordering::Relaxed);
            async move {
                if n>=3 {return Json(json!({"retCode":0,"result":{"list":[]}})).into_response();}
                let (a,b)=if n==0{(0,0)}else{(1438,1439)};
                assert_eq!(q["start"],minute(a).timestamp_millis().to_string());
                assert_eq!(q["end"],minute(b).timestamp_millis().to_string());
                if n==1{return reqwest::StatusCode::FORBIDDEN.into_response();}
                Json(json!({"retCode":0,"result":{"list":[[q["start"],"100","105","98","100.00000000000000001","1","100"]]}})).into_response()
            }
        }));
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base=reqwest::Url::parse(&format!("http://{}",listener.local_addr().unwrap())).unwrap();
        let server=tokio::spawn(async move{axum::serve(listener,app).await.unwrap()});
        let gate=Gate::new(tokio::time::Instant::now());let client=reqwest::Client::builder().no_proxy().build().unwrap();
        let run=|range|download_chunk(&pool,&client,&base,&gate,1,"A",range);
        let day=(minute(0),minute(1439));
        assert!(matches!(run(day).await,Err(market_data::bybit::ListingError::Transport(e)) if e.status()==Some(reqwest::StatusCode::FORBIDDEN)));
        assert_eq!(market_data::storage::backfill::missing_ranges(db,1,day.0,day.1).await?,[(minute(1438),minute(1439))]);
        for _ in 0..2 {assert_eq!(run(day).await.unwrap(),None);}
        assert_eq!(calls.load(Ordering::Relaxed),3);
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM candles WHERE close=100.00000000000000001").fetch_one(&mut *db).await?,2);
        assert_eq!(sqlx::query_scalar::<_,DateTime<Utc>>("SELECT from_ts FROM gap_verifications WHERE source='download'").fetch_all(&mut *db).await?,[minute(1439)]);
        let now=DateTime::from_timestamp(Utc::now().timestamp()/60*60,0).unwrap();
        assert_eq!(run((now-TimeDelta::minutes(1),now-TimeDelta::minutes(1))).await.unwrap(),Some(now-TimeDelta::minutes(1)));
        use market_data::backfill::run_once;
        let recent=now-TimeDelta::minutes(1);
        sqlx::query("UPDATE collection_targets SET tail_next_ts=$1 WHERE instrument_id=1").bind(recent).execute(&mut *db).await?;
        sqlx::query("INSERT INTO backfill_jobs(instrument_id,from_ts,to_ts,requested_by) VALUES(1,$1,$2,ARRAY['manual']),(1,$3,$3,ARRAY['continuous'])").bind(minute(0)).bind(minute(1440)).bind(recent).execute(&mut *db).await?;
        let checks=std::cell::Cell::new(0);
        assert!(!run_once(&pool,&client,&base,&gate,||{checks.set(checks.get()+1);checks.get()<=2}).await?);
        let state=async ||sqlx::query_as::<_,(String,DateTime<Utc>)>("SELECT status,checkpoint_ts FROM backfill_jobs WHERE id=1").fetch_one(&pool).await;
        assert_eq!(state().await?,("queued".into(),minute(1439)));
        assert!(run_once(&pool,&client,&base,&gate,||true).await?);
        assert_eq!(state().await?,("done".into(),minute(1440)));
        assert!(run_once(&pool,&client,&base,&gate,||true).await?);
        assert_eq!(calls.load(Ordering::Relaxed),6);
        sqlx::query("UPDATE backfill_jobs SET status='queued' WHERE id=2").execute(&pool).await?;
        assert!(run_once(&pool,&client,&base,&gate,||true).await?);
        assert_eq!(calls.load(Ordering::Relaxed),6);
        assert_eq!(sqlx::query_scalar::<_,DateTime<Utc>>("SELECT tail_next_ts FROM collection_targets WHERE instrument_id=1").fetch_one(&pool).await?,recent);
        sqlx::query("UPDATE backfill_jobs SET status='cancel_requested',requested_by='{}' WHERE id=2").execute(&pool).await?;
        assert!(run_once(&pool,&client,&base,&gate,||false).await?);
        assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM backfill_jobs WHERE id=2").fetch_one(&pool).await?,"cancelled");
        server.abort();let _=server.await;pool.close().await;Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn backfill_recovery_and_failures() -> Result<(), Error> {
    use axum::{Json, Router, extract::Query, response::IntoResponse, routing::get};
    use market_data::{
        backfill::{recover_running, run_once},
        bybit::gate::Gate,
    };
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await?;
        sqlx::query(&format!("SET search_path={schema}")).execute(&pool).await?;
        sqlx::query("INSERT INTO backfill_jobs(instrument_id,from_ts,to_ts,checkpoint_ts,requested_by,status) VALUES
            (1,$1,$3,$2,ARRAY['manual'],'running'),(2,$1,$3,$2,ARRAY['manual'],'queued'),
            (1,$1,$3,$3,ARRAY['manual'],'done'),(2,$1,$3,NULL,'{}','cancelled')")
            .bind(minute(0)).bind(minute(1)).bind(minute(2)).execute(&pool).await?;
        assert_eq!(recover_running(&pool).await?,1);
        assert_eq!(recover_running(&pool).await?,0);
        let calls=Arc::new(AtomicUsize::new(0));let counter=calls.clone();
        let cancel=pool.clone();
        let app=Router::new().route("/v5/market/kline",get(move |Query(q):Query<HashMap<String,String>>|{
            let cancel=cancel.clone();let n=counter.fetch_add(1,Ordering::Relaxed);
            async move {
                assert_eq!(q["start"],minute(2).timestamp_millis().to_string());
                if n==0 {
                    let result=sqlx::query("UPDATE backfill_jobs SET status='cancel_requested',requested_by='{}' WHERE id=1 AND status='running'").execute(&cancel).await.unwrap();
                    assert_eq!(result.rows_affected(),1);
                    return Json(json!({"retCode":0,"result":{"list":[]}})).into_response();
                }
                reqwest::StatusCode::FORBIDDEN.into_response()
            }
        }));
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base=reqwest::Url::parse(&format!("http://{}",listener.local_addr().unwrap())).unwrap();
        let server=tokio::spawn(async move{axum::serve(listener,app).await.unwrap()});
        let gate=Gate::new(tokio::time::Instant::now());let client=reqwest::Client::builder().no_proxy().build().unwrap();
        for expected in [true,true,false]{assert_eq!(run_once(&pool,&client,&base,&gate,||true).await?,expected);}
        assert_eq!(calls.load(Ordering::Relaxed),5);
        assert_eq!(recover_running(&pool).await?,0);
        assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM backfill_jobs ORDER BY id").fetch_all(&pool).await?,["cancelled","failed","done","cancelled"]);
        assert!(sqlx::query_scalar::<_,bool>("SELECT bool_and(checkpoint_ts=$1 AND (error IS NOT NULL)=(id=2)) FROM backfill_jobs WHERE id IN (1,2)").bind(minute(1)).fetch_one(&pool).await?);
        server.abort();let _=server.await;pool.close().await;Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn background_history() -> Result<(), Error> {
    use axum::{Json, Router, routing::get};
    use market_data::{backfill, bybit::gate::Gate};
    use tokio::time::{Duration, Instant, timeout};
    with_connections(async |db, _| {
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(&mut *db)
            .await?;
        let options = std::env::var("TEST_DATABASE_URL")
            .unwrap()
            .parse::<sqlx::postgres::PgConnectOptions>()?
            .options([("search_path", schema.as_str())]);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(3)
            .connect_with(options)
            .await?;
        sqlx::query(
            "INSERT INTO backfill_jobs(instrument_id,from_ts,to_ts,requested_by,status) VALUES
            (1,$1,$1,ARRAY['manual'],'running'),(2,$1,$1,ARRAY['manual'],'queued')",
        )
        .bind(minute(1))
        .execute(&mut *db)
        .await?;
        let owner = backfill::start(&pool).await?;
        assert!(matches!(
            backfill::start(&pool).await,
            Err(Error::Protocol(_))
        ));
        let seen = std::sync::Arc::new(tokio::sync::Notify::new());
        let notify = seen.clone();
        let app = Router::new().route(
            "/v5/market/kline",
            get(
                move |axum::extract::Query(q): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    if q["symbol"] == "B" {
                        notify.notify_one();
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                    Json(json!({"retCode":0,"result":{"list":[]}}))
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base =
            reqwest::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let gate = Gate::new(Instant::now());
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let (stop, rx) = tokio::sync::watch::channel(());
        let (result, ()) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                async {
                    let mut owner = owner;
                    backfill::worker(
                        &pool,
                        &client,
                        &base,
                        &gate,
                        &mut owner,
                        rx,
                        &Default::default(),
                    )
                    .await?;
                    owner.close().await
                },
                async {
                    seen.notified().await;
                    gate.stop();
                    drop(stop);
                }
            )
        })
        .await
        .unwrap();
        result?;
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM backfill_jobs ORDER BY id")
                .fetch_all(&pool)
                .await?,
            ["done", "queued"]
        );
        backfill::start(&pool).await?.close().await?;
        server.abort();
        let _ = server.await;
        pool.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_pages() -> Result<(), Error> {
    use market_data::storage::backfill::{Limits, dispatch_plan};
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await?;
        sqlx::raw_sql("INSERT INTO instruments(exchange_id,category,symbol) SELECT 1,'linear','PAGE'||n FROM generate_series(1,67) n;
        INSERT INTO backfill_plans(from_ts,to_ts,requested_by,workflow_version) SELECT to_timestamp(0),to_timestamp(60),'test',v FROM (VALUES(1),(1),(0)) t(v);
        INSERT INTO backfill_plan_items(plan_id,instrument_id) SELECT CASE WHEN id<=67 THEN 1 WHEN id=68 THEN 2 ELSE 3 END,id FROM instruments WHERE symbol LIKE 'PAGE%' ORDER BY id").execute(&pool).await?;
        let count=||async {sqlx::query_scalar::<_,i64>("SELECT count(*) FROM backfill_jobs").fetch_one(&pool).await};
        let limits=Limits{jobs:64,..Default::default()};
        dispatch_plan(&pool,None,limits).await?;
        assert_eq!(count().await?,64);
        dispatch_plan(&pool,None,limits).await?;
        assert_eq!(count().await?,64);
        sqlx::raw_sql("UPDATE backfill_plans SET status='cancelled' WHERE id=2; UPDATE backfill_jobs SET status='done'").execute(&pool).await?;
        dispatch_plan(&pool,None,limits).await?;
        assert_eq!(count().await?,66);
        assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM backfill_plans ORDER BY id").fetch_all(&pool).await?,["completed","cancelled","completed"]);
        pool.close().await;Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn repair_publish() -> Result<(), Error> {
    use market_data::storage::aggregation::{
        Limits, PageError, RepairPlan, claim_repair, process_repair,
    };
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        insert_candle_batch(db,&[bar(1,1,"101"),bar(1,7,"102")],None).await?;
        let generation=sqlx::query_scalar("UPDATE aggregation_dirty SET spans=int8multirange(int8range($1,$2),int8range($3,$4)) RETURNING generation").bind(at(2)).bind(at(10)).bind(at(15)).bind(at(16)).fetch_one(&mut *db).await?;
        let plan=RepairPlan{instrument:1,generation,dirty_from:at(2),from:at(2),to:at(10),frames:vec!["5m".into()]};
        assert!(plan.enqueue(db,Limits::default()).await?);
        let job=claim_repair(db,true,30000).await?.unwrap();
        process_repair(db,&job,1,at(16)).await.unwrap();
        assert!(sqlx::query_scalar::<_,bool>("SELECT j.status='queued' AND j.cursor_unix=$1 AND f.from_unix=$2 AND f.to_unix=$3 AND lower(d.spans)=$1 FROM aggregation_jobs j JOIN aggregation_fences f ON j.id=f.job_id JOIN aggregation_dirty d ON j.instrument_id=d.instrument_id").bind(at(2)).bind(at(1)).bind(at(10)).fetch_one(&mut *other).await?);
        let job=claim_repair(other,true,30000).await?.unwrap();
        sqlx::query("ALTER TABLE aggregation_dirty ADD CONSTRAINT reject_ack CHECK(false) NOT VALID").execute(&mut *db).await?;
        assert!(matches!(process_repair(other,&job,10,at(16)).await,Err(PageError::Database(Error::Database(e))) if e.constraint()==Some("reject_ack")));
        assert!(sqlx::query_scalar::<_,bool>("SELECT lower(spans)=$1 AND NOT EXISTS(SELECT FROM aggregated_candles) FROM aggregation_dirty").bind(at(2)).fetch_one(&mut *db).await?);
        sqlx::query("ALTER TABLE aggregation_dirty DROP CONSTRAINT reject_ack").execute(&mut *db).await?;
        process_repair(other,&job,10,at(16)).await.unwrap();
        assert!(sqlx::query_scalar::<_,bool>("SELECT spans=int8multirange(int8range($1,$2)) AND NOT EXISTS(SELECT FROM aggregation_jobs) AND NOT EXISTS(SELECT FROM aggregation_fences) AND (SELECT count(*) FROM aggregated_candles)=2 FROM aggregation_dirty").bind(at(15)).bind(at(16)).fetch_one(db).await?);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn repair_fence() -> Result<(), Error> {
    use market_data::storage::aggregation::{
        Limits, PageError, RepairPlan, claim_repair, read_repair_page,
    };
    for late in [1, 9] {
        with_connections(async |db,other| {
            let lo=minute(1).timestamp();
            let generation=sqlx::query_scalar("INSERT INTO aggregation_dirty(instrument_id,spans) VALUES(1,int8multirange(int8range($1,$2))) RETURNING generation").bind(lo+60).bind(lo+540).fetch_one(&mut *db).await?;
            let plan=RepairPlan{instrument:1,generation,dirty_from:lo+60,from:lo+60,to:lo+540,frames:vec!["5m".into()]};
            assert!(plan.enqueue(db,Limits::default()).await?);
            // Resume at the second bucket without any retained accumulators.
            sqlx::query("UPDATE aggregation_jobs SET cursor_unix=$1 WHERE kind='repair'").bind(lo+300).execute(&mut *db).await?;
            let job=claim_repair(db,true,30000).await?.unwrap();
            assert!(claim_repair(other,true,30000).await?.is_none());
            let page=read_repair_page(db,&job,lo+420,10).await.unwrap();
            assert_eq!(page.through,lo+420);
            insert_candle_batch(other,&[bar(1,late,"102")],None).await?;
            assert!(matches!(page.fence.publication(db).await,Err(PageError::SourceChanged)));
            Ok(())
        }).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn repair_selection() -> Result<(), Error> {
    use market_data::storage::aggregation::{
        PageError, claim_repair, plan_repair, process_repair, run_repair_once,
    };
    with_connections(async |db,other| {
        let lo=minute(1).timestamp();
        let end=lo+90000;
        sqlx::query("INSERT INTO aggregation_dirty(instrument_id,spans) VALUES(1,int8multirange(int8range($1,$2)))").bind(lo-60).bind(end).execute(&mut *db).await?;
        assert!(plan_repair(db,0,end).await?.unwrap().frames.is_empty());
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,status)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['2m','5m'],$1,$2,$1,$2,$2,epoch,'done' FROM candle_source_identity WHERE id=1").bind(lo).bind(lo+300).execute(&mut *db).await?;
        sqlx::query("INSERT INTO aggregated_candles(instrument_id,timeframe,open_time_unix,end_time_unix,real_minutes,expected_minutes,quality,provenance)
            SELECT 1,tf,$1::bigint+delta,$1::bigint+delta+width,0,width/60,'{}',jsonb_build_object('sourceThroughUnix',$1::bigint+300)
            FROM (VALUES ('2m',0,120),('2m',240,120),('5m',0,300)) b(tf,delta,width)").bind(lo).execute(&mut *db).await?;
        let plan=plan_repair(db,0,end).await?.unwrap();
        assert_eq!((plan.dirty_from,plan.from,plan.to),(lo-60,lo,lo+86400));
        assert_eq!(plan.frames,["2m"]);
        use market_data::storage::aggregation::Limits;
        let limits=Limits::default();
        let owner_pid: i32=sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *db).await?;
        assert!(!plan.enqueue(db,Limits{bytes:1,..limits}).await?);
        // The worker can pause under WS pressure without another query to flush SQLx's rollback.
        let held="SELECT EXISTS(SELECT FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND objid=716243921 AND granted)";
        assert!(!sqlx::query_scalar::<_,bool>(held).bind(owner_pid).fetch_one(&mut *other).await?, "repair refusal retained admission lock");
        sqlx::query("UPDATE aggregation_jobs SET status='queued' WHERE kind='history'").execute(&mut *db).await?;
        assert!(!plan.enqueue(db,Limits{jobs:1,..limits}).await?);
        let (fresh, _rx)=market_data::bybit::websocket::configured_channel(64,Default::default());
        for i in 1..=64 {
            fresh.enqueue(vec![bar(1,i,"101")]).unwrap();
        }
        assert!(!fresh.pressure.allows_history());
        assert!(!sqlx::query_scalar::<_,bool>(held).bind(owner_pid).fetch_one(&mut *other).await?, "full queue retained admission lock during WS pressure");
        sqlx::query("UPDATE aggregation_jobs SET status='done' WHERE kind='history'").execute(&mut *db).await?;
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT lower(spans) FROM aggregation_dirty").fetch_one(&mut *db).await?,lo-60);
        assert!(plan.enqueue(db,limits).await?);
        let stale=claim_repair(db,true,30000).await?.unwrap();
        sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE kind='repair'").execute(&mut *other).await?;
        let owner=claim_repair(other,true,30000).await?.unwrap();
        assert!(matches!(process_repair(db,&stale,10,end).await,Err(PageError::OwnershipLost)));
        insert_candle_batch(db,&[bar(1,3,"102")],None).await?;
        assert!(matches!(process_repair(other,&owner,10,end).await,Err(PageError::SourceChanged)));
        // Flush SQLx's queued rollback on the lease owner's connection first.
        sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE kind='repair'").execute(&mut *other).await?;
        assert!(run_repair_once(db,true,30000,10,end).await.unwrap());
        assert!(!plan.enqueue(db,limits).await?);
        let next=plan_repair(db,0,end).await?.unwrap();
        assert_eq!(next.frames,["2m","5m"]);
        assert!(next.enqueue(db,limits).await?);
        assert!(!next.enqueue(db,limits).await?);
        assert_eq!(sqlx::query_scalar::<_,bool>("SELECT j.source_generation=f.generation AND f.from_unix=$1 AND f.to_unix=$2 AND j.status='queued'
            AND (j.checkpoint->>'ackTo')::bigint=$2 AND d.spans=int8multirange(int8range($1,$3)) FROM aggregation_jobs j JOIN aggregation_fences f ON f.job_id=j.id JOIN aggregation_dirty d ON d.instrument_id=j.instrument_id WHERE j.kind='repair'").bind(lo).bind(lo+86400).bind(end).fetch_all(&mut *db).await?,[true]);
        sqlx::query("UPDATE aggregation_jobs SET source_epoch=gen_random_uuid() WHERE kind='repair'").execute(&mut *db).await?;
        assert!(matches!(run_repair_once(db,true,30000,10,end).await,Err(PageError::EpochChanged)));
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='failed' AND lease_token IS NULL AND NOT EXISTS(SELECT FROM aggregation_fences) AND EXISTS(SELECT FROM aggregation_dirty) FROM aggregation_jobs WHERE kind='repair'").fetch_one(other).await?);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn published_minute() -> Result<(), Error> {
    use market_data::storage::aggregation::clear_published_minute;
    use sqlx::Connection;
    with_connections(async |db,other| {
        let lo=minute(1).timestamp();
        let end=lo+60;
        sqlx::query("INSERT INTO aggregation_dirty(instrument_id,spans) VALUES(1,int8multirange(int8range($1,$2)))").bind(lo).bind(end).execute(&mut *db).await?;
        // The fixture starts at midnight UTC on Monday, July 1.
        sqlx::query("INSERT INTO aggregation_heads(instrument_id,timeframe,open_time_unix,end_time_unix,real_minutes,expected_minutes,quality,provenance)
            SELECT 1,tf,$1,$1::bigint+120,1,2,'{}',jsonb_build_object('sourceThroughUnix',$2::bigint) FROM unnest(ARRAY['2m','5m','10m','15m','30m','1h','2h','4h','1d','1w']) tf").bind(lo).bind(end).execute(&mut *db).await?;
        let count="SELECT count(*) FROM aggregation_dirty";
        clear_published_minute(db,0,end).await?;
        assert_eq!(sqlx::query_scalar::<_,i64>(count).fetch_one(&mut *db).await?,1);
        sqlx::query("INSERT INTO aggregated_candles(instrument_id,timeframe,open_time_unix,end_time_unix,real_minutes,expected_minutes,quality,provenance)
            SELECT 1,'1M',open_time_unix,end_time_unix,1,2,quality,provenance FROM aggregation_heads LIMIT 1").execute(&mut *db).await?;
        let mut writer=other.begin().await?;
        sqlx::query("UPDATE aggregation_dirty SET generation=nextval('aggregation_generation_seq')").execute(&mut *writer).await?;
        tokio::time::timeout(std::time::Duration::from_secs(2),clear_published_minute(db,0,end)).await.unwrap()?;
        writer.commit().await?;
        clear_published_minute(db,0,end).await?;
        assert_eq!(sqlx::query_scalar::<_,i64>(count).fetch_one(&mut *db).await?,1);
        sqlx::raw_sql("UPDATE aggregation_heads SET revision=nextval('aggregation_generation_seq'); UPDATE aggregated_candles SET revision=nextval('aggregation_generation_seq')").execute(&mut *db).await?;
        clear_published_minute(db,0,end).await?;
        assert_eq!(sqlx::query_scalar::<_,i64>(count).fetch_one(other).await?,0);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn live_rewind() -> Result<(), Error> {
    use market_data::storage::aggregation::{
        LiveLane::*, PageError, claim_live, publish_live_page, run_live_once,
    };
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        sqlx::raw_sql("INSERT INTO collection_targets(instrument_id,enabled) VALUES(1,true) ON CONFLICT(instrument_id) DO UPDATE SET enabled=true;
            INSERT INTO aggregation_targets(instrument_id,timeframe,enabled) VALUES(1,'5m',true)").execute(&mut *db).await?;
        let cp=json!({"version":1,"accumulators":{},"live":{"version":1,"floors":{"5m":at(1)},"phase":"fresh","goalUnix":0,"admitted":false,"started":true}});
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,checkpoint)
            SELECT gen_random_uuid(),1,'live','test',ARRAY['5m'],$1,$2,$1,$2,$1,epoch,$3 FROM candle_source_identity WHERE id=1").bind(at(1)).bind(at(6)).bind(cp).execute(&mut *db).await?;
        insert_candle_batch(other,&[bar(1,2,"102")],None).await?;
        assert!(run_live_once(db,Fresh,30000,10,at(3)).await.unwrap());
        insert_candle_batch(other,&[Observation{open:"101".into(),..bar(1,1,"101")}],None).await?;
        assert!(run_live_once(db,Fresh,30000,10,at(3)).await.unwrap());
        assert!(sqlx::query_scalar::<_,bool>("SELECT cursor_unix=$1 AND status='queued' AND source_generation IS NULL AND checkpoint->'accumulators'='{}' AND checkpoint#>>'{live,phase}'='catchup' AND checkpoint#>>'{live,admitted}'='false' AND (checkpoint#>>'{live,floors,5m}')::bigint=$1 AND NOT EXISTS(SELECT FROM aggregation_fences) FROM aggregation_jobs").bind(at(1)).fetch_one(&mut *other).await?);
        let lane=||Catchup{history_allowed:true};
        assert!(!run_live_once(db,lane(),30000,10,at(3)).await.unwrap());
        sqlx::query("UPDATE aggregation_jobs SET checkpoint=jsonb_set(checkpoint,'{live,admitted}','true')").execute(&mut *db).await?;
        let stale=claim_live(db,lane(),30000,10,at(3)).await?.unwrap();
        sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second'").execute(&mut *other).await?;
        assert!(run_live_once(other,lane(),30000,10,at(3)).await.unwrap());
        assert!(matches!(publish_live_page(db,&stale,at(3),10).await,Err(PageError::OwnershipLost)));
        assert!(sqlx::query_scalar::<_,bool>("SELECT real_minutes=2 AND open=101 AND close=102 FROM aggregation_heads").fetch_one(&mut *db).await?);
        sqlx::query("UPDATE aggregation_jobs SET source_epoch=gen_random_uuid(),not_before=now()").execute(&mut *db).await?;
        assert!(matches!(run_live_once(db,Fresh,30000,10,at(3)).await,Err(PageError::EpochChanged)));
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='failed' AND lease_token IS NULL AND NOT EXISTS(SELECT FROM aggregation_fences) FROM aggregation_jobs").fetch_one(other).await?);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn live_page() -> Result<(), Error> {
    use market_data::storage::aggregation::{LiveLane::*, PageError, claim_live, read_live_page};
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        sqlx::query("INSERT INTO collection_targets(instrument_id,enabled) VALUES(1,true) ON CONFLICT(instrument_id) DO UPDATE SET enabled=true").execute(&mut *db).await?;
        let cp=json!({"version":1,"accumulators":{},"live":{"version":1,"floors":{},"phase":"fresh","goalUnix":0,"admitted":false,"started":true}});
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,checkpoint)
            SELECT gen_random_uuid(),1,'live','test',ARRAY['2m'],$1,$2,$1,$2,$1,epoch,$3 FROM candle_source_identity WHERE id=1").bind(at(1)).bind(at(3)).bind(cp.clone()).execute(&mut *db).await?;
        let job=claim_live(db,Fresh,30000,10,at(8)).await?.unwrap();
        let empty=read_live_page(db,&job,at(8),10).await.unwrap();
        assert_eq!(empty.source.through,at(1));
        insert_candle_batch(other,&[bar(1,1,"101"),bar(1,3,"102"),bar(1,5,"103")],None).await?;
        let page=read_live_page(db,&job,at(5)+59,10).await.unwrap();
        assert_eq!((page.source.through,page.source.minutes.len()),(at(5),2));
        insert_candle_batch(other,&[bar(1,2,"100")],None).await?;
        assert!(matches!(page.source.fence.publication(db).await,Err(PageError::SourceChanged)));
        let mut saved=cp;
        saved["live"]["phase"]=json!("catchup");saved["live"]["goalUnix"]=json!(at(4));saved["live"]["admitted"]=json!(true);
        sqlx::query("UPDATE aggregation_jobs SET status='queued',lease_token=NULL,lease_until=NULL,checkpoint=$1").bind(saved).execute(&mut *db).await?;
        let job=claim_live(db,Catchup{history_allowed:true},30000,10,at(8)).await?.unwrap();
        let page=read_live_page(db,&job,at(8),10).await.unwrap();
        assert_eq!((page.available_end,page.goal_end,page.source.through,page.source.minutes.len()),(at(6),at(4),at(4),3));
        use market_data::storage::aggregation::publish_live_page;
        sqlx::raw_sql("INSERT INTO aggregation_targets(instrument_id,timeframe,enabled) VALUES(1,'2m',true);
            ALTER TABLE aggregation_jobs ADD CONSTRAINT reject_live CHECK(status<>'queued') NOT VALID").execute(&mut *other).await?;
        assert!(matches!(publish_live_page(db,&job,at(8),10).await,Err(PageError::Database(Error::Database(e))) if e.constraint()==Some("reject_live")));
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='running' AND cursor_unix=$1 AND NOT EXISTS(SELECT FROM aggregated_candles) FROM aggregation_jobs").bind(at(1)).fetch_one(&mut *other).await?);
        sqlx::query("ALTER TABLE aggregation_jobs DROP CONSTRAINT reject_live").execute(&mut *other).await?;
        publish_live_page(db,&job,at(8),10).await.unwrap();
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='queued' AND cursor_unix=$1 AND error='waiting_live_admission' AND checkpoint#>>'{live,phase}'='catchup' AND lease_token IS NULL AND (SELECT count(*) FROM aggregated_candles)=1 FROM aggregation_jobs").bind(at(4)).fetch_one(&mut *other).await?);
        for (goal,expected) in [(8,Some("waiting_raw")),(6,None)] {
            sqlx::query("UPDATE aggregation_jobs SET checkpoint=jsonb_set(jsonb_set(checkpoint,'{live,goalUnix}',to_jsonb($1::bigint)),'{live,admitted}','true'),not_before=now()").bind(at(goal)).execute(&mut *other).await?;
            let job=claim_live(db,Catchup{history_allowed:true},30000,10,at(6)).await?.unwrap();
            publish_live_page(db,&job,at(6),10).await.unwrap();
            let state=sqlx::query_as::<_,(Option<String>,String,i64)>("SELECT error,checkpoint#>>'{live,phase}',cursor_unix FROM aggregation_jobs").fetch_one(&mut *other).await?;
            assert_eq!(state,(expected.map(String::from),if expected.is_some(){"catchup"}else{"fresh"}.into(),at(6)));
        }
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT open_time_unix FROM aggregation_heads").fetch_one(other).await?,at(5));
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn live_claim() -> Result<(), Error> {
    use market_data::storage::aggregation::{LiveLane::*, claim_live};
    use sqlx::Row;
    with_connections(async |db,other| {
        let now=minute(6).timestamp();
        sqlx::query("INSERT INTO collection_targets(instrument_id,enabled) VALUES(1,true),(2,true) ON CONFLICT(instrument_id) DO UPDATE SET enabled=true").execute(&mut *db).await?;
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,checkpoint)
            SELECT gen_random_uuid(),n,'live','test',ARRAY['5m'],$1,$2,$1,$2,$1,epoch,jsonb_build_object('live',jsonb_build_object('phase',CASE WHEN n=1 THEN 'fresh' ELSE 'catchup' END,'admitted',false)) FROM candle_source_identity CROSS JOIN generate_series(1,2) n WHERE id=1").bind(minute(1).timestamp()).bind(now).execute(&mut *db).await?;
        let catchup=||Catchup{history_allowed:true};
        assert!(claim_live(db,catchup(),30000,1,now).await?.is_none());
        let (a,b)=tokio::try_join!(claim_live(db,Fresh,30000,1,now),claim_live(other,Fresh,30000,1,now))?;
        assert_ne!(a.is_some(),b.is_some());
        let first=a.or(b).unwrap();
        assert_eq!(first.get::<i32,_>("instrument_id"),1);
        sqlx::query("UPDATE aggregation_jobs SET checkpoint=jsonb_set(checkpoint,'{live,admitted}','true') WHERE instrument_id=2").execute(&mut *db).await?;
        assert!(claim_live(db,Catchup{history_allowed:false},30000,1,now).await?.is_none());
        assert_eq!(claim_live(db,catchup(),30000,1,now).await?.unwrap().get::<i32,_>("instrument_id"),2);
        sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE instrument_id=1").execute(&mut *db).await?;
        let next=claim_live(other,Fresh,30000,1,now).await?.unwrap();
        assert_ne!(first.get::<String,_>("lease_token"),next.get::<String,_>("lease_token"));
        assert_eq!(first.get::<String,_>("id"),next.get::<String,_>("id"));
        assert_eq!(first.get::<serde_json::Value,_>("checkpoint"),next.get::<serde_json::Value,_>("checkpoint"));
        assert_eq!(first.get::<i64,_>("cursor_unix"),next.get::<i64,_>("cursor_unix"));
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_locked_prefix() -> Result<(), Error> {
    use market_data::storage::aggregation::{LiveLane::Fresh, claim_live};
    use sqlx::{Connection, Row};
    with_connections(async |db, other| {
        sqlx::raw_sql("INSERT INTO instruments(exchange_id,category,symbol) SELECT 1,'linear','S'||n FROM generate_series(3,17) n;
            INSERT INTO collection_targets(instrument_id,enabled) SELECT id,true FROM instruments ON CONFLICT(instrument_id) DO UPDATE SET enabled=true;
            INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,updated_at)
            SELECT gen_random_uuid(),i.id,'live','test',ARRAY['5m'],300,600,300,600,300,epoch,to_timestamp(i.id)
            FROM instruments i CROSS JOIN candle_source_identity").execute(&mut *db).await?;
        let mut lock = other.begin().await?;
        sqlx::query("SELECT id FROM aggregation_jobs WHERE instrument_id<=16 FOR UPDATE")
            .fetch_all(&mut *lock).await?;
        let row = claim_live(db, Fresh, 30000, 10, 300).await?.unwrap();
        assert_eq!(row.get::<i32, _>("instrument_id"), 17);
        assert!(claim_live(db, Fresh, 30000, 10, 300).await?.is_none());
        lock.rollback().await?;
        let row = claim_live(db, Fresh, 30000, 10, 300).await?.unwrap();
        assert_eq!(row.get::<i32, _>("instrument_id"), 1);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn live_admission_prefix() -> Result<(), Error> {
    use market_data::storage::targets::{admit_live, reconcile_live};
    with_connections(async |db, _| {
        let schema: String = sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options = std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path", schema.as_str())]);
        let pool = sqlx::PgPool::connect_with(options).await?;
        sqlx::raw_sql("INSERT INTO instruments(exchange_id,category,symbol) SELECT 1,'linear','S'||n FROM generate_series(3,17) n;
            INSERT INTO collection_targets(instrument_id,enabled) SELECT id,true FROM instruments ON CONFLICT(instrument_id) DO UPDATE SET enabled=true").execute(&pool).await?;
        let now = minute(1).timestamp();
        reconcile_live(&pool, now).await?;
        sqlx::query("UPDATE aggregation_jobs SET updated_at=to_timestamp(instrument_id),
            checkpoint=jsonb_set(checkpoint,'{live,admitted}',to_jsonb(instrument_id<=16)) WHERE kind='live'").execute(&pool).await?;
        assert!(admit_live(&pool, Default::default(), now).await?);
        assert!(sqlx::query_scalar::<_, bool>("SELECT (checkpoint#>>'{live,admitted}')::boolean FROM aggregation_jobs WHERE kind='live' AND instrument_id=17").fetch_one(&pool).await?);
        assert!(!admit_live(&pool, Default::default(), now).await?);
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn live_bootstrap() -> Result<(), Error> {
    use market_data::storage::targets::reconcile_live;
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(2).connect_with(options).await?;
        sqlx::query("INSERT INTO collection_targets(instrument_id,enabled) VALUES(1,true),(2,false) ON CONFLICT(instrument_id) DO UPDATE SET enabled=excluded.enabled").execute(&pool).await?;
        let now=minute(1).timestamp();
        tokio::try_join!(reconcile_live(&pool,now+1),reconcile_live(&pool,now+1))?;
        assert_eq!(sqlx::query_scalar::<_,bool>("SELECT instrument_id=1 AND kind='live' AND cardinality(timeframes)=11 AND cursor_unix=$1 AND checkpoint#>>'{live,phase}'='bootstrap' AND error='waiting_live_admission' FROM aggregation_jobs").bind(now).fetch_all(&pool).await?,[true]);
        sqlx::query("UPDATE aggregation_jobs SET cursor_unix=cursor_unix+60").execute(&pool).await?;
        reconcile_live(&pool,now+180).await?;
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT cursor_unix FROM aggregation_jobs").fetch_all(&pool).await?,[now+60]);
        sqlx::query("UPDATE collection_targets SET enabled=false").execute(&pool).await?;
        reconcile_live(&pool,now+180).await?;
        assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM aggregation_jobs").fetch_all(&pool).await?,["cancelled"]);
        sqlx::query("UPDATE collection_targets SET enabled=true WHERE instrument_id=1").execute(&pool).await?;
        reconcile_live(&pool,now+180).await?;
        assert_eq!(sqlx::query_scalar::<_,bool>("SELECT checkpoint#>>'{live,phase}'='catchup' AND (checkpoint#>>'{live,floors,5m}')::bigint=$1 AND cursor_unix<=$1 FROM aggregation_jobs WHERE status='queued'").bind(now).fetch_all(&pool).await?,[true]);
        for attempt in 0..2 {
            sqlx::query("UPDATE aggregation_jobs SET status='failed',updated_at=now() WHERE status='queued'").execute(&pool).await?;
            reconcile_live(&pool,now+180).await?;
            assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM aggregation_jobs WHERE status='queued'").fetch_one(&pool).await?,0);
            sqlx::query("UPDATE aggregation_jobs SET updated_at=updated_at-interval '31 seconds'").execute(&pool).await?;
            reconcile_live(&pool,now+180).await?;
            assert_eq!(sqlx::query_as::<_,(i64,i64)>("SELECT count(*),count(*) FILTER(WHERE status='queued') FROM aggregation_jobs").fetch_one(&pool).await?,(3,1),"attempt {attempt}");
        }
        use market_data::storage::{aggregation::Limits,targets::admit_live};
        let mut budget=Limits{jobs:1,bytes:1,..Limits::default()};
        assert!(!admit_live(&pool,budget,now+180).await?);
        assert!(sqlx::query_scalar::<_,bool>("SELECT error='waiting_live_capacity' AND checkpoint#>>'{live,admitted}'='false' FROM aggregation_jobs WHERE status='queued'").fetch_one(&pool).await?);
        budget.bytes=i64::MAX;
        let (a,b)=tokio::try_join!(admit_live(&pool,budget,now+180),admit_live(&pool,budget,now+180))?;
        assert_ne!(a,b);
        assert!(sqlx::query_scalar::<_,bool>("SELECT error IS NULL AND checkpoint#>>'{live,admitted}'='true' AND (checkpoint#>>'{live,goalUnix}')::bigint=$1 FROM aggregation_jobs WHERE status='queued'").bind(now+180).fetch_one(&pool).await?);
        sqlx::query("UPDATE collection_targets SET enabled=true WHERE instrument_id=2").execute(&pool).await?;
        reconcile_live(&pool,now+180).await?;
        assert!(!admit_live(&pool,budget,now+180).await?);
        budget.jobs=2;
        assert!(admit_live(&pool,budget,now+180).await?);
        // A crashed Fresh owner can fall behind by more than one page while offline.
        budget.page_size=10;
        let end=now+204*60;
        sqlx::query("UPDATE aggregation_jobs SET status='running',lease_token=gen_random_uuid(),lease_until=now()+interval '1 minute',cursor_unix=$1,
            checkpoint=jsonb_set(jsonb_set(checkpoint,'{live,phase}','\"fresh\"'),'{live,admitted}','false')
            WHERE instrument_id=1 AND status='queued'").bind(now).execute(&pool).await?;
        sqlx::query("INSERT INTO instrument_watermarks(instrument_id,latest_open_time) VALUES(1,to_timestamp($1)) ON CONFLICT(instrument_id) DO UPDATE SET latest_open_time=excluded.latest_open_time").bind(end-60).execute(&pool).await?;
        assert!(!admit_live(&pool,budget,end).await?);
        assert_eq!(sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE status='running' AND lease_token IS NOT NULL").execute(&pool).await?.rows_affected(),1);
        assert!(admit_live(&pool,budget,end).await?);
        assert!(sqlx::query_scalar::<_,bool>("SELECT cursor_unix=$1 AND lease_token IS NULL AND lease_until IS NULL AND checkpoint#>>'{live,phase}'='catchup' AND checkpoint#>>'{live,admitted}'='true' FROM aggregation_jobs WHERE status='queued' AND instrument_id=1").bind(now).fetch_one(&pool).await?);
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn late_minute_in_open_month() -> Result<(), Error> {
    use market_data::aggregation::Accumulator;
    use market_data::storage::aggregation::{PageError, claim_live, read_live_page};
    for (dense, marked) in [(false, false), (true, false), (true, true)] {
        use market_data::storage::{
            aggregation::{LiveLane::*, run_live_once},
            targets::{admit_live, reconcile_live},
        };
        with_connections(async |db,other| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await?;
        let now=minute(40031).timestamp();
        sqlx::query("UPDATE collection_targets SET enabled=(instrument_id=1)").execute(&pool).await?;
        reconcile_live(&pool,now-180).await?;
        insert_candle_batch(db,&[bar(1,1,"101"),bar(1,40028,"101"),bar(1,40030,"102")],None).await?;
        if dense {
            sqlx::query("INSERT INTO candles(instrument_id,open_time,open,high,low,close,volume,quote_turnover) SELECT 1,to_timestamp($1::bigint+i*60),101,101,101,101,1,101 FROM generate_series(1,40026) i").bind(minute(1).timestamp()).execute(&mut *db).await?;
        }
        assert!(admit_live(&pool,Default::default(),now).await?);
        for _ in 0..50 {if !run_live_once(db,Catchup{history_allowed:true},30000,1000,now).await.unwrap(){break}}
        let head="SELECT real_minutes::bigint FROM aggregation_heads WHERE instrument_id=1 AND timeframe='1M'";
        let count=if dense {40029} else {3};
        assert_eq!(sqlx::query_scalar::<_,i64>(head).fetch_one(&mut *db).await?,count);
        let state="SELECT checkpoint#>'{accumulators,1M}' FROM aggregation_jobs WHERE kind='live'";
        let mut month=Accumulator::restore(&sqlx::query_scalar(state).fetch_one(&mut *db).await?).unwrap();
        sqlx::query("UPDATE aggregation_jobs SET not_before=now() WHERE kind='live'").execute(&mut *db).await?;
        let job=claim_live(db,Fresh,30000,1000,now).await?.unwrap();
        let page=read_live_page(db,&job,now,1000).await.unwrap();
        let before:serde_json::Value=sqlx::query_scalar("SELECT checkpoint FROM aggregation_jobs WHERE kind='live'").fetch_one(&mut *db).await?;
        let frames:Vec<String>=sqlx::query_scalar("SELECT timeframes FROM aggregation_jobs WHERE kind='live'").fetch_one(&mut *db).await?;
        let calendar=market_data::aggregation::HistoryCalendar::plan_live(&frames,minute(1).timestamp(),now,now,1000,&before).unwrap();
        let staged=calendar.fill_live_gap(&before,&bar(1,40029,"103")).unwrap();
        assert_eq!(staged.is_some(),dense);
        if marked {
            sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source) VALUES(1,$1,$1,'no_trade','repair')")
                .bind(minute(40029)).execute(&mut *other).await?;
        }
        assert_eq!(insert_candle_batch(other,&[bar(1,40029,"103")],None).await?.inserted,1);
        assert!(matches!(page.source.fence.publication(db).await,Err(PageError::SourceChanged)));
        assert_eq!(month.fill_single_gap(&bar(1,40029,"103"),now).unwrap(),dense);
        sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE kind='live'").execute(&mut *db).await?;
        assert!(run_live_once(db,Fresh,30000,1000,now).await.unwrap());
        if marked {
            assert!(sqlx::query_scalar::<_,bool>("SELECT checkpoint#>>'{live,phase}'='catchup' AND cursor_unix<$1 FROM aggregation_jobs WHERE kind='live'").bind(now).fetch_one(&mut *db).await?);
        } else if dense {
            assert_eq!(sqlx::query_scalar::<_,i64>(head).fetch_one(&mut *db).await?,count+1);
            assert!(sqlx::query_scalar::<_,bool>("SELECT cursor_unix=$1 AND checkpoint#>>'{live,phase}'='fresh' AND EXISTS(SELECT FROM aggregation_dirty WHERE spans @> ($1::bigint-120)) FROM aggregation_jobs WHERE kind='live'").bind(now).fetch_one(&mut *db).await?);
        }
        admit_live(&pool,Default::default(),now).await?;
        pool.close().await;
        for _ in 0..50 {if !run_live_once(db,Catchup{history_allowed:true},30000,1000,now).await.unwrap(){break}}
        assert_eq!(sqlx::query_scalar::<_,i64>(head).fetch_one(&mut *db).await?,count+1);
        if dense {assert_eq!(json!(month),sqlx::query_scalar::<_,serde_json::Value>(state).fetch_one(&mut *db).await?);}
        if let Some(staged)=staged {
            let after:serde_json::Value=sqlx::query_scalar("SELECT checkpoint FROM aggregation_jobs WHERE kind='live'").fetch_one(&mut *db).await?;
            assert_eq!(staged["accumulators"],after["accumulators"]);
            if marked {
                assert_eq!(after["markedReal"]["1M"],1);
                assert_eq!(sqlx::query_scalar::<_,i64>("SELECT (quality->>'noTradeMinutes')::bigint FROM aggregation_heads WHERE instrument_id=1 AND timeframe='1M'").fetch_one(&mut *db).await?,0);
            } else {
                assert_eq!(staged["markedReal"],after["markedReal"]);
            }
        }
        assert!(sqlx::query_scalar::<_,bool>("SELECT cursor_unix=$1 AND checkpoint#>>'{live,phase}'='fresh' FROM aggregation_jobs WHERE kind='live'").bind(now).fetch_one(&mut *db).await?);
        Ok(())
    }).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn bootstrap_boundary_repair() -> Result<(), Error> {
    use market_data::storage::{
        aggregation::{
            Limits, LiveLane, clear_published_minute, plan_repair, run_live_once, run_repair_once,
        },
        targets::{admit_live, reconcile_live},
    };
    with_connections(async |db,other| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await?;
        let now=minute(31).timestamp(); // 00:30 UTC
        let limits=Limits::default();
        sqlx::query("UPDATE collection_targets SET enabled=(instrument_id=1)").execute(&pool).await?;
        reconcile_live(&pool,now-60).await?;
        assert_eq!(insert_candle_batch(db,&[bar(1,30,"101")],None).await?.inserted,1);
        assert!(admit_live(&pool,limits,now).await?);
        pool.close().await;
        assert!(run_live_once(db,LiveLane::Catchup{history_allowed:true},30000,limits.page_size,now).await.unwrap());
        clear_published_minute(db,0,now).await?;
        let plan=plan_repair(db,0,now).await?.unwrap();
        assert_eq!((plan.from,plan.to),(now-60,now));
        // Five shorter frames start at 00:30. Only the six ongoing buckets own 00:29.
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(DISTINCT timeframe) FROM aggregation_heads WHERE instrument_id=1 AND open_time_unix<$1 AND real_minutes=1 AND (provenance->>'sourceThroughUnix')::bigint=$1").bind(now).fetch_one(&mut *other).await?,6);
        assert!(plan.frames.is_empty());
        assert!(plan.enqueue(db,limits).await?);
        assert!(!run_repair_once(db,true,30000,limits.page_size,now).await.unwrap());
        assert!(plan_repair(other,0,now).await?.is_none());
        assert!(!sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM aggregation_dirty) OR EXISTS(SELECT FROM aggregation_jobs WHERE kind='repair') OR EXISTS(SELECT FROM aggregation_fences f LEFT JOIN aggregation_jobs j ON j.id=f.job_id WHERE j.kind IS DISTINCT FROM 'live')").fetch_one(other).await?);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn parallel_catchup() -> Result<(), Error> {
    use market_data::storage::{
        aggregation::{
            Limits, LiveLane,
            capacity::{Capacity, Load, Sample},
            catchup_workers, run_live_once,
        },
        targets::{admit_live, reconcile_live},
    };
    use tokio::time::{Duration, sleep, timeout};
    let now = minute(31).timestamp();
    let mut results = Vec::new();
    for parallel in [false, true] {
        with_connections(async |db,other| {
            let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
            let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
            let pool=sqlx::postgres::PgPoolOptions::new().max_connections(5).min_connections(3).connect_with(options.clone()).await?;
            sqlx::query("UPDATE collection_targets SET enabled=true").execute(&mut *db).await?;
            reconcile_live(&pool,minute(1).timestamp()).await?;
            // Resume from identical persisted frame floors rather than bootstrapping at the goal.
            sqlx::query("UPDATE aggregation_jobs SET checkpoint=jsonb_set(checkpoint,'{live,floors}',(SELECT jsonb_object_agg(tf,$1::bigint) FROM unnest(timeframes) tf)) WHERE kind='live'").bind(minute(1).timestamp()).execute(&mut *db).await?;
            for id in [1,2] {
                insert_candle_batch(db,&[Observation{open_time:DateTime::from_timestamp(now-60,0).unwrap(),..bar(id,1,if id==1 {"101"} else {"102"})}],None).await?;
                assert!(admit_live(&pool,Limits::default(),now).await?);
            }
            if parallel {
                let c=Capacity::new(2);
                let api=sqlx::postgres::PgPoolOptions::new().max_connections(5).connect_with(options).await?;
                sqlx::raw_sql("INSERT INTO instruments(exchange_id,category,symbol) VALUES(1,'linear','CUSDT'); INSERT INTO collection_targets(instrument_id,enabled) VALUES(3,true)").execute(&api).await?;
                let sample=Sample{cpus:4,memory_slots:4,connection_slots:4,load:Load::Low};
                c.update(Some(sample));
                sleep(Duration::from_secs(1)).await;
                c.update(Some(sample));
                let mut lock=other.begin().await?;
                sqlx::query("LOCK TABLE aggregated_candles IN SHARE MODE").execute(&mut *lock).await?;
                let (stop,rx)=tokio::sync::watch::channel(());
                let pressure=Default::default();
                let workers=catchup_workers(&pool,Limits::default(),30000,25,5000,rx,(&pressure,&c,None));
                let check=async {
                    while sqlx::query_scalar::<_,i64>("SELECT count(DISTINCT instrument_id) FROM aggregation_jobs WHERE kind='live' AND status='running' AND lease_token IS NOT NULL").fetch_one(&mut *db).await?!=2 {sleep(Duration::from_millis(10)).await;}
                    c.update(Some(Sample{load:Load::Database,..sample}));
                    assert_eq!((c.snapshot().limit,c.snapshot().busy),(1,2));
                    assert!(c.try_connection(&pool).is_none());
                    // Keep both publications blocked while a new target enters through the raw pool.
                    reconcile_live(&pool,now-60).await?;
                    assert_eq!(insert_candle_batch(&mut *api.acquire().await?,&[bar(3,30,"103")],None).await?.inserted,1);
                    let mut reader=api.acquire().await?;
                    let mut snapshot=Snapshot::begin(&mut reader).await?;
                    let page=snapshot.page(3,minute(30),minute(31),None,None,Purpose::Standard).await?;
                    assert_eq!(page.candles[0].open_time_unix,now-60);
                    snapshot.finish().await?;
                    drop(reader);
                    assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM aggregation_jobs WHERE instrument_id=3 AND kind='live')").fetch_one(&api).await?);
                    api.close().await;
                    lock.commit().await?;
                    drop(stop);
                    Ok::<_,Error>(())
                };
                timeout(Duration::from_secs(7),async{tokio::join!(workers,check)}).await.unwrap().1?;
                assert_eq!(c.snapshot().busy,0);
                let dirty="SELECT count(*) FROM aggregation_dirty WHERE instrument_id=3";
                market_data::storage::aggregation::clear_published_minute(&mut *pool.acquire().await?,0,now).await?;
                assert_eq!(sqlx::query_scalar::<_,i64>(dirty).fetch_one(&pool).await?,1);
                sqlx::query("UPDATE aggregation_jobs SET checkpoint=jsonb_set(checkpoint,'{live,floors}',(SELECT jsonb_object_agg(tf,$1::bigint) FROM unnest(timeframes) tf)) WHERE kind='live' AND instrument_id=3").bind(minute(1).timestamp()).execute(&pool).await?;
                assert!(admit_live(&pool,Limits::default(),now).await?);
                assert!(run_live_once(&mut *pool.acquire().await?,LiveLane::Catchup{history_allowed:true},30000,Limits::default().page_size,now).await.unwrap());
                assert_eq!(sqlx::query_scalar::<_,i64>(dirty).fetch_one(&pool).await?,1);
                market_data::storage::aggregation::clear_published_minute(&mut *pool.acquire().await?,0,now).await?;
                assert_eq!(sqlx::query_scalar::<_,i64>(dirty).fetch_one(&pool).await?,0);
            } else {
                for _ in 0..2 {assert!(run_live_once(db,LiveLane::Catchup{history_allowed:true},30000,Limits::default().page_size,now).await.unwrap());}
            }
            let rows=sqlx::query_as::<_,(i32,i64,String,String)>("SELECT instrument_id,cursor_unix,checkpoint::text,jsonb_agg(to_jsonb(h)-'computed_at'-'revision'-'provenance' ORDER BY timeframe,open_time_unix)::text FROM aggregation_jobs j JOIN aggregated_candles h USING(instrument_id) WHERE instrument_id IN (1,2) AND kind='live' AND status='queued' AND lease_token IS NULL AND checkpoint#>>'{live,phase}'='fresh' GROUP BY instrument_id,cursor_unix,checkpoint HAVING count(DISTINCT timeframe)=5 ORDER BY instrument_id").fetch_all(&mut *db).await?;
            assert_eq!(rows.len(),2);
            results.push(rows);
            pool.close().await;
            Ok(())
        }).await?;
    }
    assert!(results[0] == results[1], "catchup results differ");
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_dispatch_unavailable() -> Result<(), Error> {
    use market_data::{
        history_dispatch::Dispatcher,
        storage::aggregation::{
            Limits,
            capacity::{Capacity, Load, Sample},
            catchup_workers, history_worker,
        },
    };
    use tokio::time::{Duration, sleep, timeout};
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await?;
        let dir=tempfile::tempdir()?;
        let dispatcher=Dispatcher::new(dir.path())?;
        let capacity=Capacity::new(1);
        capacity.update(Some(Sample{cpus:4,memory_slots:4,connection_slots:1,load:Load::Low}));
        let pressure=Default::default();
        for window in [true,false] {
            sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,idempotency_key)
                SELECT gen_random_uuid(),2,'history','test',ARRAY['15m'],0,900,0,900,0,epoch,$1 FROM candle_source_identity WHERE id=1")
                .bind(if window {"live-warmup:window:dispatch"} else {"ordinary"}).execute(&mut *db).await?;
            let (stop,rx)=tokio::sync::watch::channel(());
            let admission=(&pressure,&capacity,Some(&dispatcher));
            let worker=async {
                if window {catchup_workers(&pool,Limits::default(),30000,25,5000,rx,admission).await;}
                else {history_worker(&pool,Limits::default(),30000,25,5000,rx,admission).await;}
            };
            let check=async {
                while !sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM aggregation_jobs WHERE status='queued' AND error='waiting_history_memory' AND cursor_unix=0 AND lease_token IS NULL AND lease_until IS NULL AND not_before>now()) AND NOT EXISTS(SELECT FROM aggregation_fences)").fetch_one(&mut *db).await? {
                    sleep(Duration::from_millis(10)).await;
                }
                drop(stop);
                Ok::<_,Error>(())
            };
            timeout(Duration::from_secs(5),async {tokio::join!(worker,check)}).await.unwrap().1?;
            assert_eq!(capacity.snapshot().busy,0);
            sqlx::query("DELETE FROM aggregation_jobs WHERE kind='history'").execute(&mut *db).await?;
        }
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn catchup_pool_retry() -> Result<(), Error> {
    use market_data::storage::aggregation::{
        Limits,
        capacity::{Capacity, Load, Sample},
        catchup_workers,
    };
    use tokio::time::{Duration, sleep, timeout};
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await?;
        let mut held=Vec::new();
        for _ in 0..4 {held.push(pool.acquire().await?);}
        let capacity=Capacity::new(2);
        assert_eq!(capacity.connection_slots(&pool),1);
        capacity.update(Some(Sample{cpus:4,memory_slots:4,connection_slots:1,load:Load::Low}));
        let (stop,rx)=tokio::sync::watch::channel(());
        let pressure=Default::default();
        let worker=catchup_workers(&pool,Limits::default(),30000,30000,5000,rx,(&pressure,&capacity,None));
        let check=async {
            sleep(Duration::from_millis(100)).await;
            assert_eq!(capacity.snapshot().busy,0);
            assert!(capacity.snapshot().last_claim_ms.is_none());
            drop(held.pop().unwrap());
            while capacity.snapshot().last_claim_ms.is_none() {sleep(Duration::from_millis(10)).await;}
            // An empty claim must restore the normal tick, even after pool contention.
            sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,idempotency_key)
                SELECT gen_random_uuid(),2,'history','test',ARRAY['15m'],0,900,0,900,0,epoch,'live-warmup:window:retry' FROM candle_source_identity WHERE id=1").execute(&mut *db).await?;
            sleep(Duration::from_millis(250)).await;
            assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM aggregation_jobs WHERE idempotency_key='live-warmup:window:retry'").fetch_one(&mut *db).await?,"queued");
            drop(stop);
            Ok::<_,Error>(())
        };
        timeout(Duration::from_secs(3),async {tokio::join!(worker,check)}).await.unwrap().1?;
        assert_eq!(capacity.snapshot().busy,0);
        drop(held);
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn cold_catchup() -> Result<(), Error> {
    use market_data::storage::{
        aggregation::{
            Limits,
            capacity::{Capacity, Load, Sample},
            catchup_workers,
        },
        targets::{admit_live, reconcile_live},
    };
    use tokio::time::{Duration, timeout};
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let setup=sqlx::postgres::PgPoolOptions::new().connect_lazy_with(options.clone());
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_lazy_with(options);
        let now=Utc::now().timestamp()/60*60-60;
        sqlx::query("UPDATE collection_targets SET enabled=instrument_id=1").execute(&mut *db).await?;
        reconcile_live(&setup,now).await?;
        insert_candle_batch(db,&[Observation{open_time:DateTime::from_timestamp(now-60,0).unwrap(),..bar(1,1,"102")}],None).await?;
        assert!(admit_live(&setup,Limits::default(),now).await?);
        sqlx::raw_sql("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,idempotency_key)
            SELECT gen_random_uuid(),2,'history','test',ARRAY['15m'],0,900,0,900,0,epoch,'live-warmup:window:cold' FROM candle_source_identity WHERE id=1;
            CREATE TABLE claim_order (seq int GENERATED ALWAYS AS IDENTITY, kind text);
            CREATE FUNCTION record_claim() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                INSERT INTO claim_order(kind) VALUES (NEW.kind); RETURN NEW;
            END $$;
            CREATE TRIGGER record_claim AFTER UPDATE ON aggregation_jobs FOR EACH ROW WHEN (NEW.status='running' AND OLD.status='queued') EXECUTE FUNCTION record_claim();").execute(&mut *db).await?;
        let capacity=Capacity::new(2);
        capacity.update(Some(Sample{cpus:4,memory_slots:4,connection_slots:4,load:Load::Low}));
        let (stop,rx)=tokio::sync::watch::channel(());
        let pressure=Default::default();
        assert_eq!(pool.size(),0);
        let worker=catchup_workers(&pool,Limits::default(),30000,50,5000,rx,(&pressure,&capacity,None));
        let observe=async {
            while !sqlx::query_scalar::<_,bool>("SELECT cursor_unix=$1 AND checkpoint#>>'{live,phase}'='fresh' FROM aggregation_jobs WHERE instrument_id=1 AND kind='live'").bind(now).fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            while !sqlx::query_scalar::<_,bool>("SELECT status='done' FROM aggregation_jobs WHERE idempotency_key='live-warmup:window:cold'").fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(sqlx::query_scalar::<_,String>("SELECT kind FROM claim_order ORDER BY seq").fetch_all(&mut *db).await?,["live","history"]);
            insert_candle_batch(db,&[Observation{open_time:DateTime::from_timestamp(now,0).unwrap(),..bar(1,2,"103")}],None).await?;
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert_eq!(sqlx::query_scalar::<_,i64>("SELECT cursor_unix FROM aggregation_jobs WHERE instrument_id=1 AND kind='live'").fetch_one(&mut *db).await?,now);
            drop(stop);
            Ok::<_,Error>(())
        };
        timeout(Duration::from_secs(8),async {tokio::join!(worker,observe)}).await.unwrap().1?;
        assert_eq!(capacity.snapshot().busy,0);
        assert_eq!(sqlx::query_scalar::<_,String>("SHOW statement_timeout").fetch_one(&pool).await?,"0");
        pool.close().await;
        setup.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn fresh_wake_before_poll() -> Result<(), Error> {
    use market_data::storage::{
        aggregation::{
            Limits,
            capacity::{Capacity, Load, Sample},
            live_worker,
        },
        targets::{admit_live, reconcile_live},
    };
    use tokio::time::{Duration, Instant, sleep, timeout};
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await?;
        let now=Utc::now().timestamp()/60*60;
        let candle=|at| Observation{open_time:DateTime::from_timestamp(at,0).unwrap(),..bar(1,1,"102")};
        sqlx::query("UPDATE collection_targets SET enabled=(instrument_id=1)").execute(&pool).await?;
        reconcile_live(&pool,now-60).await?;
        insert_candle_batch(db,&[candle(now-120)],None).await?;
        assert!(admit_live(&pool,Limits::default(),now-60).await?);
        let c=Capacity::with_fresh(0,1);
        c.update(Some(Sample{cpus:4,memory_slots:2,connection_slots:0,load:Load::Low}));
        let pressure=Default::default();
        let (stop,rx)=tokio::sync::watch::channel(());
        let worker=live_worker(&pool,Limits::default(),30000,30000,5000,rx,(&pressure,&c));
        let check=async {
            let ready="SELECT EXISTS(SELECT FROM aggregation_jobs WHERE kind='live' AND checkpoint#>>'{live,phase}'='fresh' AND cursor_unix=$1 AND lease_token IS NULL)";
            while !sqlx::query_scalar::<_,bool>(ready).bind(now-60).fetch_one(&pool).await? {sleep(Duration::from_millis(10)).await;}
            sleep(Duration::from_millis(200)).await;
            let result=insert_candle_batch(db,&[candle(now-60)],None).await?;
            assert_eq!(result.inserted,1);
            sleep(Duration::from_millis(200)).await;
            assert!(sqlx::query_scalar::<_,bool>(ready).bind(now-60).fetch_one(&pool).await?);
            let mut observer=c.subscribe_fresh();
            let start=Instant::now();
            for _ in 0..32 {c.inserted(&result);}
            observer.changed().await.unwrap();
            assert!(!observer.has_changed().unwrap());
            while !sqlx::query_scalar::<_,bool>(ready).bind(now).fetch_one(&pool).await? {sleep(Duration::from_millis(10)).await;}
            assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM (SELECT * FROM aggregation_heads UNION ALL SELECT * FROM aggregated_candles) c WHERE instrument_id=1 AND timeframe='2m' AND open_time_unix<$1 AND end_time_unix>=$1 AND real_minutes>0 AND (provenance->>'sourceThroughUnix')::bigint=$1)").bind(now).fetch_one(&pool).await?);
            eprintln!("wake to observed publication: {:?}",start.elapsed());
            drop(stop);
            Ok::<_,Error>(())
        };
        timeout(Duration::from_secs(8),async{tokio::try_join!(async{worker.await;Ok::<_,Error>(())},check)}).await.unwrap()?;
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn parallel_fresh() -> Result<(), Error> {
    use market_data::storage::{
        aggregation::{
            Limits,
            capacity::{Capacity, Load, Sample},
            live_worker,
        },
        targets::reconcile_live,
    };
    use tokio::time::{Duration, sleep, timeout};
    with_connections(async |db,other| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await?;
        let now=Utc::now().timestamp()/60*60;
        sqlx::query("UPDATE collection_targets SET enabled=true").execute(&pool).await?;
        reconcile_live(&pool,now-60).await?;
        let bars=|at| [1,2].map(|id|Observation{open_time:DateTime::from_timestamp(at,0).unwrap(),..bar(id,1,"102")});
        insert_candle_batch(db,&bars(now-120),None).await?;
        for _ in 0..2 {assert!(market_data::storage::targets::admit_live(&pool,Limits::default(),now-60).await?);}
        let c=Capacity::with_fresh(0,1);
        c.update(Some(Sample{cpus:4,memory_slots:2,connection_slots:0,load:Load::Low}));
        let pressure=Default::default();
        let (stop,rx)=tokio::sync::watch::channel(());
        let worker=live_worker(&pool,Limits::default(),30000,25,5000,rx,(&pressure,&c));
        let check=async {
            let ready="SELECT count(*) FROM aggregation_jobs WHERE kind='live' AND checkpoint#>>'{live,phase}'='fresh' AND cursor_unix=$1 AND lease_token IS NULL";
            while sqlx::query_scalar::<_,i64>(ready).bind(now-60).fetch_one(&pool).await?!=2 {sleep(Duration::from_millis(10)).await;}
            let mut lock=other.begin().await?;
            sqlx::query("LOCK TABLE aggregation_heads IN SHARE MODE").execute(&mut *lock).await?;
            insert_candle_batch(db,&bars(now-60),None).await?;
            while sqlx::query_scalar::<_,i64>("SELECT count(DISTINCT instrument_id) FROM aggregation_jobs WHERE kind='live' AND status='running' AND lease_token IS NOT NULL").fetch_one(&pool).await?!=2 {sleep(Duration::from_millis(10)).await;}
            lock.commit().await?;
            while sqlx::query_scalar::<_,i64>(ready).bind(now).fetch_one(&pool).await?!=2 {sleep(Duration::from_millis(10)).await;}
            drop(stop);
            Ok::<_,Error>(())
        };
        timeout(Duration::from_secs(8),async{tokio::try_join!(async{worker.await;Ok::<_,Error>(())},check)}).await.unwrap()?;
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn background_live() -> Result<(), Error> {
    use market_data::storage::{
        aggregation::{Limits, live_worker},
        targets::reconcile_live,
    };
    use tokio::time::{Duration, timeout};
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(2).connect_with(options).await?;
        let now=Utc::now().timestamp()/60*60;
        sqlx::query("INSERT INTO collection_targets(instrument_id,enabled) VALUES(1,true) ON CONFLICT(instrument_id) DO UPDATE SET enabled=true").execute(&mut *db).await?;
        reconcile_live(&pool,now-60).await?;
        let candle=Observation{open_time:DateTime::from_timestamp(now-120,0).unwrap(),..bar(1,1,"102")};
        insert_candle_batch(db,&[candle],None).await?;
        assert!(market_data::storage::targets::admit_live(&pool,Limits::default(),now-60).await?);
        let (stop,rx)=tokio::sync::watch::channel(());
        let (fresh,mut buffer)=market_data::bybit::websocket::channel(64);
        for n in 0..64 {fresh.enqueue(vec![bar(1,n,"101")]).unwrap();}
        let capacity=market_data::storage::aggregation::capacity::Capacity::new(2);
        let worker=live_worker(&pool,Limits::default(),30000,50,5000,rx,(&fresh.pressure,&capacity));
        let observe=async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(!sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM aggregation_heads WHERE instrument_id=1)").fetch_one(&mut *db).await?);
            while buffer.try_recv().is_ok() {}
            while !sqlx::query_scalar::<_,bool>("SELECT status='queued' AND lease_token IS NULL AND cursor_unix=$1 AND checkpoint#>>'{live,phase}'='fresh' AND checkpoint#>>'{live,admitted}'='false' FROM aggregation_jobs WHERE instrument_id=1 AND kind='live'").bind(now-60).fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            for n in 0..64 {fresh.enqueue(vec![bar(1,n,"101")]).unwrap();}
            insert_candle_batch(db,&[Observation{open_time:DateTime::from_timestamp(now-60,0).unwrap(),..bar(1,2,"103")}],None).await?;
            while !sqlx::query_scalar::<_,bool>("SELECT cursor_unix=$1 AND EXISTS(SELECT FROM aggregation_heads WHERE instrument_id=1 AND close=103) FROM aggregation_jobs WHERE instrument_id=1 AND kind='live'").bind(now).fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(!fresh.pressure.allows_history());
            sqlx::query("UPDATE collection_targets SET enabled=true WHERE instrument_id=2").execute(&mut *db).await?;
            insert_candle_batch(db,&[Observation{open_time:DateTime::from_timestamp(now-60,0).unwrap(),..bar(2,2,"104")}],None).await?;
            reconcile_live(&pool,now).await?;
            assert!(market_data::storage::targets::admit_live(&pool,Limits::default(),now).await?);
            while buffer.try_recv().is_ok() {}
            while !sqlx::query_scalar::<_,bool>("SELECT status='queued' AND lease_token IS NULL AND cursor_unix=$1 AND checkpoint#>>'{live,phase}'='fresh' FROM aggregation_jobs WHERE instrument_id=2 AND kind='live'").bind(now).fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            drop(stop);
            Ok::<_,Error>(())
        };
        timeout(Duration::from_secs(8),async {tokio::join!(worker,observe)}).await.unwrap().1?;
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn background_aggregation() -> Result<(), Error> {
    use market_data::storage::aggregation::{Limits, history_worker};
    use tokio::time::{Duration, timeout};
    with_connections(async |db,_| {
        let schema:String=sqlx::query_scalar("SELECT current_schema()").fetch_one(&mut *db).await?;
        let options=std::env::var("TEST_DATABASE_URL").unwrap().parse::<sqlx::postgres::PgConnectOptions>()?.options([("search_path",schema.as_str())]);
        let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await?;
        insert_candle_batch(db,&[bar(1,1,"101"),bar(1,2,"102")],None).await?;
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['5m'],$1,$2,$1,$2,$1,epoch FROM candle_source_identity WHERE id=1").bind(minute(1).timestamp()).bind(minute(6).timestamp()).execute(&mut *db).await?;
        let (stop,rx)=tokio::sync::watch::channel(());
        let (fresh,buffer)=market_data::bybit::websocket::channel(64);
        for n in 0..64 {fresh.enqueue(vec![bar(1,n,"101")]).unwrap();}
        let capacity=market_data::storage::aggregation::capacity::Capacity::new(2);
        let worker=history_worker(&pool,Limits{page_size:1,..Limits::default()},30000,50,5000,rx,(&fresh.pressure,&capacity,None));
        let observe=async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(sqlx::query_scalar::<_,bool>("SELECT status='queued' AND cursor_unix=$1 FROM aggregation_jobs WHERE kind='history'").bind(minute(1).timestamp()).fetch_one(&mut *db).await?);
            drop(buffer);
            while !sqlx::query_scalar::<_,bool>("SELECT status='done' AND EXISTS(SELECT FROM aggregated_candles WHERE real_minutes=2) FROM aggregation_jobs WHERE kind='history'").fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            insert_candle_batch(db,&[Observation{high:"109".into(),..bar(1,4,"104")}],None).await?;
            while !sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM aggregated_candles WHERE real_minutes=3 AND close=104)
                AND NOT EXISTS(SELECT FROM aggregation_dirty) AND NOT EXISTS(SELECT FROM aggregation_fences)
                AND NOT EXISTS(SELECT FROM aggregation_jobs WHERE kind='repair')").fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            sqlx::query("UPDATE aggregated_candles SET provenance=provenance-'highTimeUnix'-'lowTimeUnix'").execute(&mut *db).await?;
            while !sqlx::query_scalar::<_,bool>("SELECT (provenance->>'highTimeUnix')::bigint IS NOT DISTINCT FROM $1
                AND (provenance->>'lowTimeUnix')::bigint IS NOT DISTINCT FROM $2 AND close=104 AND real_minutes=3
                AND NOT EXISTS(SELECT FROM aggregation_dirty) FROM aggregated_candles")
                .bind(minute(4).timestamp()).bind(minute(1).timestamp()).fetch_one(&mut *db).await? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let seq="SELECT last_value FROM aggregation_generation_seq";
            let before=sqlx::query_scalar::<_,i64>(seq).fetch_one(&mut *db).await?;
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert_eq!(before,sqlx::query_scalar::<_,i64>(seq).fetch_one(&mut *db).await?);
            drop(stop);
            Ok::<_,Error>(())
        };
        timeout(Duration::from_secs(5),async {tokio::join!(worker,observe)}).await.unwrap().1?;
        pool.close().await;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_reuse() -> Result<(), Error> {
    use market_data::storage::aggregation::run_history_once;
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        for (key,end) in [("first",13),("reuse",16),("dirty",21)] {
            if key=="dirty" {
                sqlx::query("INSERT INTO aggregation_dirty(instrument_id,spans) VALUES(1,int8multirange(int8range($1,$2)))").bind(at(2)).bind(at(3)).execute(&mut *other).await?;
            }
            sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
                SELECT gen_random_uuid(),1,'history',$3,ARRAY['2m','5m'],$1,$2,$1,$2,$1,epoch FROM candle_source_identity WHERE id=1").bind(at(1)).bind(at(end)).bind(key).execute(&mut *db).await?;
            assert!(run_history_once(db,true,30000,10,at(end)).await.unwrap());
            let cp:serde_json::Value=sqlx::query_scalar("SELECT checkpoint FROM aggregation_jobs WHERE request_hash=$1 AND status='done'").bind(key).fetch_one(&mut *other).await?;
            assert_eq!(cp["historyReuseInitialized"],true);
            if key=="reuse" {assert_eq!(cp["historyFloors"],json!({"2m":at(11),"5m":at(11)}));}else{assert!(cp.get("historyFloors").is_none());}
        }
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_rewind() -> Result<(), Error> {
    use market_data::storage::aggregation::{PageError, run_history_once};
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        insert_candle_batch(db,&[bar(1,2,"101"),bar(1,4,"102")],None).await?;
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,idempotency_key)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['5m'],$1,$2,$1,$2,$1,epoch,'live-warmup:window:test' FROM candle_source_identity WHERE id=1").bind(at(1)).bind(at(6)).execute(&mut *db).await?;
        assert!(run_history_once(db,true,30000,1,at(6)).await.unwrap());
        insert_candle_batch(other,&[bar(1,1,"103")],None).await?;
        assert!(run_history_once(db,true,30000,5,at(6)).await.unwrap());
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='queued' AND cursor_unix=$1 AND source_generation IS NULL AND checkpoint->'accumulators'='{}' AND NOT EXISTS(SELECT FROM aggregation_fences) FROM aggregation_jobs").bind(at(1)).fetch_one(&mut *other).await?);
        sqlx::raw_sql("CREATE FUNCTION retry_write() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'retry' USING ERRCODE='40001';END$$;
            CREATE TRIGGER retry_write BEFORE INSERT ON aggregated_candles FOR EACH ROW EXECUTE FUNCTION retry_write()").execute(&mut *other).await?;
        assert!(matches!(run_history_once(db,true,30000,5,at(6)).await,Err(PageError::Database(_))));
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='queued' AND lease_token IS NULL AND not_before>now() AND EXISTS(SELECT FROM aggregation_fences) FROM aggregation_jobs").fetch_one(&mut *other).await?);
        sqlx::raw_sql("DROP TRIGGER retry_write ON aggregated_candles; UPDATE aggregation_jobs SET not_before=now()").execute(&mut *other).await?;
        assert!(run_history_once(db,true,30000,5,at(6)).await.unwrap());
        assert_eq!(sqlx::query_scalar::<_,i32>("SELECT real_minutes FROM aggregated_candles").fetch_one(&mut *other).await?,3);
        sqlx::query("UPDATE aggregation_jobs SET status='queued',source_epoch=gen_random_uuid(),source_generation=NULL,cursor_unix=effective_from_unix").execute(&mut *other).await?;
        assert!(matches!(run_history_once(db,true,30000,5,at(6)).await,Err(PageError::EpochChanged)));
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='failed' AND error IS NOT NULL AND lease_token IS NULL FROM aggregation_jobs").fetch_one(other).await?);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_worker_cutoff() -> Result<(), Error> {
    use market_data::storage::aggregation::run_history_once;
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        let now=at(3)+59;
        insert_candle_batch(db,&[bar(1,1,"101"),bar(1,2,"102"),bar(1,3,"105")],None).await?;
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['2m','5m'],$1,$2,$1,$2,$1,epoch FROM candle_source_identity WHERE id=1").bind(at(1)).bind(at(11)).execute(&mut *db).await?;
        assert!(!run_history_once(db,false,30000,1,now).await.unwrap());
        assert!(run_history_once(db,true,30000,1,now).await.unwrap());
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='queued' AND cursor_unix=$1 AND checkpoint->'accumulators'->'5m'->>'observedMinutes'='1' FROM aggregation_jobs").bind(at(2)).fetch_one(&mut *other).await?);
        assert!(run_history_once(other,true,30000,1,now).await.unwrap());
        assert!(!run_history_once(db,true,30000,1,now).await.unwrap());
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='done' AND cursor_unix=$1 FROM aggregation_jobs").bind(at(3)).fetch_one(&mut *db).await?);
        for query in ["SELECT real_minutes,close::text,max_minute_unix FROM aggregated_candles WHERE timeframe='2m'", "SELECT real_minutes,close::text,max_minute_unix FROM aggregation_heads WHERE timeframe='5m'"]{
            assert_eq!(sqlx::query_as::<_,(i32,String,i64)>(query).fetch_one(&mut *db).await?,(2,"102".into(),at(2)));
        }
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_publish() -> Result<(), Error> {
    use market_data::{
        aggregation::HistoryCalendar,
        storage::aggregation::{PageError, claim_history, read_history_page},
    };
    use sqlx::Row;
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        insert_candle_batch(db,&[bar(1,1,"101"),bar(1,7,"102")],None).await?;
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['5m','15m'],$1,$2,$1,$2,$1,epoch FROM candle_source_identity WHERE id=1").bind(at(1)).bind(at(16)).execute(&mut *db).await?;
        let frames=["5m".into(),"15m".into()];
        sqlx::query("ALTER TABLE aggregation_jobs ADD CONSTRAINT reject_checkpoint CHECK(status<>'queued') NOT VALID").execute(&mut *db).await?;
        let mut job=claim_history(db,true,30000).await?.unwrap();
        for (start,end,fail) in [(1,6,true),(1,6,false),(6,16,false)]{
            let cp=job.get::<serde_json::Value,_>("checkpoint");
            let calendar=HistoryCalendar::plan(&frames,at(1),at(16),at(start),at(end),10,&cp).unwrap();
            let page=read_history_page(db,&job,calendar.end,10).await.unwrap();
            let output=calendar.consume(cp,&page.minutes,page.through,at(end)).unwrap();
            let result=page.publish(db,output,at(16)).await;
            if fail {
                assert!(matches!(result,Err(PageError::Database(Error::Database(ref e))) if e.constraint()==Some("reject_checkpoint")),"{result:?}");
                assert!(sqlx::query_scalar::<_,bool>("SELECT status='running' AND cursor_unix=$1 AND NOT EXISTS(SELECT FROM aggregated_candles) AND NOT EXISTS(SELECT FROM aggregation_heads) FROM aggregation_jobs").bind(at(1)).fetch_one(&mut *other).await?);
                sqlx::query("ALTER TABLE aggregation_jobs DROP CONSTRAINT reject_checkpoint").execute(&mut *db).await?;
            }else{
                result.unwrap();
                if end==6 {
                    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM aggregation_heads").fetch_one(&mut *other).await?,2);
                    job=claim_history(db,true,30000).await?.unwrap();
                }
            }
        }
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='done' AND lease_token IS NULL AND cursor_unix=$1 AND (checkpoint->'historyCoverage'->>'throughUnix')::bigint=$1 AND NOT EXISTS(SELECT FROM aggregation_fences) FROM aggregation_jobs").bind(at(16)).fetch_one(&mut *other).await?);
        assert_eq!(sqlx::query_scalar::<_,i32>("SELECT real_minutes FROM aggregated_candles ORDER BY timeframe,open_time_unix").fetch_all(other).await?,[2,1,1,0]);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_page() -> Result<(), Error> {
    use market_data::storage::aggregation::{PageError, claim_history, read_history_page};
    with_connections(async |db,other| {
        let at=|n|minute(n).timestamp();
        insert_candle_batch(db,&[bar(1,0,"99"),bar(1,1,"100.00000000000000001"),bar(1,3,"101"),bar(1,6,"102")],None).await?;
        sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,source) VALUES(1,$1,$2,'test')").bind(minute(2)).bind(minute(3)).execute(&mut *db).await?;
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['15m'],$1,$2,$1,$2,$1,epoch FROM candle_source_identity WHERE id=1").bind(at(1)).bind(at(16)).execute(&mut *db).await?;
        let job=claim_history(db,true,30000).await?.unwrap();
        let probe_used="SELECT EXISTS(SELECT FROM pg_prepared_statements WHERE statement LIKE 'SELECT extract(epoch FROM open_time)::bigint FROM candles%OFFSET%')";
        let short=read_history_page(db,&job,at(6),5).await.unwrap();
        assert_eq!((short.through,short.minutes.len()),(at(6),2));
        assert!(!sqlx::query_scalar::<_,bool>(probe_used).fetch_one(&mut *db).await?);
        let page=read_history_page(db,&job,at(6),2).await.unwrap();
        assert!(sqlx::query_scalar::<_,bool>(probe_used).fetch_one(&mut *db).await?);
        assert_eq!(page.through,at(6));
        assert_eq!(page.minutes.len(),2);
        assert_eq!(page.minutes[0].0.close,"100.00000000000000001");
        assert!(!page.minutes[0].1 && page.minutes[1].1);
        let frames=["5m".to_owned(),"15m".to_owned()];
        let cp=json!({"version":1,"accumulators":{}});
        let calendar=market_data::aggregation::HistoryCalendar::plan(&frames,at(1),at(16),at(1),at(6),5,&cp).unwrap();
        let output=calendar.consume(cp.clone(),&page.minutes,page.through,page.through).unwrap();
        let before=page.projections(db,&output).await?;
        assert_eq!(before.len(),3);
        assert_eq!(before[1]["timeframe"],"5m");
        assert!(before[1]["open"].is_null());
        assert_eq!(before[1]["quality"]["noTradeMinutes"],0);
        assert_eq!(before[2]["timeframe"],"15m");
        assert_eq!(before[2]["quality"]["noTradeMinutes"],1);
        assert_eq!(before[0]["quality"]["noTradeMinutes"],1);
        assert_eq!(before[0]["quality"]["missingMinutes"],2);
        assert_eq!(before[1]["quality"]["evaluatedThroughUnix"],at(6));
        assert_eq!(before[0]["open"],"100");
        insert_candle_batch(other,&[bar(1,2,"100")],None).await?;
        assert!(matches!(page.fence.publication(db).await,Err(PageError::SourceChanged)));
        let refreshed=read_history_page(db,&job,at(6),5).await.unwrap();
        let output=calendar.consume(cp,&refreshed.minutes,at(6),at(6)).unwrap();
        let after=refreshed.projections(db,&output).await?;
        assert_eq!(after[0]["quality"]["noTradeMinutes"],0);
        assert_eq!(after[0]["quality"]["missingMinutes"],2);
        assert_eq!(after[0]["real_minutes"],3);
        let retry=read_history_page(db,&job,at(6),2).await.unwrap();
        assert_eq!(retry.through,at(3));
        assert_eq!(retry.minutes[1].0.open_time,minute(2));
        assert!(retry.minutes[1].1);
        insert_candle_batch(other,&[bar(1,4,"101")],None).await?;
        retry.fence.publication(db).await.unwrap().0.commit().await?;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_fence() -> Result<(), Error> {
    use market_data::storage::aggregation::{HistoryFence, PageError, claim_history};
    with_connections(async |db,other| {
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['15m'],0,900,0,900,0,epoch FROM candle_source_identity WHERE id=1").execute(&mut *db).await?;
        let job=claim_history(db,true,30000).await?.unwrap();
        let page=HistoryFence::register(db,&job,180).await.unwrap();
        sqlx::query("SELECT mark_aggregation_dirty(1,180,240)").execute(&mut *other).await?;
        let (tx,_)=page.publication(db).await.unwrap();tx.commit().await?;
        let page=HistoryFence::register(db,&job,240).await.unwrap();
        sqlx::query("SELECT mark_aggregation_dirty(1,180,240)").execute(&mut *other).await?;
        assert!(matches!(page.publication(db).await,Err(PageError::SourceChanged)));
        let page=HistoryFence::register(db,&job,240).await.unwrap();
        sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second'").execute(&mut *other).await?;
        let next=claim_history(other,true,30000).await?.unwrap();
        assert!(matches!(page.publication(db).await,Err(PageError::OwnershipLost)));
        assert!(matches!(HistoryFence::register(db,&job,240).await,Err(PageError::OwnershipLost)));
        let page=HistoryFence::register(db,&next,240).await.unwrap();
        sqlx::query("UPDATE candle_source_identity SET epoch=gen_random_uuid() WHERE id=1").execute(&mut *other).await?;
        assert!(matches!(page.publication(db).await,Err(PageError::EpochChanged)));
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT cursor_unix FROM aggregation_jobs").fetch_one(db).await?,0);
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_window_claim() -> Result<(), Error> {
    use market_data::storage::aggregation::{HistoryFence, PageError, claim_history, claim_window};
    use sqlx::Row;
    with_connections(async |db,other| {
        sqlx::query("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,idempotency_key)
            SELECT gen_random_uuid(),1,'history','test',ARRAY['15m'],0,900,0,900,120,epoch,k FROM candle_source_identity CROSS JOIN
            (VALUES (NULL),('live-warmup:windows:manual'),('live-warmup:window:a')) t(k) WHERE id=1").execute(&mut *db).await?;
        assert!(claim_window(db,false,30000).await?.is_none());
        let job=claim_window(db,true,30000).await?.unwrap();
        assert_eq!(job.get::<String,_>("idempotency_key"),"live-warmup:window:a");
        assert!(claim_window(other,true,30000).await?.is_none());
        let page=HistoryFence::register(db,&job,240).await.unwrap();
        for _ in 0..2 {
            assert!(claim_history(other,true,30000).await?.is_some());
        }
        sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE idempotency_key='live-warmup:window:a'").execute(&mut *db).await?;
        let (a,b)=tokio::try_join!(claim_history(db,true,30000),claim_window(other,true,30000))?;
        assert_ne!(a.is_some(),b.is_some());
        let next=a.or(b).unwrap();
        assert_eq!(next.get::<String,_>("id"),job.get::<String,_>("id"));
        assert_eq!(next.get::<i64,_>("cursor_unix"),120);
        assert_ne!(next.get::<String,_>("lease_token"),job.get::<String,_>("lease_token"));
        assert!(matches!(page.publication(db).await,Err(PageError::OwnershipLost)));
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_lease() -> Result<(), Error> {
    use market_data::storage::aggregation::claim_history;
    use sqlx::Row;
    with_connections(async |db,other| {
        sqlx::raw_sql("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,source_generation,not_before,error)
            SELECT gen_random_uuid(),1,k,'test',ARRAY['15m'],0,900,0,900,120,gen_random_uuid(),42,now()+delay*interval '1 hour','retry'
            FROM (VALUES ('history',0),('history',1),('live',0),('repair',0)) t(k,delay)").execute(&mut *db).await?;
        assert!(claim_history(db,false,30000).await?.is_none());
        let mut tx=db.begin().await?;
        let first=claim_history(&mut tx,true,30000).await?.unwrap();
        assert!(tokio::time::timeout(std::time::Duration::from_secs(2),claim_history(other,true,30000)).await.unwrap()?.is_none());
        sqlx::query("UPDATE aggregation_jobs SET not_before=now() WHERE kind='history' AND not_before>now()").execute(&mut *other).await?;
        let second=claim_history(other,true,30000).await?.unwrap();
        assert_ne!(first.get::<String,_>("id"),second.get::<String,_>("id"));
        tx.commit().await?;
        assert!(claim_history(other,true,30000).await?.is_none());
        let token=first.get::<String,_>("lease_token");
        assert_eq!(sqlx::query("UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE status='running' AND error IS NULL AND lease_token::text=$1").bind(&token).execute(&mut *db).await?.rows_affected(),1);
        let (a,b)=tokio::try_join!(claim_history(db,true,30000),claim_history(other,true,30000))?;
        assert_ne!(a.is_some(),b.is_some());
        let resumed=a.or(b).unwrap();
        for key in ["id","source_epoch"]{assert_eq!(first.get::<String,_>(key),resumed.get::<String,_>(key));}
        assert_ne!(token,resumed.get::<String,_>("lease_token"));
        assert_eq!(resumed.get::<i64,_>("cursor_unix"),120);
        assert_eq!(resumed.get::<i64,_>("source_generation"),42);
        assert_eq!(resumed.get::<serde_json::Value,_>("checkpoint"),first.get::<serde_json::Value,_>("checkpoint"));
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn history_capacity() -> Result<(), Error> {
    use market_data::storage::aggregation::{Limits, history_rejection};
    use sqlx::Connection;
    with_connections(async |db,_| {
        let mut tx=db.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(716243921)").execute(&mut *tx).await?;
        let mut limits=Limits{jobs:2,live_reserve:1,minutes:60,bytes:i64::MAX,raw_reserve:0,targets:1,page_size:1000};
        let capacity=Some("aggregation_capacity".to_owned());
        assert_eq!(history_rejection(&mut tx,1,60,&limits).await?,None);
        assert_eq!(history_rejection(&mut tx,1,61,&limits).await?,capacity);
        sqlx::raw_sql("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
            VALUES(gen_random_uuid(),1,'history','test',ARRAY['15m'],0,60,0,900,0,gen_random_uuid())").execute(&mut *tx).await?;
        assert_eq!(history_rejection(&mut tx,1,60,&limits).await?,capacity);
        limits.live_reserve=0;
        assert_eq!(history_rejection(&mut tx,1,60,&limits).await?,None);
        assert_eq!(history_rejection(&mut tx,2,60,&limits).await?.as_deref(),Some("target_limit"));
        limits.raw_reserve=limits.bytes;
        assert_eq!(history_rejection(&mut tx,1,1,&limits).await?,capacity);
        tx.rollback().await
    }).await
}

async fn check_admission(db: &mut PgConnection, other: &mut PgConnection) -> Result<(), Error> {
    use market_data::storage::backfill::{
        AdmissionError::Limit, Limits, request_backfill as admit,
    };
    insert_candle_batch(db, &[bar(1, 0, "100"), bar(1, 2, "100")], None).await?;
    sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,source) VALUES(1,$1,$2,'test'),(1,$2,$3,'test')").bind(minute(1)).bind(minute(2)).bind(minute(3)).execute(&mut *db).await?;
    let limits = Limits {
        minutes: 1,
        jobs: 1,
        ..Default::default()
    };
    assert!(matches!(
        admit(db, 1, minute(0), minute(5), "a", limits).await,
        Err(Limit {
            resource: "work_minutes",
            requested: 2,
            ..
        })
    ));
    assert!(matches!(
        admit(
            db,
            1,
            minute(0),
            minute(4),
            "a",
            Limits { bytes: 1, ..limits }
        )
        .await,
        Err(Limit {
            resource: "database_bytes",
            ..
        })
    ));
    let (a, b) = tokio::join!(
        admit(db, 1, minute(0), minute(4), "a", limits),
        admit(other, 1, minute(0), minute(4), "b", limits)
    );
    let job = a.unwrap();
    assert_eq!(job, b.unwrap());
    sqlx::query("UPDATE backfill_jobs SET status='cancel_requested'")
        .execute(&mut *db)
        .await?;
    assert_eq!(
        job,
        admit(db, 1, minute(1), minute(3), "a", limits)
            .await
            .unwrap()
    );
    assert!(matches!(
        admit(db, 1, minute(3), minute(5), "a", limits).await,
        Err(Limit {
            resource: "queue_jobs",
            requested: 2,
            ..
        })
    ));
    assert!(sqlx::query_scalar::<_,bool>("SELECT status='queued' AND cardinality(requested_by)=2 AND requested_by @> ARRAY['a','b'] FROM backfill_jobs").fetch_one(&mut *db).await?);
    let mut tx = db.begin().await?;
    admit(&mut tx, 2, minute(0), minute(0), "plan", Limits::default())
        .await
        .unwrap();
    tx.rollback().await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM backfill_jobs")
            .fetch_one(db)
            .await?,
        1
    );
    Ok(())
}

async fn check_summary(db: &mut PgConnection, writer: &mut PgConnection) -> Result<(), Error> {
    async fn summary(db: &mut PgConnection) -> Result<Value, Error> {
        Ok(coverage_summaries(db)
            .await?
            .into_iter()
            .find(|r| r["instrumentId"] == 1)
            .unwrap())
    }
    assert!(matches!(
        build_page(db, 1, 10001).await,
        Err(Error::InvalidArgument(_))
    ));
    insert_candle_batch(writer, &[bar(1, 0, "100"), bar(1, 4, "100")], None).await?;
    sqlx::query(
        "INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,source) VALUES(1,$1,$2,'test')",
    )
    .bind(minute(2))
    .bind(minute(3))
    .execute(&mut *writer)
    .await?;
    let initial = summary(db).await?;
    assert_eq!(initial["summaryStatus"], "fresh");
    assert_eq!(initial["verifiedMinutes"], 2);
    assert_eq!(initial["missingMinutes"], 3);
    sqlx::query("UPDATE coverage_summaries SET build_complete=false,build_revision=0,build_total=99,build_verified=99 WHERE instrument_id=1").execute(&mut *db).await?;
    assert!(!build_page(db, 1, 1).await?);
    insert_candle_batch(writer, &[-1, 1, 8].map(|n| bar(1, n, "100")), None).await?;
    let stale = summary(db).await?;
    assert_eq!(stale["summaryStatus"], "stale");
    assert_eq!(stale["totalCandles"], 2);
    assert_eq!(stale["summaryRevision"], "1");
    assert_eq!(stale["sourceRevision"], "2");
    assert_eq!(stale["summaryUpdatedAt"], initial["summaryUpdatedAt"]);
    sqlx::query("UPDATE gap_verifications SET to_ts=from_ts WHERE instrument_id=1")
        .execute(&mut *writer)
        .await?;
    assert!(!build_page(writer, 1, 2).await?);
    assert!(build_page(db, 1, 2).await?);
    let fresh = summary(db).await?;
    assert_eq!(fresh["summaryStatus"], "fresh");
    assert_eq!(fresh["totalCandles"], 5);
    assert_eq!(fresh["firstMinuteUnix"], minute(-1).timestamp());
    assert_eq!(fresh["lastMinuteUnix"], minute(8).timestamp());
    assert_eq!(fresh["missingMinutes"], 5);
    assert_eq!(fresh["verifiedMinutes"], 1);
    assert_eq!(fresh["summaryRevision"], "2");
    assert!(build_page(db, 1, 1).await?);
    assert_eq!(summary(db).await?, fresh);
    sqlx::query("DELETE FROM gap_verifications WHERE instrument_id=1")
        .execute(&mut *writer)
        .await?;
    assert_eq!(summary(db).await?["verifiedMinutes"], 0);
    sqlx::query("UPDATE coverage_summaries SET total_candles=NULL,verified_minutes=NULL,build_complete=false WHERE instrument_id=1").execute(&mut *db).await?;
    let building = summary(db).await?;
    assert_eq!(building["summaryStatus"], "building");
    assert!(building["missingMinutes"].is_null());
    sqlx::query("DELETE FROM coverage_summaries WHERE instrument_id=1")
        .execute(&mut *db)
        .await?;
    assert_eq!(summary(db).await?["summaryStatus"], "unavailable");
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn coverage_ranges_and_legacy_intervals() -> Result<(), Error> {
    with_connections(check_coverage).await
}

async fn check_coverage(db: &mut PgConnection, writer: &mut PgConnection) -> Result<(), Error> {
    let at = |n| minute(n).timestamp();
    let rows = [1, 2, 5, 8].map(|n| bar(1, n, "100"));
    insert_candle_batch(writer, &rows, None).await?;
    sqlx::query(
        "INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,source) VALUES(1,$1,$2,'test')",
    )
    .bind(minute(3))
    .bind(minute(4))
    .execute(&mut *writer)
    .await?;
    let mut snap = Snapshot::begin(db).await?;
    let legacy = snap.coverage(1).await?;
    assert_eq!(
        (
            legacy.total_candles,
            legacy.first_minute_unix,
            legacy.last_minute_unix
        ),
        (4, Some(at(1)), Some(at(8)))
    );
    assert_eq!(legacy.intervals.len(), 3);
    assert_eq!(
        (legacy.gaps[0].start_unix, legacy.gaps[0].end_unix),
        (at(3), at(4))
    );
    assert!(snap.coverage(2).await?.intervals.is_empty());
    let mut q = RangeQuery {
        from_unix: at(0),
        to_unix: at(10),
        split_unix: at(5),
        limit: Some(2),
        offset: None,
    };
    let gap = |a, b| Gap {
        from_unix: at(a),
        to_unix: at(b),
    };
    let first = snap.coverage_range(1, &q).await?.unwrap();
    assert_eq!(
        (
            first.expected_minutes,
            first.present_minutes,
            first.verified_minutes,
            first.missing_minutes
        ),
        (10, 4, 2, 4)
    );
    assert_eq!(
        (first.warmup_present_minutes, first.signal_present_minutes),
        (2, 2)
    );
    assert_eq!(first.gaps, [gap(0, 1), gap(3, 5)]);
    q.offset = Some(2);
    let next = snap.coverage_range(1, &q).await?.unwrap();
    assert_eq!(
        (first.gap_count, next.gap_count, next.present_minutes),
        (4, 4, 4)
    );
    assert_eq!(next.gaps, [gap(6, 8), gap(9, 10)]);
    q.offset = None;
    insert_candle_batch(writer, &[bar(1, 3, "100")], None).await?;
    assert_eq!(
        snap.coverage_range(1, &q).await?.unwrap().present_minutes,
        4
    );
    snap.finish().await?;
    let mut snap = Snapshot::begin(db).await?;
    let late = snap.coverage_range(1, &q).await?.unwrap();
    assert_eq!(
        (
            late.present_minutes,
            late.verified_minutes,
            late.missing_minutes
        ),
        (5, 2, 3)
    );
    assert_eq!(late.gaps, [gap(0, 1), gap(4, 5)]);
    q.from_unix = at(0) + 1;
    q.split_unix = at(5) + 1;
    q.to_unix -= 1;
    let rounded = snap.coverage_range(1, &q).await?.unwrap();
    assert_eq!(
        (rounded.from_unix, rounded.split_unix, rounded.to_unix),
        (at(1), at(6), at(10))
    );
    q.split_unix = q.from_unix;
    q.to_unix = q.from_unix + 1;
    let empty = snap.coverage_range(1, &q).await?.unwrap();
    assert_eq!((empty.expected_minutes, empty.gap_count), (0, 0));
    q.from_unix = -62_135_596_800;
    q.to_unix = 253_402_300_740;
    q.split_unix = 0;
    let huge = snap.coverage_range(2, &q).await?.unwrap();
    assert_eq!(
        huge.gaps,
        [Gap {
            from_unix: q.from_unix,
            to_unix: q.to_unix
        }]
    );
    assert!(snap.coverage_range(3, &q).await?.is_none());
    q.from_unix = -119;
    assert_eq!(snap.coverage_range(2, &q).await?.unwrap().from_unix, -60);
    q.limit = Some(101);
    assert!(matches!(
        snap.coverage_range(1, &q).await,
        Err(Error::InvalidArgument(_))
    ));
    snap.finish().await
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
async fn tail_prefix_and_limits() -> Result<(), Error> {
    with_connections(check_tail).await
}

async fn check_tail(db: &mut PgConnection, writer: &mut PgConnection) -> Result<(), Error> {
    let at = |n| minute(n).timestamp();
    let guard = |instrument_id| GuardInput {
        instrument_id,
        from_unix: 0,
        to_unix: at(30),
        previous: None,
    };
    let mut query = TailQuery {
        instrument_ids: vec![2, 1, 201],
        from_unix: at(0),
        to_unix: at(4),
        read_guards: vec![guard(1)],
    };
    insert_candle_batch(
        writer,
        &[
            bar(1, -1, "99"),
            bar(1, 0, "100.000000000000000001"),
            bar(1, 2, "102"),
            bar(1, 4, "104"),
        ],
        None,
    )
    .await?;
    let mut snapshot = Snapshot::begin(db).await?;
    let bytes = snapshot.tail_batch(&query).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    let items = &body["instruments"];
    assert_eq!(items[0]["instrumentId"], 2);
    assert_eq!(items[0]["status"], "known");
    assert!(items[0].get("readGuard").is_none());
    assert_eq!(
        items[0]["missingRanges"],
        json!([{"fromUnix":at(0),"toUnix":at(4)}])
    );
    assert_eq!(items[2]["status"], "not_found");
    let item = &items[1];
    assert_eq!(item["earliestStoredOpenTimeUnix"], at(-1));
    assert_eq!(item["latestStoredOpenTimeUnix"], at(4));
    assert_eq!(item["contiguousThroughOpenTimeUnix"], at(0));
    assert_eq!(item["candles"][0]["close"], "100.000000000000000001");
    assert_eq!(
        item["missingRanges"],
        json!([{"fromUnix":at(1),"toUnix":at(2)},{"fromUnix":at(3),"toUnix":at(4)}])
    );
    query.read_guards[0].previous =
        Some(serde_json::from_value(item["readGuard"]["token"].clone()).unwrap());
    insert_candle_batch(writer, &[bar(1, 1, "101")], None).await?;
    let old: Value = serde_json::from_slice(&snapshot.tail_batch(&query).await.unwrap()).unwrap();
    assert_eq!(old["instruments"], *items);
    snapshot.finish().await?;
    let mut snapshot = Snapshot::begin(db).await?;
    let new: Value = serde_json::from_slice(&snapshot.tail_batch(&query).await.unwrap()).unwrap();
    assert_eq!(new["instruments"][1]["readGuard"]["status"], "invalid");
    assert_eq!(
        new["instruments"][1]["contiguousThroughOpenTimeUnix"],
        at(2)
    );
    query.instrument_ids = vec![1, 1];
    assert!(matches!(
        snapshot.tail_batch(&query).await,
        Err(TailError::Invalid)
    ));
    query.instrument_ids = (1..=201).collect();
    assert!(matches!(
        snapshot.tail_batch(&query).await,
        Err(TailError::Invalid)
    ));
    query.instrument_ids.pop();
    query.to_unix = at(31);
    assert!(matches!(
        snapshot.tail_batch(&query).await,
        Err(TailError::Invalid)
    ));
    snapshot.finish().await?;

    sqlx::query("INSERT INTO instruments(exchange_id,category,symbol) SELECT 1,'linear','S'||n FROM generate_series(3,200) n").execute(&mut *writer).await?;
    query.to_unix = at(30);
    query.read_guards = (1..=200).map(guard).collect();
    for ids in query.instrument_ids.chunks(40) {
        let rows: Vec<_> = ids
            .iter()
            .flat_map(|&id| (0..30).map(move |n| bar(id, n, "101")))
            .collect();
        insert_candle_batch(writer, &rows, None).await?;
    }
    let mut snapshot = Snapshot::begin(db).await?;
    let full: Value = serde_json::from_slice(&snapshot.tail_batch(&query).await.unwrap()).unwrap();
    let items = full["instruments"].as_array().unwrap();
    assert_eq!(items.len(), 200);
    for item in items {
        assert_eq!(item["candles"].as_array().unwrap().len(), 30);
        assert_eq!(item["missingRanges"], json!([]));
        assert_eq!(item["contiguousThroughOpenTimeUnix"], at(29));
        assert_eq!(item["readGuard"]["status"], "valid");
    }
    snapshot.finish().await?;
    sqlx::query("UPDATE candles SET source=repeat('x',300000) WHERE instrument_id=2")
        .execute(writer)
        .await?;
    let mut snapshot = Snapshot::begin(db).await?;
    assert!(matches!(
        snapshot.tail_batch(&query).await,
        Err(TailError::TooLarge)
    ));
    snapshot.finish().await
}

async fn read_during_insert(db: &mut PgConnection, writer: &mut PgConnection) -> Result<(), Error> {
    let price = "100.000000000000000000000000012300";
    insert_candle_batch(
        writer,
        &[
            bar(1, -1, "99"),
            bar(1, 0, price),
            bar(1, 2, "102"),
            bar(1, 3, "103"),
        ],
        None,
    )
    .await?;
    let mut snapshot = Snapshot::begin(db).await?;
    let first = snapshot
        .page(1, minute(0), minute(3), None, Some(1), Purpose::Standard)
        .await?;
    assert_eq!(first.next_cursor_unix, Some(minute(0).timestamp()));
    assert_eq!(first.candles[0].close, price);
    assert_eq!(first.candles[0].quote_turnover, "150.25");
    insert_candle_batch(writer, &[bar(1, 1, "101")], None).await?;
    let second = snapshot
        .page(
            1,
            minute(0),
            minute(3),
            first.next_cursor_unix,
            Some(1),
            Purpose::Standard,
        )
        .await?;
    assert_eq!(second.candles[0].open_time_unix, minute(2).timestamp());
    assert_eq!(second.next_cursor_unix, None);
    let guard = |instrument_id, previous| GuardInput {
        instrument_id,
        from_unix: minute(1).timestamp(),
        to_unix: minute(2).timestamp(),
        previous,
    };
    let initial = snapshot
        .guards(&[guard(1, None), guard(2, None), guard(3, None)])
        .await?;
    assert_eq!(initial[&1].status, Status::Valid);
    assert_eq!(initial[&2].token.as_ref().unwrap().revision, "0");
    assert_eq!(initial[&3].status, Status::Unknown);
    assert!(initial[&3].token.is_none());
    let previous = initial[&1].token.clone().unwrap();
    assert_eq!(previous.revision, "1");
    snapshot.finish().await?;
    let mut fresh = Snapshot::begin(db).await?;
    let page = fresh
        .page(1, minute(0), minute(3), None, None, Purpose::WindowWarmup)
        .await?;
    assert_eq!(page.candles.len(), 3);
    let mut input = guard(1, Some(previous.clone()));
    let changed = fresh.guards(std::slice::from_ref(&input)).await?;
    assert_eq!(changed[&1].status, Status::Invalid);
    assert_eq!(changed[&1].token.as_ref().unwrap().revision, "2");
    for (lo, hi) in [(0, 1), (1, 1), (2, 3)] {
        input.from_unix = minute(lo).timestamp();
        input.to_unix = minute(hi).timestamp();
        assert_eq!(
            fresh.guards(std::slice::from_ref(&input)).await?[&1].status,
            Status::Valid
        );
    }
    input.to_unix = 9_007_199_254_740_960;
    input.previous.as_mut().unwrap().revision = "9".repeat(128);
    assert_eq!(fresh.guards(&[input]).await?[&1].status, Status::Unknown);
    fresh.finish().await?;
    for (sql, has_token) in [
        (
            "UPDATE candle_insert_heads SET pruned_through_revision=2 WHERE instrument_id=1",
            true,
        ),
        (
            "UPDATE candle_insert_heads SET pruned_through_revision=0 WHERE instrument_id=1; UPDATE candle_source_identity SET epoch=gen_random_uuid()",
            true,
        ),
        (
            "DELETE FROM candle_insert_journal WHERE instrument_id=1 AND revision=1",
            false,
        ),
    ] {
        sqlx::raw_sql(sql).execute(&mut *writer).await?;
        let mut snapshot = Snapshot::begin(db).await?;
        let checked = snapshot.guards(&[guard(1, Some(previous.clone()))]).await?;
        assert_eq!(checked[&1].status, Status::Unknown);
        assert_eq!(checked[&1].token.is_some(), has_token);
        snapshot.finish().await?;
    }
    Ok(())
}
