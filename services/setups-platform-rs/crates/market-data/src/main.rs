mod export;
mod openapi;
mod v1;

use std::{env, io, net::Ipv4Addr, time::Duration};

use axum::{Json, Router, extract::State, http::StatusCode, routing::get};
use chrono::{SecondsFormat, Utc};
use market_data::{
    migrations,
    storage::summaries::{PAGE_ROWS, build_coverage_summary_page},
};
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    net::TcpListener,
    sync::watch,
    time::{sleep, timeout},
};

async fn summary_builder(pool: &PgPool, mut stop: watch::Receiver<()>) {
    let mut after = 0;
    loop {
        let next = async {
            let mut db = pool.acquire().await?;
            let id = sqlx::query_scalar::<_, i32>(
                "SELECT instrument_id FROM coverage_summaries WHERE NOT build_complete
                 ORDER BY instrument_id <= $1, instrument_id LIMIT 1",
            )
            .bind(after)
            .fetch_optional(&mut *db)
            .await?;
            Ok::<_, sqlx::Error>((db, id))
        };
        // Selection is cancellable. Once admitted, finish one transaction before stopping.
        let selected = tokio::select! {
            biased;
            _ = stop.changed() => return,
            result = next => result,
        };
        let result = match selected {
            Ok((mut db, Some(id))) => {
                after = id;
                build_coverage_summary_page(&mut db, id, PAGE_ROWS)
                    .await
                    .map(|_| true)
            }
            Ok((_, None)) => Ok(false),
            Err(error) => Err(error),
        };
        let delay = match result {
            Ok(true) => Duration::from_millis(100),
            Ok(false) => Duration::from_secs(5),
            Err(error) => {
                let code = error.as_database_error().and_then(|e| e.code());
                let kind = match error {
                    sqlx::Error::PoolTimedOut => "pool_timeout",
                    sqlx::Error::Database(_) => "database",
                    sqlx::Error::RowNotFound => "missing_metadata",
                    sqlx::Error::Io(_) => "io",
                    _ => "storage",
                };
                eprintln!(
                    "market-data coverage failed cursor={after} kind={kind} sqlstate={code:?}"
                );
                Duration::from_secs(5)
            }
        };
        tokio::select! {
            _ = stop.changed() => return,
            _ = sleep(delay) => (),
        }
    }
}

use market_data::storage::backfill::Limits;

fn backfill_limits() -> Result<Limits, String> {
    let mut limits = Limits::default();
    for (name, target) in [
        ("BACKFILL_MAX_PENDING_JOBS", &mut limits.jobs),
        ("BACKFILL_MAX_WORK_MINUTES", &mut limits.minutes),
        ("MARKET_DATA_MAX_DATABASE_BYTES", &mut limits.bytes),
        (
            "BACKFILL_ESTIMATED_BYTES_PER_MINUTE",
            &mut limits.bytes_per_minute,
        ),
    ] {
        if let Some(raw) = env::var_os(name) {
            *target = raw
                .to_str()
                .and_then(|s| s.trim().parse::<i64>().ok())
                .filter(|v| (1..=9_007_199_254_740_991).contains(v))
                .ok_or_else(|| format!("{name} must be a positive safe integer"))?;
        }
    }
    let a = &mut limits.aggregation;
    a.bytes = limits.bytes;
    for (key, value, min, max) in [
        ("AGGREGATION_PAGE_SIZE", &mut a.page_size, 1, 5000),
        ("AGGREGATION_MAX_PENDING_JOBS", &mut a.jobs, 1, 1000),
        ("AGGREGATION_MAX_WORK_MINUTES", &mut a.minutes, 1, i64::MAX),
        (
            "AGGREGATION_RAW_RESERVE_BYTES",
            &mut a.raw_reserve,
            1,
            i64::MAX,
        ),
        ("AGGREGATION_MAX_INSTRUMENTS", &mut a.targets, 1, 10000),
        (
            "AGGREGATION_LIVE_RESERVE_JOBS",
            &mut a.live_reserve,
            0,
            1000,
        ),
    ] {
        if let Ok(raw) = env::var(key) {
            *value = raw
                .parse()
                .ok()
                .filter(|v| (min..=max).contains(v))
                .ok_or_else(|| format!("invalid {key}"))?;
        }
    }
    Ok(limits)
}

fn app(pool: PgPool, keys: &str, limits: Limits) -> Router {
    Router::new()
        .nest("/v1", v1::routes(keys))
        .layer(axum::Extension(limits))
        .route("/health", get(health))
        .route("/ready", get(ready))
        .with_state(pool)
}

async fn health() -> Json<Value> {
    Json(json!({
        "status": "ok",
        "service": "market-data",
        "time": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    }))
}

async fn ready(State(pool): State<PgPool>) -> (StatusCode, Json<Value>) {
    let check = sqlx::query("SELECT 1").execute(&pool);
    let (code, status, database) = match timeout(Duration::from_secs(2), check).await {
        Ok(Ok(_)) => (
            StatusCode::OK,
            "ready",
            json!({"name":"database", "ok":true}),
        ),
        failure => {
            let detail = match failure {
                Err(_) => "database check timed out",
                _ => "database unavailable",
            };
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "not_ready",
                json!({"name":"database", "ok":false, "detail":detail}),
            )
        }
    };
    (
        code,
        Json(json!({"status":status, "service":"market-data", "checks":[database]})),
    )
}

fn pools(url: &str, workers: usize) -> Result<(PgPool, PgPool), &'static str> {
    let htf = market_data::storage::aggregation::capacity::BASE_CONNECTIONS + workers.min(3) as u32;
    let open = |max| {
        PgPoolOptions::new()
            .max_connections(max)
            .connect_lazy(url)
            .map_err(|_| "invalid DATABASE_URL")
    };
    Ok((open(10 - htf)?, open(htf)?))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if env::args().skip(1).eq(["openapi"]) {
        serde_json::to_writer_pretty(io::stdout().lock(), &openapi::document()?)?;
        return Ok(());
    }
    let url = env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is required")?;
    let migrate_only = match env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => false,
        [command] if command == "migrate" => true,
        [command, dir] if command == "export" && !dir.trim().is_empty() => {
            return export::run(&url, dir).await;
        }
        _ => return Err("usage: market-data [migrate|openapi|export <output-directory>]".into()),
    };
    let host = env::var("HOST").unwrap_or_else(|_| Ipv4Addr::LOCALHOST.to_string());
    let port = env::var("PORT").map_or(Ok(8081), |value| value.parse::<u16>())?;
    let fresh = if migrate_only {
        Default::default()
    } else {
        market_data::bybit::FreshOptions::from_env()?
    };
    let rest = if migrate_only {
        Default::default()
    } else {
        market_data::bybit::gate::RestOptions::from_env()?
    };
    let workers = match env::var_os("AGGREGATION_CATCHUP_WORKERS") {
        _ if migrate_only => 0,
        None => 0,
        Some(raw) => raw
            .to_str()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| *n <= 16)
            .ok_or("invalid AGGREGATION_CATCHUP_WORKERS")?,
    };
    let extra_live = match env::var_os("AGGREGATION_LIVE_WORKERS") {
        _ if migrate_only => 0,
        None => 0,
        Some(raw) => raw
            .to_str()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| (1..=16).contains(n))
            .ok_or("invalid AGGREGATION_LIVE_WORKERS")?
            .saturating_sub(1)
            .min(3),
    };
    let dispatch = env::var_os("HISTORY_DISPATCH_DIR")
        .filter(|dir| !migrate_only && !dir.is_empty())
        .as_deref()
        .map(|dir| market_data::history_dispatch::Dispatcher::new(dir.as_ref()))
        .transpose()?;
    let (pool, aggregation) = pools(&url, workers + extra_live)?;
    let applied = migrations::run(&mut *pool.acquire().await?).await?;
    eprintln!("market-data migrations applied={applied}");
    if migrate_only {
        tokio::join!(pool.close(), aggregation.close());
        return Ok(());
    }
    let shutdown = shutdown_signal()?;
    let listener = TcpListener::bind((host.as_str(), port)).await?;
    eprintln!("market-data listening on {}", listener.local_addr()?);
    let (stop, stopped) = watch::channel(());
    let keys = env::var("API_KEYS").unwrap_or_default();
    let gate = std::sync::Arc::new(
        market_data::bybit::gate::Gate::restore(&mut *pool.acquire().await?, rest).await?,
    );
    let listing = v1::Listing(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
        reqwest::Url::parse("https://api.bybit.com")?,
        gate.clone(),
    );
    let limits = backfill_limits()?;
    let bounded = |key: &str, default: i32, max: i32| -> Result<i32, String> {
        match env::var_os(key) {
            None => Ok(default),
            Some(raw) => raw
                .to_str()
                .and_then(|v| v.parse().ok())
                .filter(|v| (1..=max).contains(v))
                .ok_or_else(|| format!("invalid {key}")),
        }
    };
    let lease = bounded("AGGREGATION_LEASE_MS", 30000, 300000)?;
    let tick = bounded("AGGREGATION_TICK_MS", 1000, 30000)?;
    let statement = bounded("AGGREGATION_STATEMENT_TIMEOUT_MS", 5000, 30000)?;
    let aggregate_stop = stopped.clone();
    let mut live_stop = stopped.clone();
    let execution_stop = stopped.clone();
    let monitor_stop = stopped.clone();
    let catchup_stop = stopped.clone();
    let capacity = std::sync::Arc::new(
        market_data::storage::aggregation::capacity::Capacity::with_fresh(workers, extra_live),
    );
    let monitor = capacity.clone();
    let router = app(pool.clone(), &keys, limits)
        .layer(axum::Extension(listing.clone()))
        .layer(axum::Extension(capacity.clone()))
        .layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let monitor = monitor.clone();
                async move {
                    let start = tokio::time::Instant::now();
                    let response = next.run(request).await;
                    monitor.foreground(start.elapsed());
                    response
                }
            },
        ));
    let owner = if env::var("BYBIT_INGEST_ENABLED").as_deref() == Ok("1") {
        Some(market_data::backfill::start(&pool).await?)
    } else {
        None
    };
    let history_stop = stopped.clone();
    let queue = market_data::bybit::websocket::configured_channel(4096, fresh);
    let pressure = queue.0.pressure.clone();
    let history = async {
        if let Some(mut owner) = owner {
            let mut stop_plans = history_stop.clone();
            let schedule = async {
                let mut pulse = tokio::time::interval(Duration::from_secs(30));
                pulse.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {biased; _=stop_plans.changed()=>return Ok(()), _=pulse.tick()=>{}}
                    let advance = async {
                        market_data::storage::backfill::collect_once(
                            &mut *pool.acquire().await?,
                            Utc::now(),
                            limits,
                        )
                        .await
                    };
                    if let Err(e) = advance.await {
                        eprintln!("collection_tail_failed: {e}");
                    }
                    if let Err(e) =
                        market_data::storage::backfill::dispatch_plan(&pool, None, limits).await
                    {
                        eprintln!("history_schedule_failed: {e}");
                    }
                }
            };
            tokio::try_join!(
                schedule,
                market_data::bybit::minutes::fallback(
                    &pool,
                    &capacity,
                    &listing.0,
                    &listing.1,
                    &listing.2,
                    fresh,
                    history_stop.clone()
                ),
                market_data::bybit::websocket::worker(
                    &pool,
                    &capacity,
                    "wss://stream.bybit.com/v5/public/linear",
                    fresh,
                    history_stop.clone(),
                    queue
                ),
                market_data::backfill::worker(
                    &pool,
                    &listing.0,
                    &listing.1,
                    &listing.2,
                    &mut owner,
                    history_stop,
                    &pressure,
                )
            )?;
            owner.close().await?;
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let server = axum::serve(listener, router).with_graceful_shutdown(async move {
        shutdown.await;
        gate.stop();
        drop(stop);
    });
    let result = tokio::try_join!(
        async {
            market_data::storage::aggregation::catchup_workers(
                &aggregation,
                limits.aggregation,
                lease,
                tick,
                statement,
                catchup_stop,
                (&pressure, &capacity, dispatch.as_ref()),
            )
            .await;
            Ok(())
        },
        async {
            capacity
                .monitor(
                    &aggregation,
                    limits.aggregation.page_size,
                    &pressure,
                    monitor_stop,
                )
                .await?;
            Ok(())
        },
        async {
            market_data::storage::aggregation::live_worker(
                &aggregation,
                limits.aggregation,
                lease,
                tick,
                statement,
                execution_stop,
                (&pressure, &capacity),
            )
            .await;
            Ok(())
        },
        async {
            let mut pulse = tokio::time::interval(Duration::from_millis(tick as u64));
            let mut after = 0;
            let mut dirty_after = 0;
            pulse.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased; _=live_stop.changed()=>break, _=pulse.tick()=>{}}
                if let Err(e) = market_data::storage::targets::reconcile_page(
                    &aggregation,
                    Utc::now().timestamp(),
                    &mut after,
                )
                .await
                {
                    eprintln!(
                        "market-data live reconciliation failed sqlstate={:?}",
                        e.as_database_error().and_then(|d| d.code())
                    );
                }
                let now = Utc::now().timestamp();
                let cleanup = async {
                    market_data::storage::aggregation::clear_published_minute(
                        &mut *aggregation.acquire().await?,
                        dirty_after,
                        now - now % 60,
                    )
                    .await
                };
                match cleanup.await {
                    Ok(next) => dirty_after = next,
                    Err(e) => eprintln!(
                        "market-data minute acknowledgement failed sqlstate={:?}",
                        e.as_database_error().and_then(|d| d.code())
                    ),
                }
            }
            Ok(())
        },
        async {
            server.await?;
            Ok(())
        },
        async {
            summary_builder(&pool, stopped).await;
            Ok(())
        },
        async {
            market_data::storage::aggregation::history_worker(
                &aggregation,
                limits.aggregation,
                lease,
                tick,
                statement,
                aggregate_stop,
                (&pressure, &capacity, dispatch.as_ref()),
            )
            .await;
            Ok(())
        },
        history
    );
    tokio::join!(pool.close(), aggregation.close());
    result?;
    Ok(())
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => (),
            _ = terminate.recv() => (),
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    Ok(async { tokio::signal::ctrl_c().await.expect("listen for Ctrl+C") })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use sqlx::postgres::PgConnectOptions;
    use tower::ServiceExt;

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn builder_skips_failure_and_drains_current_page() -> Result<(), sqlx::Error> {
        let url = env::var("TEST_DATABASE_URL").unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .after_connect(|db, _| {
                Box::pin(async move {
                    sqlx::query("SET search_path=md_builder")
                        .execute(db)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await?;
        let mut db = pool.acquire().await?;
        sqlx::query("CREATE SCHEMA md_builder")
            .execute(&mut *db)
            .await?;
        let result=async {
            migrations::run(&mut db).await?;
            sqlx::raw_sql("INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit');
                INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A'),(1,'linear','B'),(1,'linear','C');
                UPDATE coverage_summaries SET build_complete=false;
                CREATE FUNCTION stall_page() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                    IF NEW.instrument_id=1 THEN RAISE EXCEPTION 'test failed page'; END IF;
                    IF NEW.instrument_id=2 THEN PERFORM pg_sleep(0.6); END IF;
                    RETURN NEW; END $$;
                CREATE TRIGGER stall BEFORE UPDATE ON coverage_summaries FOR EACH ROW EXECUTE FUNCTION stall_page()")
                .execute(&mut *db).await?;
            let (stop,stopped)=watch::channel(());
            let observe=async {
                while !sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND wait_event='PgSleep' AND query LIKE 'WITH head AS (%')")
                    .fetch_one(&mut *db).await? {
                    sleep(Duration::from_millis(25)).await;
                }
                drop(stop);
                Ok::<_,sqlx::Error>(())
            };
            let ((),observed)=timeout(Duration::from_secs(9),async {tokio::join!(summary_builder(&pool,stopped),observe)}).await.map_err(|_|sqlx::Error::Protocol("builder did not drain".into()))?;
            observed?;
            sqlx::query_scalar::<_,bool>("SELECT build_complete FROM coverage_summaries ORDER BY instrument_id").fetch_all(&mut *db).await
        }.await;
        sqlx::query("DROP SCHEMA md_builder CASCADE")
            .execute(&mut *db)
            .await?;
        drop(db);
        pool.close().await;
        assert_eq!(result?, [false, true, false]);
        Ok(())
    }

    async fn probe(pool: PgPool, path: &str, expected: StatusCode) -> Value {
        let request = Request::get(path).body(Body::empty()).unwrap();
        let response = app(pool, "", Limits::default())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL"]
    async fn isolated_pools() -> Result<(), sqlx::Error> {
        for (workers, max) in [(0, 3), (2, 5), (16, 6)] {
            let (api, htf) = pools(&env::var("TEST_DATABASE_URL").unwrap(), workers).unwrap();
            assert_eq!(api.options().get_max_connections(), 10 - max);
            assert_eq!(htf.options().get_max_connections(), max);
            let mut held = Vec::new();
            for _ in 0..max {
                held.push(htf.acquire().await?);
            }
            assert!(htf.try_acquire().is_none());
            probe(api.clone(), "/ready", StatusCode::OK).await;
            drop(held);
            tokio::join!(api.close(), htf.close());
            assert_eq!((api.size(), htf.size()), (0, 0));
        }
        Ok(())
    }

    #[tokio::test]
    async fn database_failure_affects_readiness_not_liveness() {
        let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
        pool.close().await;
        let body = probe(pool.clone(), "/health", StatusCode::OK).await;
        assert_eq!(body["status"], "ok");
        assert_eq!(body["service"], "market-data");
        chrono::DateTime::parse_from_rfc3339(body["time"].as_str().unwrap()).unwrap();
        let body = probe(pool, "/ready", StatusCode::SERVICE_UNAVAILABLE).await;
        assert_eq!(
            body,
            json!({
                "service":"market-data", "status":"not_ready",
                "checks":[{"name":"database", "ok":false, "detail":"database unavailable"}]
            })
        );
    }

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL"]
    async fn ready_with_postgres() {
        let pool = PgPool::connect(&env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let body = probe(pool.clone(), "/ready", StatusCode::OK).await;
        assert_eq!(
            body,
            json!({
                "service":"market-data", "status":"ready",
                "checks":[{"name":"database", "ok":true}]
            })
        );
        pool.close().await;
    }
}
