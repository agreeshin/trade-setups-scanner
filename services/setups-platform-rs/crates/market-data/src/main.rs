use std::{env, io, net::Ipv4Addr, time::Duration};

use axum::{Json, Router, extract::State, http::StatusCode, routing::get};
use chrono::{SecondsFormat, Utc};
use market_data::migrations;
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{net::TcpListener, time::timeout};

fn app(pool: PgPool) -> Router {
    Router::new()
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = env::var("HOST").unwrap_or_else(|_| Ipv4Addr::LOCALHOST.to_string());
    let port = env::var("PORT").map_or(Ok(8081), |value| value.parse::<u16>())?;
    let url = env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is required")?;
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect_lazy(&url)
        .map_err(|_| "invalid DATABASE_URL")?;
    let migrate_only = match env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => false,
        [command] if command == "migrate" => true,
        _ => return Err("usage: market-data [migrate]".into()),
    };
    let applied = migrations::run(&mut *pool.acquire().await?).await?;
    eprintln!("market-data migrations applied={applied}");
    if migrate_only {
        pool.close().await;
        return Ok(());
    }
    let shutdown = shutdown_signal()?;
    let listener = TcpListener::bind((host.as_str(), port)).await?;
    eprintln!("market-data listening on {}", listener.local_addr()?);
    let result = axum::serve(listener, app(pool.clone()))
        .with_graceful_shutdown(shutdown)
        .await;
    pool.close().await;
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

    async fn probe(pool: PgPool, path: &str, expected: StatusCode) -> Value {
        let request = Request::get(path).body(Body::empty()).unwrap();
        let response = app(pool).oneshot(request).await.unwrap();
        assert_eq!(response.status(), expected);
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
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
