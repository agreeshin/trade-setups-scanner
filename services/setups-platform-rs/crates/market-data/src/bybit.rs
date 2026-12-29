pub mod gate;
pub mod minutes;
pub mod websocket;

use reqwest::{Client, Url};
use serde::Deserialize;
use std::{collections::BTreeSet, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreshOptions {
    pub ws_shard_symbols: usize,
    pub ws_max_payload_bytes: usize,
    pub tick_ms: usize,
    pub fallback_delay_ms: usize,
    pub repair_minutes: usize,
    pub max_symbols: usize,
    pub concurrency: usize,
    pub batch_max_rows: usize,
    pub batch_max_bytes: usize,
    pub batch_dwell_ms: usize,
    pub batch_transaction_timeout_ms: usize,
}

impl Default for FreshOptions {
    fn default() -> Self {
        Self::parse(|_| Err(std::env::VarError::NotPresent)).expect("valid fresh defaults")
    }
}

fn bounded_options(
    get: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> impl Fn(&str, usize, usize) -> Result<usize, String> {
    move |key, default, max| match get(key) {
        Err(std::env::VarError::NotPresent) => Ok(default),
        value => value
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|n| (1..=max).contains(n))
            .ok_or_else(|| format!("{key} must be an integer in 1..={max}")),
    }
}

impl FreshOptions {
    pub fn from_env() -> Result<Self, String> {
        Self::parse(|key| std::env::var(key))
    }

    fn parse(get: impl Fn(&str) -> Result<String, std::env::VarError>) -> Result<Self, String> {
        let bounded = bounded_options(get);
        Ok(Self {
            ws_shard_symbols: bounded("BYBIT_WS_SHARD_SYMBOLS", 200, 200)?,
            ws_max_payload_bytes: bounded("BYBIT_WS_MAX_PAYLOAD_BYTES", 256 * 1024, 1024 * 1024)?,
            tick_ms: bounded("BYBIT_FRESH_TICK_MS", 2000, 10000)?,
            fallback_delay_ms: bounded("BYBIT_FRESH_FALLBACK_DELAY_MS", 3000, 60000)?,
            repair_minutes: bounded("BYBIT_FRESH_REPAIR_MINUTES", 5, 30)?,
            max_symbols: bounded("BYBIT_FRESH_MAX_SYMBOLS", 4096, 10000)?,
            concurrency: bounded("BYBIT_FRESH_CONCURRENCY", 8, 16)?,
            batch_max_rows: bounded("BYBIT_FRESH_BATCH_MAX_ROWS", 256, 256)?,
            batch_max_bytes: bounded("BYBIT_FRESH_BATCH_MAX_BYTES", 65536, 1048576)?,
            batch_dwell_ms: bounded("BYBIT_FRESH_BATCH_DWELL_MS", 25, 1000)?,
            batch_transaction_timeout_ms: bounded(
                "BYBIT_FRESH_BATCH_TRANSACTION_TIMEOUT_MS",
                5000,
                30000,
            )?,
        })
    }
}

#[test]
fn fresh_options() {
    use std::env::VarError::NotPresent;
    let defaults = FreshOptions::parse(|_| Err(NotPresent)).unwrap();
    assert_eq!(
        defaults,
        FreshOptions {
            ws_shard_symbols: 200,
            ws_max_payload_bytes: 256 * 1024,
            tick_ms: 2000,
            fallback_delay_ms: 3000,
            repair_minutes: 5,
            max_symbols: 4096,
            concurrency: 8,
            batch_max_rows: 256,
            batch_max_bytes: 65536,
            batch_dwell_ms: 25,
            batch_transaction_timeout_ms: 5000,
        }
    );
    for (suffix, max) in [
        ("WS_SHARD_SYMBOLS", 200),
        ("WS_MAX_PAYLOAD_BYTES", 1048576),
        ("FRESH_TICK_MS", 10000),
        ("FRESH_FALLBACK_DELAY_MS", 60000),
        ("FRESH_REPAIR_MINUTES", 30),
        ("FRESH_MAX_SYMBOLS", 10000),
        ("FRESH_CONCURRENCY", 16),
        ("FRESH_BATCH_MAX_ROWS", 256),
        ("FRESH_BATCH_MAX_BYTES", 1048576),
        ("FRESH_BATCH_DWELL_MS", 1000),
        ("FRESH_BATCH_TRANSACTION_TIMEOUT_MS", 30000),
    ] {
        let name = format!("BYBIT_{suffix}");
        let load = |raw: &str| {
            FreshOptions::parse(|k| (k == name).then(|| raw.to_owned()).ok_or(NotPresent))
        };
        assert_ne!(load("1").unwrap(), defaults);
        load(&max.to_string()).unwrap();
        for bad in ["", "0", "-1", "1.5", "Infinity", &(max + 1).to_string()] {
            assert!(load(bad).unwrap_err().contains(&name));
        }
    }
}

#[derive(Debug)]
pub enum ListingError {
    Decimal { field: &'static str, at_ms: i64 },
    IpBan,
    Interrupted,
    InvalidJson,
    Admission(gate::AdmissionError),
    Persistence(sqlx::Error),
    Transport(reqwest::Error),
    Api(i64),
    InvalidPage,
    Oversized,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Envelope {
    ret_code: i64,
    result: Option<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page<T> {
    list: Vec<T>,
    next_page_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
    symbol: String,
    status: String,
    contract_type: Option<String>,
    quote_coin: Option<String>,
}

fn wait_time(headers: &reqwest::header::HeaderMap, api: bool) -> Duration {
    let now = chrono::Utc::now().timestamp_millis();
    let header = |key: &str| headers.get(key).and_then(|v| v.to_str().ok());
    let retry = header("retry-after")
        .and_then(|s| {
            s.parse::<f64>()
                .ok()
                .filter(|n| n.is_finite() && *n >= 0.)
                .map(|n| (n * 1000.).ceil() as i64)
                .or_else(|| {
                    chrono::DateTime::parse_from_rfc2822(s)
                        .ok()
                        .map(|d| d.timestamp_millis() - now)
                })
        })
        .unwrap_or(0);
    let reset = if api {
        header("x-bapi-limit-reset-timestamp")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0)
            .saturating_sub(now)
    } else {
        0
    };
    Duration::from_millis(retry.max(reset).clamp(1000, 253402300799999 - now) as u64)
}

pub async fn linear_perpetual_usdt_symbols(
    client: &Client,
    base: &Url,
    gate: &gate::Gate,
    pool: Option<&sqlx::PgPool>,
) -> Result<Vec<String>, ListingError> {
    let mut symbols = BTreeSet::new();
    let mut cursor = None::<String>;
    for _ in 0..10 {
        let mut url = base.clone();
        url.set_path("/v5/market/instruments-info");
        url.set_query(Some("category=linear&limit=1000"));
        if let Some(value) = cursor.as_ref() {
            url.query_pairs_mut().append_pair("cursor", value);
        }
        let page: Page<Contract> =
            request_page(client, url, gate, pool, gate::Priority::History, 6).await?;
        for row in page.list {
            if row.status == "Trading"
                && row.contract_type.as_deref() == Some("LinearPerpetual")
                && row.quote_coin.as_deref() == Some("USDT")
            {
                symbols.insert(row.symbol);
            }
        }
        cursor = page.next_page_cursor.filter(|s| !s.is_empty());
        if cursor.is_none() {
            break;
        }
    }
    Ok(symbols.into_iter().collect())
}

async fn request_page<T: serde::de::DeserializeOwned>(
    client: &Client,
    url: Url,
    gate: &gate::Gate,
    pool: Option<&sqlx::PgPool>,
    priority: gate::Priority,
    attempts: u8,
) -> Result<Page<T>, ListingError> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        let mut abort = gate.1.subscribe();
        let permit = gate
            .acquire(priority)
            .await
            .map_err(ListingError::Admission)?;
        let result = fetch_page(client, url.clone(), gate, pool, &mut abort).await;
        drop(permit);
        let error = match result {
            Ok(page) => return Ok(page),
            Err(e) => e,
        };
        if attempt == attempts {
            return Err(error);
        }
        match &error {
            ListingError::Api(10006) | ListingError::IpBan | ListingError::Interrupted => {
                continue;
            }
            ListingError::Transport(e) if e.status().is_some_and(|s| s == 429) => continue,
            ListingError::Transport(e) if e.status().is_some_and(|s| !s.is_server_error()) => {
                return Err(error);
            }
            ListingError::Transport(_) | ListingError::InvalidJson => {}
            _ => return Err(error),
        }
        tokio::select! {
            _=abort.changed()=>{},
            _=tokio::time::sleep(Duration::from_millis(100 << (attempt-1)))=>{},
        }
    }
}

async fn fetch_page<T: serde::de::DeserializeOwned>(
    client: &Client,
    url: Url,
    gate: &gate::Gate,
    pool: Option<&sqlx::PgPool>,
    abort: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<Page<T>, ListingError> {
    let read = async {
        let mut response = client
            .get(url)
            .timeout(gate.2)
            .send()
            .await
            .map_err(ListingError::Transport)?;
        let mut bytes = Vec::new();
        if response.status() == 200 || response.status() == 403 {
            while let Some(chunk) = response.chunk().await.map_err(ListingError::Transport)? {
                if bytes.len() + chunk.len() > 8 * 1024 * 1024 {
                    return Err(ListingError::Oversized);
                }
                bytes.extend_from_slice(&chunk);
            }
        }
        Ok((response, bytes))
    };
    // Only interrupt network I/O, never the durable cooldown write.
    let (response, bytes) = tokio::select! {biased;
        _=abort.changed()=>return Err(ListingError::Interrupted),
        result=read=>result?,
    };
    let pause = async |wait: Duration, ban: bool| {
        let until = tokio::time::Instant::now() + wait;
        if let Some(db) = pool {
            gate.persist_throttle(db, until, ban)
                .await
                .map_err(ListingError::Persistence)?;
        } else {
            gate.throttle(until, ban);
        }
        Ok::<_, ListingError>(())
    };
    if response.status() == 403
        && bytes
            .windows(b"access too frequent".len())
            .any(|w| w.eq_ignore_ascii_case(b"access too frequent"))
    {
        pause(wait_time(response.headers(), false), true).await?;
        return Err(ListingError::IpBan);
    }
    if response.status() == 429 {
        pause(wait_time(response.headers(), false), false).await?;
    }
    response
        .error_for_status_ref()
        .map_err(ListingError::Transport)?;
    if response.status() != 200 {
        return Err(ListingError::InvalidPage);
    }
    let envelope: Envelope = serde_json::from_slice(&bytes).map_err(|e| {
        if e.is_data() {
            ListingError::InvalidPage
        } else {
            ListingError::InvalidJson
        }
    })?;
    if envelope.ret_code == 10006 {
        pause(wait_time(response.headers(), true), false).await?;
    }
    if envelope.ret_code != 0 {
        return Err(ListingError::Api(envelope.ret_code));
    }
    let page: Page<T> = serde_json::from_value(envelope.result.ok_or(ListingError::InvalidPage)?)
        .map_err(|_| ListingError::InvalidPage)?;
    if page.list.len() > 1000 {
        return Err(ListingError::Oversized);
    }
    gate.success();
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::Query, routing::get};
    use serde_json::json;
    use std::collections::HashMap;

    #[tokio::test]
    async fn configured_request_timeout() {
        let options = gate::RestOptions::parse(|key| match key {
            "BYBIT_REQUEST_TIMEOUT_MS" => Ok("100".into()),
            _ => Err(std::env::VarError::NotPresent),
        })
        .unwrap();
        let gate = gate::Gate::configured(tokio::time::Instant::now(), options);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let client = Client::builder().no_proxy().build().unwrap();
        let stalled = async {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut headers = BufReader::new(&mut socket).lines();
            while !headers.next_line().await.unwrap().unwrap().is_empty() {}
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 42\r\n\r\n{")
                .await
                .unwrap();
            std::future::pending::<()>().await
        };
        tokio::select! {
            result = request_page::<Contract>(&client,url,&gate,None,gate::Priority::Fresh,1) => {
                let error = result.err().expect("incomplete HTTP body");
                assert!(matches!(&error,ListingError::Transport(e) if e.is_timeout()), "{error:?}");
            },
            _ = stalled => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("REST timeout ignored"),
        }
    }

    #[tokio::test]
    async fn ban_interrupts_inflight_and_stop_cancels_wait() {
        use tokio::time::{Instant, timeout};
        let client = Client::builder().no_proxy().build().unwrap();
        let gate = gate::Gate::new(Instant::now());
        let started = std::sync::Arc::new(tokio::sync::Notify::new());
        let signal = started.clone();
        let app = Router::new()
            .route(
                "/slow",
                get(move || async move {
                    signal.notify_one();
                    std::future::pending::<String>().await
                }),
            )
            .route(
                "/ban",
                get(|| async { (reqwest::StatusCode::FORBIDDEN, "Access Too Frequent") }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for ban in [true, false] {
            let gate = if ban {
                &gate
            } else {
                &gate::Gate::new(Instant::now())
            };
            let mut abort = gate.1.subscribe();
            let slow =
                fetch_page::<Contract>(&client, base.join("slow").unwrap(), gate, None, &mut abort);
            let interrupt = async {
                started.notified().await;
                if ban {
                    assert!(matches!(
                        fetch_page::<Contract>(
                            &client,
                            base.join("ban").unwrap(),
                            gate,
                            None,
                            &mut gate.1.subscribe()
                        )
                        .await,
                        Err(ListingError::IpBan)
                    ));
                    assert!(
                        timeout(
                            Duration::from_millis(30),
                            gate.acquire(gate::Priority::Fresh)
                        )
                        .await
                        .is_err()
                    );
                } else {
                    gate.stop();
                }
            };
            let (result, ()) = timeout(Duration::from_secs(2), async {
                tokio::join!(slow, interrupt)
            })
            .await
            .unwrap();
            assert!(matches!(result, Err(ListingError::Interrupted)));
        }
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn listing_pages() {
        let client = Client::builder().no_proxy().build().unwrap();
        for mode in ["ok", "error", "invalid", "cap"] {
            let app=Router::new().route("/v5/market/instruments-info",get(move |Query(q):Query<HashMap<String,String>>|async move{
                assert_eq!(q["category"],"linear");assert_eq!(q["limit"],"1000");
                let contract=|symbol:&str|json!({"symbol":symbol,"status":"Trading","contractType":"LinearPerpetual","quoteCoin":"USDT"});
                if mode=="cap" {
                    let n=q.get("cursor").map_or(0,|v|v.parse::<usize>().unwrap());
                    return Json(json!({"retCode":0,"result":{"list":[contract(&format!("S{n}"))],"nextPageCursor":(n+1).to_string()}}));
                }
                if let Some(token)=q.get("cursor") {
                    assert_eq!(token,"a+b&c=/");
                    return Json(match mode {
                        "error"=>json!({"retCode":10006,"result":{}}),
                        "invalid"=>json!({"retCode":0,"result":{}}),
                        _=>json!({"retCode":0,"result":{"list":[contract("ZUSDT"),contract("AUSDT")],"nextPageCursor":""}}),
                    });
                }
                let mut rows=[contract("ZUSDT"),contract("B"),contract("C"),contract("D")];
                rows[1]["status"]=json!("PreLaunch");rows[2]["contractType"]=json!("LinearFutures");rows[3]["quoteCoin"]=json!("USDC");
                Json(json!({"retCode":0,"result":{"list":rows,"nextPageCursor":"a+b&c=/"}}))
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let gate = gate::Gate::new(tokio::time::Instant::now());
            let result = linear_perpetual_usdt_symbols(&client, &base, &gate, None).await;
            server.abort();
            let _ = server.await;
            match mode {
                "error" => assert!(matches!(result, Err(ListingError::Api(10006)))),
                "invalid" => assert!(matches!(result, Err(ListingError::InvalidPage))),
                "cap" => assert_eq!(result.unwrap().len(), 10),
                _ => assert_eq!(result.unwrap(), ["AUSDT", "ZUSDT"]),
            }
        }
    }
}
