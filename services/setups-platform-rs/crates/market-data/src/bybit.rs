pub mod gate;

use reqwest::{Client, Url};
use serde::Deserialize;
use std::{collections::BTreeSet, time::Duration};

#[derive(Debug)]
pub enum ListingError {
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
struct Page {
    list: Vec<Contract>,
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
        let _permit = gate
            .acquire(gate::Priority::History)
            .await
            .map_err(ListingError::Admission)?;
        let mut response = client
            .get(url)
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(ListingError::Transport)?;
        let pause = async |wait: Duration| {
            let until = tokio::time::Instant::now() + wait;
            if let Some(db) = pool {
                gate.persist_throttle(db, until, false)
                    .await
                    .map_err(ListingError::Persistence)?;
            } else {
                gate.throttle(until, false);
            }
            Ok::<_, ListingError>(())
        };
        if response.status() == 429 {
            pause(wait_time(response.headers(), false)).await?;
        }
        response
            .error_for_status_ref()
            .map_err(ListingError::Transport)?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(ListingError::Transport)? {
            if bytes.len() + chunk.len() > 8 * 1024 * 1024 {
                return Err(ListingError::Oversized);
            }
            bytes.extend_from_slice(&chunk);
        }
        let envelope: Envelope =
            serde_json::from_slice(&bytes).map_err(|_| ListingError::InvalidPage)?;
        if envelope.ret_code == 10006 {
            pause(wait_time(response.headers(), true)).await?;
        }
        if envelope.ret_code != 0 {
            return Err(ListingError::Api(envelope.ret_code));
        }
        let page: Page = serde_json::from_value(envelope.result.ok_or(ListingError::InvalidPage)?)
            .map_err(|_| ListingError::InvalidPage)?;
        if page.list.len() > 1000 {
            return Err(ListingError::Oversized);
        }
        gate.success();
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::Query, routing::get};
    use serde_json::json;
    use std::collections::HashMap;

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
