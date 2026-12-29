use super::{
    FreshOptions, ListingError as Error,
    gate::{Gate, Priority},
    request_page,
};
use crate::storage::{Observation, valid_decimal};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;

#[derive(Debug, PartialEq)]
pub struct RepairWindow {
    pub instrument_id: i32,
    pub start_ms: i64,
    pub end_ms: i64,
}

/// REST bounds are inclusive minute opens after the WS delivery grace period.
pub async fn missing_recent(
    db: &mut sqlx::PgConnection,
    ids: &[i32],
    now_ms: i64,
    options: FreshOptions,
) -> Result<Vec<RepairWindow>, sqlx::Error> {
    let delay = options.fallback_delay_ms as i64;
    let minutes = options.repair_minutes as i64;
    if ids.len() > options.max_symbols
        || !(1..=30).contains(&minutes)
        || now_ms < delay + minutes * 60000
    {
        return Err(sqlx::Error::InvalidArgument("invalid fresh window".into()));
    }
    let end_ms = (now_ms - delay) / 60000 * 60000 - 60000;
    let end = DateTime::from_timestamp_millis(end_ms)
        .ok_or_else(|| sqlx::Error::InvalidArgument("invalid fresh timestamp".into()))?;
    let from = DateTime::from_timestamp_millis(end_ms - (minutes - 1) * 60000)
        .ok_or_else(|| sqlx::Error::InvalidArgument("invalid fresh timestamp".into()))?;
    let missing=sqlx::query_as::<_,(i32,DateTime<Utc>)>(
        "SELECT t.id,min(m.at_time) FROM unnest($1::int[]) AS t(id)
         CROSS JOIN generate_series($2::timestamptz,$3::timestamptz,interval '1 minute') AS m(at_time)
         WHERE NOT EXISTS (SELECT FROM candles c WHERE c.instrument_id=t.id AND c.open_time=m.at_time
             AND c.open_time BETWEEN $2 AND $3)
         GROUP BY t.id ORDER BY t.id"
    ).bind(ids).bind(from).bind(end).fetch_all(db).await?;
    Ok(missing
        .into_iter()
        .map(|(instrument_id, start)| RepairWindow {
            instrument_id,
            start_ms: start.timestamp_millis(),
            end_ms,
        })
        .collect())
}

pub async fn fallback(
    pool: &sqlx::PgPool,
    capacity: &crate::storage::aggregation::capacity::Capacity,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    options: FreshOptions,
    mut stop: tokio::sync::watch::Receiver<()>,
) -> Result<(), sqlx::Error> {
    use futures_util::{StreamExt, stream};
    use tokio::time::{Duration, Instant};
    let mut retry = BTreeMap::new();
    let mut tick = tokio::time::interval(Duration::from_millis(options.tick_ms as u64));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {biased; _=stop.changed()=>return Ok(()),_=tick.tick()=>{}}
        let targets: BTreeMap<_, _> =
            match super::websocket::targets(pool, options.max_symbols as u32).await {
                Ok(rows) => rows.into_iter().map(|(symbol, id)| (id, symbol)).collect(),
                Err(e) => {
                    eprintln!("fresh targets failed: {e}");
                    continue;
                }
            };
        let now = Instant::now();
        retry.retain(|id, at| targets.contains_key(id) && *at > now);
        let ids: Vec<_> = targets
            .keys()
            .copied()
            .filter(|id| !retry.contains_key(id))
            .collect();
        if ids.is_empty() {
            continue;
        }
        let scan = async {
            missing_recent(
                &mut *pool.acquire().await?,
                &ids,
                Utc::now().timestamp_millis(),
                options,
            )
            .await
        };
        let windows = match scan.await {
            Ok(w) => w,
            Err(e) => {
                eprintln!("fresh scan failed: {e}");
                continue;
            }
        };
        let mut jobs = stream::iter(windows)
            .take_while(|_| std::future::ready(matches!(stop.has_changed(), Ok(false))))
            .map(|window| {
                let id = window.instrument_id;
                let symbol = &targets[&id];
                async move {
                    (
                        id,
                        window
                            .repair(
                                client,
                                base,
                                gate,
                                pool,
                                symbol,
                                options.batch_transaction_timeout_ms as u32,
                            )
                            .await,
                    )
                }
            })
            .buffer_unordered(options.concurrency);
        let mut failures = 0;
        while let Some((id, result)) = jobs.next().await {
            if let Ok(insert) = &result {
                capacity.inserted(insert);
            }
            let seconds = if let Err(error) = result {
                failures += 1;
                if failures == 1 {
                    eprintln!("fresh REST failed instrument={id}: {error:?}");
                }
                15
            } else {
                10
            };
            retry.insert(id, Instant::now() + Duration::from_secs(seconds));
        }
    }
}

impl RepairWindow {
    pub async fn repair(
        &self,
        client: &reqwest::Client,
        base: &reqwest::Url,
        gate: &Gate,
        pool: &sqlx::PgPool,
        symbol: &str,
        timeout_ms: u32,
    ) -> Result<crate::storage::InsertResult, Error> {
        if self.start_ms > self.end_ms || self.end_ms.saturating_sub(self.start_ms) > 29 * 60000 {
            return Err(Error::InvalidPage);
        }
        let rows = fetch(
            client,
            base,
            gate,
            Some(pool),
            Window {
                symbol,
                instrument_id: self.instrument_id,
                start_ms: self.start_ms,
                end_ms: self.end_ms,
                priority: Priority::Fresh,
                attempts: 1,
            },
        )
        .await?;
        if rows.is_empty() {
            return Ok(Default::default());
        }
        // Do not hold a connection during HTTP. The target may have changed meanwhile.
        let mut tx = pool.begin().await.map_err(Error::Persistence)?;
        sqlx::query("SELECT set_config('statement_timeout',$1,true)")
            .bind(timeout_ms.to_string())
            .execute(&mut *tx)
            .await
            .map_err(Error::Persistence)?;
        let active=sqlx::query_scalar::<_,i32>("SELECT i.id FROM collection_targets t JOIN instruments i ON i.id=t.instrument_id
            JOIN exchanges e ON e.id=i.exchange_id WHERE t.enabled AND i.status='active' AND i.category='linear'
            AND e.code='bybit' AND i.id=$1 AND i.symbol=$2 FOR SHARE OF t,i")
            .bind(self.instrument_id).bind(symbol).fetch_optional(&mut *tx).await.map_err(Error::Persistence)?;
        if active.is_none() {
            return Ok(Default::default());
        }
        let result = crate::storage::insert_candle_batch(&mut tx, &rows, Some(timeout_ms))
            .await
            .map_err(Error::Persistence)?;
        tx.commit().await.map_err(Error::Persistence)?;
        Ok(result)
    }
}

pub struct Window<'a> {
    pub symbol: &'a str,
    pub instrument_id: i32,
    pub start_ms: i64,
    pub end_ms: i64,
    pub priority: Priority,
    pub attempts: u8,
}

fn decimal(value: String) -> Option<String> {
    if value.len() > 128 {
        return None;
    }
    let Some((mantissa, exp)) = value.split_once(['e', 'E']) else {
        return valid_decimal(&value).then_some(value);
    };
    if !valid_decimal(mantissa) {
        return None;
    }
    let point =
        mantissa.find('.').unwrap_or(mantissa.len()) as i32 + exp.parse::<i16>().ok()? as i32;
    let mut digits = mantissa.replace('.', "");
    if point <= 0 {
        if 2 - point + digits.len() as i32 > 128 {
            return None;
        }
        return Some(format!("0.{}{digits}", "0".repeat((-point) as usize)));
    }
    let point = point as usize;
    if point > 128 {
        return None;
    }
    if point >= digits.len() {
        digits.push_str(&"0".repeat(point - digits.len()));
    } else {
        digits.insert(point, '.');
    }
    Some(digits)
}

// Keep the complete result bounded by one storage batch, even for sparse ranges.
pub async fn fetch(
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    pool: Option<&sqlx::PgPool>,
    window: Window<'_>,
) -> Result<Vec<Observation>, Error> {
    let mut start = window.start_ms;
    let end = window.end_ms;
    if start > end {
        return Ok(Vec::new());
    }
    if start % 60000 != 0
        || end % 60000 != 0
        || end.saturating_sub(start) >= crate::storage::MAX_BATCH_ROWS as i64 * 60000
        || !(1..=6).contains(&window.attempts)
    {
        return Err(Error::InvalidPage);
    }
    let mut result = Vec::new();
    loop {
        let last = start.saturating_add(999 * 60000).min(end);
        let page = fetch_page(
            client,
            base,
            gate,
            pool,
            Window {
                start_ms: start,
                end_ms: last,
                ..window
            },
        )
        .await?;
        result.extend(page);
        if last == end {
            return Ok(result);
        }
        start = last + 60000;
    }
}

async fn fetch_page(
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    pool: Option<&sqlx::PgPool>,
    window: Window<'_>,
) -> Result<Vec<Observation>, Error> {
    let Window {
        symbol,
        instrument_id,
        start_ms,
        end_ms,
        priority,
        attempts,
    } = window;
    let mut url = base.clone();
    url.set_path("/v5/market/kline");
    url.set_query(None);
    url.query_pairs_mut()
        .append_pair("category", "linear")
        .append_pair("symbol", symbol)
        .append_pair("interval", "1")
        .append_pair("start", &start_ms.to_string())
        .append_pair("end", &end_ms.to_string())
        .append_pair("limit", "1000");
    let page = request_page::<[String; 7]>(client, url, gate, pool, priority, attempts).await?;
    let now = Utc::now().timestamp_millis();
    closed_rows(page.list, instrument_id, start_ms, end_ms, now)
}

fn closed_rows(
    rows: Vec<[String; 7]>,
    instrument_id: i32,
    start_ms: i64,
    end_ms: i64,
    now: i64,
) -> Result<Vec<Observation>, Error> {
    let current = now - now.rem_euclid(60000);
    let mut bars = BTreeMap::new();
    for [time, o, h, l, c, v, q] in rows {
        let at_ms = time.parse::<i64>().map_err(|_| Error::InvalidPage)?;
        if at_ms % 60000 != 0 {
            return Err(Error::InvalidPage);
        }
        let parse = |value, field| decimal(value).ok_or(Error::Decimal { field, at_ms });
        let bar = Observation {
            instrument_id,
            open_time: DateTime::from_timestamp_millis(at_ms).ok_or(Error::InvalidPage)?,
            open: parse(o, "open")?,
            high: parse(h, "high")?,
            low: parse(l, "low")?,
            close: parse(c, "close")?,
            volume: parse(v, "volume")?,
            quote_turnover: parse(q, "quoteTurnover")?,
        };
        if (start_ms..=end_ms).contains(&at_ms) && at_ms < current {
            bars.insert(at_ms, bar);
        }
    }
    Ok(bars.into_values().collect())
}

pub fn confirmed_bars(
    payload: &serde_json::Value,
    subscriptions: &std::collections::HashMap<String, i32>,
    now_ms: i64,
) -> Result<Vec<Observation>, Error> {
    let Some(&instrument_id) = payload["topic"]
        .as_str()
        .and_then(|topic| topic.strip_prefix("kline.1."))
        .and_then(|symbol| subscriptions.get(symbol))
    else {
        return Ok(Vec::new());
    };
    let rows = payload["data"]
        .as_array()
        .filter(|rows| rows.len() <= 10)
        .ok_or(Error::InvalidPage)?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        if !row.is_object() {
            return Err(Error::InvalidPage);
        }
        if row["confirm"] != true {
            continue;
        }
        let at_ms = row["start"].as_i64().ok_or(Error::InvalidPage)?;
        let open_time = DateTime::from_timestamp_millis(at_ms).ok_or(Error::InvalidPage)?;
        if row["interval"] != "1" || at_ms % 60000 != 0 || row["end"] != at_ms + 59999 {
            return Err(Error::InvalidPage);
        }
        let parse = |field: &'static str| {
            row[field]
                .as_str()
                .filter(|v| valid_decimal(v))
                .map(str::to_owned)
                .ok_or(Error::Decimal { field, at_ms })
        };
        let bar = Observation {
            instrument_id,
            open_time,
            open: parse("open")?,
            high: parse("high")?,
            low: parse("low")?,
            close: parse("close")?,
            volume: parse("volume")?,
            quote_turnover: parse("turnover")?,
        };
        if at_ms + 60000 <= now_ms {
            result.push(bar);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::Query, response::IntoResponse, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    #[test]
    fn ws_closed_boundary_and_exact_values() {
        use serde_json::json;
        let ids = std::collections::HashMap::from([("ABC".to_owned(), 7)]);
        let row = json!({"confirm":true,"interval":"1","start":60000,"end":119999,"open":"1","high":"2","low":"1","close":"1.00000000000000001","volume":"0.00","turnover":"0"});
        let mut msg = json!({"topic":"kline.1.ABC","data":[{"confirm":false},row]});
        assert!(confirmed_bars(&msg, &ids, 119999).unwrap().is_empty());
        let bars = confirmed_bars(&msg, &ids, 120000).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].instrument_id, 7);
        assert_eq!(bars[0].close, "1.00000000000000001");
        assert_eq!(bars[0].volume, "0.00");
        msg["data"] = json!(vec![row.clone(); 11]);
        assert!(confirmed_bars(&msg, &ids, 120000).is_err());
        msg["data"] = json!([row, row]);
        msg["data"][1]["close"] = json!("1e-8");
        assert!(matches!(
            confirmed_bars(&msg, &ids, 120000),
            Err(Error::Decimal { .. })
        ));
        msg["topic"] = json!("kline.1.OTHER");
        assert!(confirmed_bars(&msg, &ids, 120000).unwrap().is_empty());
    }

    #[test]
    fn excludes_open_minute() {
        let rows = ["60000", "120000"].map(|t| [t, "1", "1", "1", "1", "0", "0"].map(String::from));
        let bars = closed_rows(rows.into(), 1, 60000, 120000, 179999).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].open_time.timestamp_millis(), 60000);
    }

    #[tokio::test]
    async fn daily_batch() {
        let app = Router::new().route(
            "/v5/market/kline",
            get(|Query(q): Query<BTreeMap<String, String>>| async move {
                let start = q["start"].parse::<i64>().unwrap() / 60000;
                let end = q["end"].parse::<i64>().unwrap() / 60000;
                assert!(matches!(
                    (start, end),
                    (0, 999) | (1000, 1439) | (1000, 1000)
                ));
                if start == 1000 && q["symbol"] == "FAIL" {
                    return reqwest::StatusCode::BAD_GATEWAY.into_response();
                }
                let list: Vec<_> = (start..=end)
                    .rev()
                    .map(|n| {
                        [
                            (n * 60000).to_string(),
                            "1".into(),
                            "1".into(),
                            "1".into(),
                            "1".into(),
                            "0".into(),
                            "0".into(),
                        ]
                    })
                    .collect();
                Json(serde_json::json!({"retCode":0,"result":{"list":list}})).into_response()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base =
            reqwest::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let gate = Gate::new(tokio::time::Instant::now());
        let load = |symbol: &'static str, count: i64| {
            fetch(
                &client,
                &base,
                &gate,
                None,
                Window {
                    symbol,
                    instrument_id: 1,
                    start_ms: 0,
                    end_ms: (count - 1) * 60000,
                    priority: Priority::History,
                    attempts: 1,
                },
            )
        };
        for count in [1000, 1001, 1440] {
            let bars = load("OK", count).await.unwrap();
            assert!(
                bars.iter()
                    .map(|b| b.open_time.timestamp_millis())
                    .eq((0..count).map(|n| n * 60000))
            );
        }
        assert!(
            matches!(load("FAIL",1440).await,Err(Error::Transport(e)) if e.status()==Some(reqwest::StatusCode::BAD_GATEWAY))
        );
        assert!(matches!(load("OK", 1441).await, Err(Error::InvalidPage)));
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn exact_decimal() {
        for (raw, expected) in [
            ("1.230E+2", "123.0"),
            ("001.00", "001.00"),
            ("123e-5", "0.00123"),
            ("9007199254740993e1", "90071992547409930"),
        ] {
            assert_eq!(decimal(raw.into()).unwrap(), expected);
        }
        assert_eq!(decimal("1e-126".into()).unwrap().len(), 128);
        for raw in [
            "1e-127", "1e128", "1e999999", "1.", "-1", "NaN", "1e+", "1e1e1",
        ] {
            assert!(decimal(raw.into()).is_none());
        }
    }
    #[tokio::test]
    async fn retry_and_filter() {
        let count = Arc::new(AtomicUsize::new(0));
        let calls = count.clone();
        let current = Utc::now().timestamp_millis() / 60000 * 60000;
        let app=Router::new().route("/v5/market/kline",get(move |Query(q):Query<BTreeMap<String,String>>|{
            let n=calls.fetch_add(1,Ordering::Relaxed);
            async move {
                assert_eq!(q["symbol"],"A+B");assert_eq!(q["limit"],"1000");assert_eq!(q["interval"],"1");assert_eq!(q["category"],"linear");
                assert_eq!(q["start"],(current-120000).to_string());assert_eq!(q["end"],(current+60000).to_string());
                if n==0{return reqwest::StatusCode::BAD_GATEWAY.into_response();}
                let row=|offset:i64,close:&str|serde_json::json!([(current+offset).to_string(),"1","2","0",close,"1e-8","9.00"]);
                Json(serde_json::json!({"retCode":0,"result":{"list":[row(60000,"1"),row(-60000,"1"),row(-120000,"1"),row(-180000,"1"),row(-60000,"1.00000000000000001")]}})).into_response()
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base =
            reqwest::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let rows = fetch(
            &reqwest::Client::builder().no_proxy().build().unwrap(),
            &base,
            &Gate::new(tokio::time::Instant::now()),
            None,
            Window {
                symbol: "A+B",
                instrument_id: 7,
                start_ms: current - 120000,
                end_ms: current + 60000,
                priority: Priority::Fresh,
                attempts: 2,
            },
        )
        .await
        .unwrap();
        server.abort();
        let _ = server.await;
        assert_eq!(count.load(Ordering::Relaxed), 2);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].open_time.timestamp_millis(), current - 120000);
        assert_eq!(rows[1].close, "1.00000000000000001");
        assert_eq!(rows[1].volume, "0.00000001");
    }
}
