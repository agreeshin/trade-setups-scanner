use super::*;
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Selection {
    instrument_id: i32,
}

#[derive(Clone)]
pub(super) struct Hub {
    epoch: String,
    active: bool,
    views: Arc<Mutex<HashMap<i32, View>>>,
}
struct View {
    symbol: String,
    expires: Instant,
    revision: u64,
    connected: bool,
    closed: i64,
    minutes: BTreeMap<i64, Value>,
}

impl Hub {
    pub(super) fn new() -> Self {
        Self::start(
            (std::env::var("BYBIT_INGEST_ENABLED").as_deref() == Ok("1"))
                .then(|| "wss://stream.bybit.com/v5/public/linear".to_owned()),
        )
    }
    fn start(url: Option<String>) -> Self {
        let hub = Self {
            epoch: uuid::Uuid::new_v4().to_string(),
            active: url.is_some(),
            views: Default::default(),
        };
        let weak = Arc::downgrade(&hub.views);
        tokio::spawn(async move {
            let mut subscriptions = HashMap::new();
            let mut worker: Option<tokio::task::JoinHandle<()>> = None;
            loop {
                sleep(Duration::from_secs(1)).await;
                let Some(state) = weak.upgrade() else { break };
                let mut views = state.lock().unwrap();
                views.retain(|_, v| v.expires > Instant::now());
                let Some(url) = &url else { continue };
                let next: HashMap<_, _> = views
                    .iter()
                    .map(|(&id, v)| (id, v.symbol.clone()))
                    .collect();
                if subscriptions == next {
                    continue;
                }
                if let Some(task) = worker.take() {
                    task.abort();
                }
                disconnect(&mut views);
                subscriptions = next;
                if !subscriptions.is_empty() {
                    worker = Some(tokio::spawn(stream(
                        url.clone(),
                        weak.clone(),
                        subscriptions.clone(),
                    )));
                }
            }
            if let Some(task) = worker {
                task.abort();
            }
        });
        hub
    }
    fn get(&self, id: i32, symbol: Option<String>) -> Option<Value> {
        let mut views = self.views.lock().unwrap();
        let expires = Instant::now() + Duration::from_secs(30);
        views.retain(|_, v| v.expires > Instant::now());
        if !views.contains_key(&id) {
            if views.len() >= 64 {
                return None;
            }
            views.insert(
                id,
                View {
                    symbol: symbol?,
                    expires,
                    revision: 0,
                    connected: false,
                    closed: -1,
                    minutes: Default::default(),
                },
            );
        }
        let v = views.get_mut(&id).unwrap();
        v.expires = expires;
        let now = chrono::Utc::now().timestamp_millis();
        v.minutes.retain(|&t, _| t >= now / 60000 * 60 - 540);
        let (status, reason) = match v.minutes.last_key_value() {
            _ if !self.active => ("unavailable", Some("ingest_disabled")),
            None => ("unavailable", Some("waiting_source")),
            Some(_) if !v.connected => ("stale", Some("source_disconnected")),
            Some((&t, m))
                if t < now / 60000 * 60 - 60
                    || now - m["receivedAtMs"].as_i64().unwrap() > 90000 =>
            {
                ("stale", Some("no_recent_update"))
            }
            _ => ("fresh", None),
        };
        Some(
            json!({"version":1,"instrumentId":id,"epoch":self.epoch,"revision":v.revision.to_string(),"checkedAtMs":now,"status":status,"reason":reason,"minutes":v.minutes.values().collect::<Vec<_>>()}),
        )
    }
}

fn disconnect(views: &mut HashMap<i32, View>) {
    for v in views.values_mut().filter(|v| v.connected) {
        v.connected = false;
        v.revision += 1;
    }
}

async fn stream(
    url: String,
    state: std::sync::Weak<Mutex<HashMap<i32, View>>>,
    symbols: HashMap<i32, String>,
) {
    let topics = symbols
        .values()
        .map(|s| format!("kline.1.{s}"))
        .collect::<Vec<_>>();
    let subscribe = json!({"op":"subscribe","args":topics}).to_string();
    let mut backoff = 1;
    loop {
        let config = WebSocketConfig::default()
            .max_message_size(Some(65536))
            .max_frame_size(Some(65536));
        if let Ok(Ok((mut ws, _))) = timeout(
            Duration::from_secs(10),
            connect_async_with_config(&url, Some(config), false),
        )
        .await
        {
            let mut send = Message::text(subscribe.clone());
            'socket: loop {
                if !matches!(
                    timeout(Duration::from_secs(5), ws.send(send)).await,
                    Ok(Ok(()))
                ) {
                    break;
                }
                let deadline = Instant::now() + Duration::from_secs(20);
                let mut received = false;
                loop {
                    match tokio::time::timeout_at(deadline, ws.next()).await {
                        Err(_) if received => break,
                        Ok(Some(Ok(Message::Text(text)))) => {
                            let Ok(data) = serde_json::from_str::<Value>(&text) else {
                                continue;
                            };
                            if data["success"] == false {
                                break 'socket;
                            }
                            received = true;
                            backoff = 1;
                            let Some(symbol) = data["topic"]
                                .as_str()
                                .and_then(|s| s.strip_prefix("kline.1."))
                            else {
                                continue;
                            };
                            let Some(state) = state.upgrade() else { return };
                            for v in state
                                .lock()
                                .unwrap()
                                .values_mut()
                                .filter(|v| v.symbol == symbol && v.expires > Instant::now())
                            {
                                v.update(&data, chrono::Utc::now().timestamp_millis());
                            }
                        }
                        Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => received = true,
                        _ => break 'socket,
                    }
                }
                send = Message::text(r#"{"op":"ping"}"#);
            }
        }
        if let Some(state) = state.upgrade() {
            disconnect(&mut state.lock().unwrap());
        } else {
            return;
        }
        sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(30);
    }
}

impl View {
    fn update(&mut self, data: &Value, now: i64) {
        let (Some(ts), Some(rows)) = (data["ts"].as_i64(), data["data"].as_array()) else {
            return;
        };
        if ts > now + 5000 || rows.len() > 10 {
            return;
        }
        for r in rows {
            let (Some(start), Some(done)) = (r["start"].as_i64(), r["confirm"].as_bool()) else {
                return;
            };
            if start < 0
                || start % 60000 != 0
                || start > now
                || start < now / 60000 * 60000 - 540000
                || ts < start
                || r["end"] != start + 59999
                || r["interval"] != "1"
                || done && start + 60000 > now
            {
                continue;
            }
            let t = start / 1000;
            let fields = ["open", "high", "low", "close", "volume", "turnover"];
            if fields.iter().any(|k| {
                !r[k]
                    .as_str()
                    .is_some_and(market_data::storage::valid_decimal)
            }) {
                continue;
            }
            // Equal-width integer parts and trimmed fractions preserve decimal order.
            let dec = |x: &Value| {
                let s = x.as_str().unwrap();
                let (i, f) = s.split_once('.').unwrap_or((s, ""));
                format!("{i:0>128}.{}", f.trim_end_matches('0'))
            };
            if ["open", "close"]
                .iter()
                .any(|k| dec(&r[k]) < dec(&r["low"]) || dec(&r[k]) > dec(&r["high"]))
            {
                continue;
            }
            if !done
                && (t <= self.closed
                    || self
                        .minutes
                        .keys()
                        .next_back()
                        .is_some_and(|&last| last > t))
            {
                continue;
            }
            if let Some(old) = self.minutes.get(&t) {
                let prev = old["sourceAtMs"].as_i64().unwrap();
                if old["confirmed"] == true
                    || ts < prev
                    || ts == prev && !done
                    || dec(&old["open"]) != dec(&r["open"])
                    || dec(&old["low"]) < dec(&r["low"])
                    || ["high", "volume", "turnover"]
                        .iter()
                        .any(|k| dec(&old[k]) > dec(&r[k]))
                {
                    continue;
                }
            }
            let mut minute = json!({"openAt":t,"closeAt":t+60,"sourceAtMs":ts,"receivedAtMs":now,"confirmed":done});
            for k in fields {
                minute[k] = r[k].clone();
            }
            self.minutes.retain(|&at, _| at >= now / 60000 * 60 - 540);
            self.minutes.insert(t, minute);
            if done {
                self.closed = self.closed.max(t);
            }
            self.connected = true;
            self.revision += 1;
        }
    }
}

pub(super) async fn snapshot(
    State(pool): State<sqlx::PgPool>,
    axum::Extension(hub): axum::Extension<Hub>,
    q: Result<Query<Selection>, QueryRejection>,
) -> Response {
    let Ok(Query(Selection { instrument_id: id })) = q else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if id < 1 {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let headers = [("cache-control", "no-store")];
    let fail = |status: StatusCode, code: &str| {
        (status, headers, Json(json!({"error":code}))).into_response()
    };
    let value = if let Some(value) = hub.get(id, None) {
        value
    } else {
        match sqlx::query_as::<_,(String,bool)>("SELECT i.symbol,e.code='bybit' AND i.category='linear' FROM instruments i JOIN exchanges e ON e.id=i.exchange_id WHERE i.id=$1").bind(id).fetch_optional(&pool).await{
            Ok(Some((symbol,true)))=>match hub.get(id,Some(symbol)){Some(v)=>v,None=>return fail(StatusCode::TOO_MANY_REQUESTS,"chart_live_capacity")},
            Ok(Some(_))=>return fail(StatusCode::UNPROCESSABLE_ENTITY,"live_instrument_unsupported"),
            Ok(None)=>return fail(StatusCode::NOT_FOUND,"instrument_not_found"),
            Err(_)=>return fail(StatusCode::INTERNAL_SERVER_ERROR,"chart_live_failed"),
        }
    };
    (headers, Json(value)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn capacity_and_expiry() {
        let hub = Hub::start(None);
        for id in 1..=64 {
            assert_eq!(
                hub.get(id, Some(id.to_string())).unwrap()["reason"],
                "ingest_disabled"
            );
        }
        assert!(hub.get(65, Some("extra".into())).is_none());
        sleep(Duration::from_secs(31)).await;
        sleep(Duration::from_secs(2)).await;
        assert!(hub.views.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn local_feed() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub = Hub::start(Some(format!("ws://{}", listener.local_addr().unwrap())));
        assert_eq!(
            hub.get(1, Some("ABC".into())).unwrap()["reason"],
            "waiting_source"
        );
        let (socket, _) = timeout(Duration::from_secs(4), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        assert!(
            ws.next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap()
                .contains("kline.1.ABC")
        );
        let now = chrono::Utc::now().timestamp_millis();
        let start = now / 60000 * 60000;
        for (i, vol) in ["1", "2.00000000000000001", "2"].iter().enumerate() {
            let data = json!({"topic":"kline.1.ABC","ts":now+i as i64,"data":[{"interval":"1","start":start,"end":start+59999,"confirm":false,"open":"1","high":"2","low":"1","close":"1.5","turnover":"3","volume":vol}]});
            ws.send(Message::text(data.to_string())).await.unwrap();
        }
        timeout(Duration::from_secs(2), async {
            while hub.get(1, None).unwrap()["revision"] != "2" {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(hub.get(1, None).unwrap()["status"], "fresh");
        ws.close(None).await.unwrap();
        timeout(Duration::from_secs(2), async {
            while hub.get(1, None).unwrap()["status"] != "stale" {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let s = hub.get(1, None).unwrap();
        assert_eq!(s["revision"], "3");
        assert_eq!(s["minutes"][0]["volume"], "2.00000000000000001");
    }
}
