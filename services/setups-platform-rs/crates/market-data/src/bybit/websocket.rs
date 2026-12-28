use crate::storage::Observation;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep_until, timeout},
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

const WAIT: Duration = Duration::from_secs(10);
const HEARTBEAT: Duration = Duration::from_secs(20);

#[derive(Debug, PartialEq)]
pub enum Failure {
    InvalidShard,
    Transport,
    AckTimeout,
    Rejected,
    HeartbeatTimeout,
    InvalidMessage,
    Backpressure,
}

struct Shard {
    members: Vec<(String, i32)>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Shard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Default)]
pub struct Subscriptions(Vec<Shard>);

pub(super) async fn targets(
    pool: &sqlx::PgPool,
    max_symbols: u32,
) -> Result<Vec<(String, i32)>, sqlx::Error> {
    let rows=sqlx::query_as::<_,(String,i32,bool)>("SELECT i.symbol,i.id,t.tail_next_ts IS NULL FROM collection_targets t JOIN instruments i ON i.id=t.instrument_id JOIN exchanges e ON e.id=i.exchange_id WHERE t.enabled AND i.status='active' AND i.category='linear' AND e.code='bybit' ORDER BY i.symbol COLLATE \"C\" LIMIT $1")
        .bind(i64::from(max_symbols)+1).fetch_all(pool).await?;
    if rows.len() > max_symbols as usize {
        return Err(sqlx::Error::InvalidArgument(
            "fresh symbol budget exceeded".into(),
        ));
    }
    // Capture the historical edge before either WS or REST can publish a newer minute.
    let ids: Vec<_> = rows
        .iter()
        .filter_map(|(_, id, missing)| missing.then_some(*id))
        .collect();
    if !ids.is_empty() {
        let mut tx = pool.begin().await?;
        sqlx::query(include_str!("../storage/ensure_watermarks.sql"))
            .bind(&ids)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE collection_targets t SET tail_initialized=true,
            tail_next_ts=w.latest_open_time+interval '1 minute' FROM instrument_watermarks w
            WHERE t.instrument_id=w.instrument_id AND t.instrument_id=ANY($1) AND t.enabled
            AND t.tail_next_ts IS NULL AND w.latest_open_time IS NOT NULL",
        )
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
    }
    Ok(rows
        .into_iter()
        .map(|(symbol, id, _)| (symbol, id))
        .collect())
}

impl Subscriptions {
    pub async fn refresh(
        &mut self,
        pool: &sqlx::PgPool,
        url: &str,
        max_symbols: u32,
        group_size: usize,
        now: fn() -> i64,
        output: &mpsc::Sender<Vec<Observation>>,
    ) -> Result<(), sqlx::Error> {
        if !(1..=200).contains(&group_size) {
            return Err(sqlx::Error::InvalidArgument("invalid WS shard size".into()));
        }
        let rows = targets(pool, max_symbols).await?;
        // Even 200 maximum-length ASCII topics fit the 21,000-byte argument budget.
        if rows.iter().any(|(s, _)| {
            !(1..=64).contains(&s.len())
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        }) {
            return Err(sqlx::Error::InvalidArgument(
                "invalid Bybit subscription symbol".into(),
            ));
        }
        self.0.retain(|shard| {
            !shard.task.is_finished() && rows.chunks(group_size).any(|group| group == shard.members)
        });
        for group in rows.chunks(group_size) {
            if self.0.iter().any(|shard| shard.members == group) {
                continue;
            }
            let ids = group.iter().cloned().collect();
            let url = url.to_owned();
            let tx = output.clone();
            let task = tokio::spawn(async move {
                if let Err(reason) = maintain(&url, &ids, now, &tx).await {
                    eprintln!("market-data WS shard stopped: {reason:?}");
                }
            });
            self.0.push(Shard {
                members: group.to_vec(),
                task,
            });
        }
        Ok(())
    }
}

pub async fn worker(
    pool: &sqlx::PgPool,
    url: &str,
    mut stop: tokio::sync::watch::Receiver<()>,
) -> Result<(), sqlx::Error> {
    let (tx, mut rx) = mpsc::channel(1024);
    let subscriptions = async move {
        let mut groups = Subscriptions::default();
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {biased; _=stop.changed()=>break, _=tick.tick()=>{}}
            if let Err(e) = groups
                .refresh(
                    pool,
                    url,
                    4096,
                    200,
                    || chrono::Utc::now().timestamp_millis(),
                    &tx,
                )
                .await
            {
                eprintln!("market-data WS refresh failed: {e}");
            }
        }
        Ok::<(), sqlx::Error>(())
    };
    // Dropping subscriptions closes all senders; finish accepted batches before releasing ownership.
    let writer = async {
        while let Some(result) = write_batch(pool, &mut rx, 5000).await? {
            if result.conflicting > 0 {
                eprintln!("market-data WS conflicts={}", result.conflicting);
            }
        }
        Ok(())
    };
    tokio::try_join!(subscriptions, writer)?;
    Ok(())
}

/// Drain only ready messages. Each validated envelope contains at most ten minutes.
pub async fn write_batch(
    pool: &sqlx::PgPool,
    input: &mut mpsc::Receiver<Vec<Observation>>,
    timeout_ms: u32,
) -> Result<Option<crate::storage::InsertResult>, sqlx::Error> {
    let Some(mut rows) = input.recv().await else {
        return Ok(None);
    };
    const MAX_ROWS: usize = 200;
    while rows.len() <= MAX_ROWS - 10 {
        let Ok(next) = input.try_recv() else { break };
        rows.extend(next);
    }
    let mut db = pool.acquire().await?;
    crate::storage::insert_candle_batch(&mut db, &rows, Some(timeout_ms))
        .await
        .map(Some)
}

pub async fn maintain(
    url: &str,
    ids: &HashMap<String, i32>,
    now: impl Fn() -> i64,
    output: &mpsc::Sender<Vec<Observation>>,
) -> Result<(), Failure> {
    let mut delay = Duration::from_secs(1);
    loop {
        let result = tokio::select! {
            _ = output.closed() => return Ok(()),
            result = receive(url,ids,&now,output,&mut delay) => result,
        };
        match result {
            Ok(()) | Err(Failure::InvalidShard | Failure::Backpressure) => return result,
            Err(reason) => eprintln!("market-data WS reconnect: {reason:?}, delay={delay:?}"),
        }
        tokio::select! {
            _ = output.closed() => return Ok(()),
            _ = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(Duration::from_secs(60));
    }
}

/// One subscription generation. Dropping this future closes its socket and timers.
async fn receive(
    url: &str,
    ids: &HashMap<String, i32>,
    now: impl Fn() -> i64,
    output: &mpsc::Sender<Vec<Observation>>,
    delay: &mut Duration,
) -> Result<(), Failure> {
    use Failure::*;
    if ids.is_empty() || ids.len() > 200 || ids.keys().any(|s| s.is_empty() || s.len() > 21000) {
        return Err(InvalidShard);
    }
    let args: Vec<_> = ids.keys().map(|s| format!("kline.1.{s}")).collect();
    if json!(args).to_string().len() > 21000 {
        return Err(InvalidShard);
    }
    let config = WebSocketConfig::default()
        .max_message_size(Some(256 * 1024))
        .max_frame_size(Some(256 * 1024));
    let (mut ws, _) = timeout(WAIT, connect_async_with_config(url, Some(config), false))
        .await
        .map_err(|_| Transport)?
        .map_err(|_| Transport)?;
    let request = json!({"op":"subscribe","req_id":"closed-1m","args":args});
    timeout(WAIT, ws.send(Message::text(request.to_string())))
        .await
        .map_err(|_| Transport)?
        .map_err(|_| Transport)?;
    let mut acknowledged = false;
    let mut ping = Instant::now() + HEARTBEAT;
    let mut deadline = Some(Instant::now() + WAIT);
    loop {
        tokio::select! {
            biased;
            _=output.closed()=>return Ok(()),
            _=sleep_until(deadline.unwrap_or(ping)),if deadline.is_some()=>return Err(if acknowledged{HeartbeatTimeout}else{AckTimeout}),
            _=sleep_until(ping)=>{
                timeout(WAIT,ws.send(Message::text(r#"{"op":"ping"}"#))).await.map_err(|_|Transport)?.map_err(|_|Transport)?;
                deadline=Some(Instant::now()+WAIT);ping=Instant::now()+HEARTBEAT;
            }
            frame=ws.next()=>{
                let text=match frame {
                    Some(Ok(Message::Text(text)))=>text,
                    Some(Ok(Message::Ping(_)|Message::Pong(_)))=>continue,
                    _=>return Err(Transport),
                };
                let msg:Value=serde_json::from_str(&text).map_err(|_|InvalidMessage)?;
                match msg["op"].as_str(){
                    Some("subscribe")=>{
                        if msg["req_id"]!="closed-1m"||msg["success"]!=true{return Err(Rejected);}
                        if !acknowledged{acknowledged=true;deadline=None;}
                    }
                    Some(op) if acknowledged && (op=="pong" || (op=="ping" && msg["ret_msg"]=="pong"))=>{
                        deadline=None;
                        *delay=Duration::from_secs(1);
                    }
                    _ if acknowledged=>{
                        let bars=super::minutes::confirmed_bars(&msg,ids,now()).map_err(|_|InvalidMessage)?;
                        if !bars.is_empty(){match output.try_send(bars){
                            Ok(())=>{},Err(mpsc::error::TrySendError::Closed(_))=>return Ok(()),
                            Err(mpsc::error::TrySendError::Full(_))=>return Err(Backpressure),
                        }}
                    }
                    _=>{}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn missed_pong_requires_new_ack() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (tx, mut rx) = mpsc::channel(2);
        let client = tokio::spawn(async move {
            maintain(&url, &HashMap::from([("ABC".into(), 7)]), || 120000, &tx).await
        });
        for generation in 0..2 {
            let (tcp, _) = timeout(Duration::from_secs(4), listener.accept())
                .await
                .unwrap()
                .unwrap();
            tcp.set_nodelay(true).unwrap();
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            assert!(
                socket
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_text()
                    .unwrap()
                    .contains("closed-1m")
            );
            let bar = |price: &str| {
                Message::text(json!({"topic":"kline.1.ABC","data":[{"confirm":true,"interval":"1","start":60000,"end":119999,"open":"1","high":"2","low":"1","close":price,"volume":"0","turnover":"0"}]}).to_string())
            };
            socket.send(bar("1")).await.unwrap();
            socket
                .send(Message::text(
                    r#"{"op":"subscribe","req_id":"closed-1m","success":true}"#,
                ))
                .await
                .unwrap();
            socket.send(bar("2")).await.unwrap();
            assert_eq!(
                timeout(WAIT, rx.recv()).await.unwrap().unwrap()[0].close,
                "2"
            );
            if generation == 1 {
                break;
            }
            for respond in [true, false] {
                tokio::time::pause();
                tokio::time::advance(HEARTBEAT).await;
                tokio::time::resume();
                assert_eq!(
                    timeout(Duration::from_secs(2), socket.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap(),
                    Message::text(r#"{"op":"ping"}"#)
                );
                if respond {
                    socket
                        .send(Message::text(r#"{"op":"ping","ret_msg":"pong"}"#))
                        .await
                        .unwrap();
                    socket.send(bar("2")).await.unwrap();
                    assert!(timeout(WAIT, rx.recv()).await.unwrap().is_some());
                }
            }
            tokio::time::pause();
            tokio::time::advance(WAIT).await;
            tokio::time::resume();
            assert!(
                timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err()
            );
        }
        drop(rx);
        assert_eq!(timeout(WAIT, client).await.unwrap().unwrap(), Ok(()));
    }
    #[tokio::test]
    async fn subscription_gate() {
        for ack in ["wrong", "closed-1m", "timeout"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let (tx, mut rx) = mpsc::channel(1);
            let client = tokio::spawn(async move {
                receive(
                    &url,
                    &HashMap::from([("ABC".into(), 7)]),
                    || 120000,
                    &tx,
                    &mut Duration::from_secs(1),
                )
                .await
            });
            let mut socket = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let request = socket.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&request.into_data()).unwrap(),
                json!({"op":"subscribe","req_id":"closed-1m","args":["kline.1.ABC"]})
            );
            let candle = |close: &str| {
                Message::text(json!({"topic":"kline.1.ABC","data":[{"confirm":true,"interval":"1","start":60000,"end":119999,"open":"1","high":"2","low":"1","close":close,"volume":"0","turnover":"0"}]}).to_string())
            };
            socket.send(candle("1")).await.unwrap();
            if ack == "timeout" {
                tokio::time::pause();
                tokio::time::advance(WAIT).await;
                assert_eq!(client.await.unwrap(), Err(Failure::AckTimeout));
                assert!(rx.recv().await.is_none());
                continue;
            }
            socket
                .send(Message::text(
                    json!({"op":"subscribe","req_id":ack,"success":true}).to_string(),
                ))
                .await
                .unwrap();
            if ack == "wrong" {
                assert_eq!(client.await.unwrap(), Err(Failure::Rejected));
                assert!(rx.recv().await.is_none());
                continue;
            }
            socket.send(candle("1.00000000000000001")).await.unwrap();
            let bars = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(bars[0].instrument_id, 7);
            assert_eq!(bars[0].close, "1.00000000000000001");
            drop(rx);
            assert_eq!(client.await.unwrap(), Ok(()));
        }
    }
}
