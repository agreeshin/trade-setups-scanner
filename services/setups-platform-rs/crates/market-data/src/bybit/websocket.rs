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

use std::sync::{Arc, Mutex};
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct Load {
    pending: std::collections::HashSet<Arc<str>>,
    queued: usize,
    bytes: usize,
    times: std::collections::BTreeMap<Instant, usize>,
}

#[derive(Clone)]
pub struct Pressure(Arc<Mutex<Load>>, usize);

impl Default for Pressure {
    fn default() -> Self {
        Self(
            Default::default(),
            super::FreshOptions::default().batch_max_rows,
        )
    }
}

impl Pressure {
    pub fn allows_history(&self) -> bool {
        let load = self.0.lock().unwrap();
        load.queued < self.1.min(64)
            && load.bytes < MAX_BYTES / 2
            && load
                .times
                .first_key_value()
                .is_none_or(|(at, _)| at.elapsed() < Duration::from_secs(1))
    }
}

#[derive(Clone)]
pub struct Sender {
    tx: mpsc::Sender<Envelope>,
    max_bytes: usize,
    pub pressure: Pressure,
}
pub struct Envelope {
    row: Option<Observation>,
    pressure: Pressure,
    at: Instant,
    key: Arc<str>,
    bytes: usize,
}

pub struct Receiver {
    rx: mpsc::Receiver<Envelope>,
    front: Option<Envelope>,
    dwell: Duration,
    max_bytes: usize,
}

impl Receiver {
    pub fn len(&self) -> usize {
        self.rx.len() + usize::from(self.front.is_some())
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn try_recv(&mut self) -> Result<Envelope, mpsc::error::TryRecvError> {
        self.front.take().map_or_else(|| self.rx.try_recv(), Ok)
    }
    async fn recv(&mut self) -> Option<Envelope> {
        if self.front.is_some() {
            return self.front.take();
        }
        self.rx.recv().await
    }
}

// JSON.stringify(KlineBar): UTC milliseconds and validated ASCII decimals need no escaping.
fn payload_bytes(r: &Observation) -> usize {
    r#"{"openTime":"2000-01-01T00:00:00.000Z","open":"","high":"","low":"","close":"","volume":"","quoteTurnover":""}"#.len()
        + r.open.len() + r.high.len() + r.low.len() + r.close.len() + r.volume.len() + r.quote_turnover.len()
}

pub fn channel(capacity: usize) -> (Sender, Receiver) {
    configured_channel(capacity, Default::default())
}

pub fn configured_channel(capacity: usize, options: super::FreshOptions) -> (Sender, Receiver) {
    let (tx, rx) = mpsc::channel(capacity);
    (
        Sender {
            tx,
            max_bytes: options.batch_max_bytes,
            pressure: Pressure(Default::default(), options.batch_max_rows),
        },
        Receiver {
            rx,
            front: None,
            dwell: Duration::from_millis(options.batch_dwell_ms as u64),
            max_bytes: options.batch_max_bytes,
        },
    )
}

impl Sender {
    pub fn enqueue(&self, mut rows: Vec<Observation>) -> Result<(), Failure> {
        let at = Instant::now();
        let count = rows.len();
        if !(1..=10).contains(&count) {
            return Err(Failure::InvalidMessage);
        }
        // Compare validated decimals exactly without changing the first payload.
        let mut candidates = rows
            .iter()
            .map(|r| {
                let mut key = format!("{}:{}", r.instrument_id, r.open_time.timestamp_millis());
                for value in [
                    &r.open,
                    &r.high,
                    &r.low,
                    &r.close,
                    &r.volume,
                    &r.quote_turnover,
                ] {
                    let (whole, frac) = value.split_once('.').unwrap_or((value, ""));
                    key.push(':');
                    key.push_str(whole.trim_start_matches('0'));
                    key.push('.');
                    key.push_str(frac.trim_end_matches('0'));
                }
                Arc::<str>::from(key)
            })
            .collect::<Vec<_>>()
            .into_iter();
        let mut keys = Vec::with_capacity(count);
        let mut load = self.pressure.0.lock().unwrap();
        rows.retain(|_| {
            let key = candidates.next().unwrap();
            if load.pending.contains(&key) || keys.contains(&key) {
                return false;
            }
            keys.push(key);
            true
        });
        let count = rows.len();
        if count == 0 {
            return Ok(());
        }
        if rows.iter().any(|r| payload_bytes(r) > self.max_bytes) {
            return Err(Failure::Backpressure);
        }
        // Include owned strings, shared keys, channel metadata and serialization scratch.
        let sizes = rows
            .iter()
            .map(|r| {
                512 + 4 * [
                    &r.open,
                    &r.high,
                    &r.low,
                    &r.close,
                    &r.volume,
                    &r.quote_turnover,
                ]
                .iter()
                .map(|s| s.capacity())
                .sum::<usize>()
            })
            .collect::<Vec<_>>();
        let bytes = sizes.iter().sum::<usize>();
        // Admit the whole message, but release each row with its own batch.
        let permits = self
            .tx
            .try_reserve_many(count)
            .map_err(|_| Failure::Backpressure)?;
        if load.pending.len() + count > 4096 || load.bytes + bytes > MAX_BYTES {
            return Err(Failure::Backpressure);
        }
        load.pending.extend(keys.iter().cloned());
        load.queued += count;
        load.bytes += bytes;
        *load.times.entry(at).or_default() += count;
        drop(load);
        for (((permit, row), key), bytes) in permits.zip(rows).zip(keys).zip(sizes) {
            permit.send(Envelope {
                row: Some(row),
                pressure: self.pressure.clone(),
                at,
                key,
                bytes,
            });
        }
        Ok(())
    }
}

impl Envelope {
    fn drain_into(&mut self, rows: &mut Vec<Observation>) {
        rows.push(self.row.take().expect("queued WS row"));
        self.pressure.0.lock().unwrap().queued -= 1;
    }
}

impl Drop for Envelope {
    fn drop(&mut self) {
        let mut load = self.pressure.0.lock().unwrap();
        if self.row.is_some() {
            load.queued -= 1;
        }
        load.pending.remove(&self.key);
        load.bytes -= self.bytes;
        let n = load.times.get_mut(&self.at).unwrap();
        *n -= 1;
        if *n == 0 {
            load.times.remove(&self.at);
        }
    }
}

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
        options: super::FreshOptions,
        now: fn() -> i64,
        output: &Sender,
    ) -> Result<(), sqlx::Error> {
        let group_size = options.ws_shard_symbols;
        if !(1..=200).contains(&group_size) {
            return Err(sqlx::Error::InvalidArgument("invalid WS shard size".into()));
        }
        let rows = targets(pool, options.max_symbols as u32).await?;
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
                if let Err(reason) =
                    maintain(&url, &ids, now, &tx, options.ws_max_payload_bytes).await
                {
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
    capacity: &crate::storage::aggregation::capacity::Capacity,
    url: &str,
    options: super::FreshOptions,
    mut stop: tokio::sync::watch::Receiver<()>,
    (tx, mut rx): (Sender, Receiver),
) -> Result<(), sqlx::Error> {
    let subscriptions = async move {
        let mut groups = Subscriptions::default();
        let mut tick = tokio::time::interval(Duration::from_millis(options.tick_ms as u64));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {biased; _=stop.changed()=>break, _=tick.tick()=>{}}
            if let Err(e) = groups
                .refresh(
                    pool,
                    url,
                    options,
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
        loop {
            match write_batch(pool, &mut rx, options.batch_transaction_timeout_ms as u32).await {
                Ok(None) => break,
                Ok(Some(result)) => {
                    capacity.inserted(&result);
                    if result.conflicting > 0 {
                        eprintln!("market-data WS conflicts={}", result.conflicting)
                    }
                }
                Err(sqlx::Error::PoolClosed) => return Err(sqlx::Error::PoolClosed),
                // REST fallback and continuous collection recover missing minutes.
                Err(e) => eprintln!("market-data WS batch failed after retry: {e}"),
            }
        }
        Ok(())
    };
    tokio::try_join!(subscriptions, writer)?;
    Ok(())
}

async fn collect_batch(input: &mut Receiver) -> Option<(Vec<Observation>, Vec<Envelope>)> {
    let mut first = input.recv().await?;
    let deadline = first.at + input.dwell;
    let max_rows = first.pressure.1;
    let mut bytes = payload_bytes(first.row.as_ref().unwrap());
    let mut rows = Vec::new();
    first.drain_into(&mut rows);
    let mut guards = vec![first];
    while rows.len() < max_rows && bytes < input.max_bytes {
        // Drain ready rows even after a slow write, but never start a fresh dwell period.
        let Ok(Some(mut next)) = tokio::time::timeout_at(deadline, input.recv()).await else {
            break;
        };
        bytes += payload_bytes(next.row.as_ref().unwrap());
        if bytes > input.max_bytes {
            input.front = Some(next);
            break;
        }
        next.drain_into(&mut rows);
        guards.push(next);
    }
    Some((rows, guards))
}

pub async fn write_batch(
    pool: &sqlx::PgPool,
    input: &mut Receiver,
    timeout_ms: u32,
) -> Result<Option<crate::storage::InsertResult>, sqlx::Error> {
    let Some((rows, _guards)) = collect_batch(input).await else {
        return Ok(None);
    };
    // Keep the same rows and pressure guards across an uncertain commit acknowledgement.
    let write = || async {
        let mut db = pool.acquire().await?;
        crate::storage::insert_candle_batch(&mut db, &rows, Some(timeout_ms))
            .await
            .map(Some)
    };
    match write().await {
        Err(e) if !pool.is_closed() => {
            eprintln!(
                "market-data WS retry rows={} sqlstate={:?}",
                rows.len(),
                e.as_database_error().and_then(|db| db.code())
            );
            write().await
        }
        result => result,
    }
}

pub async fn maintain(
    url: &str,
    ids: &HashMap<String, i32>,
    now: impl Fn() -> i64,
    output: &Sender,
    max_payload: usize,
) -> Result<(), Failure> {
    let mut delay = Duration::from_secs(1);
    loop {
        let result = tokio::select! {
            _ = output.tx.closed() => return Ok(()),
            result = receive(url,ids,&now,output,&mut delay,max_payload) => result,
        };
        match result {
            Ok(()) | Err(Failure::InvalidShard | Failure::Backpressure) => return result,
            Err(reason) => eprintln!("market-data WS reconnect: {reason:?}, delay={delay:?}"),
        }
        tokio::select! {
            _ = output.tx.closed() => return Ok(()),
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
    output: &Sender,
    delay: &mut Duration,
    max_payload: usize,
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
        .max_message_size(Some(max_payload))
        .max_frame_size(Some(max_payload));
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
            _=output.tx.closed()=>return Ok(()),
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
                        if !bars.is_empty(){output.enqueue(bars)?;}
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
    #[tokio::test(start_paused = true)]
    async fn batch_dwell() {
        let row = |instrument_id| Observation {
            instrument_id,
            open_time: chrono::Utc::now(),
            open: "1".into(),
            high: "1".into(),
            low: "1".into(),
            close: "1".into(),
            volume: "1".into(),
            quote_turnover: "1".into(),
        };
        let options = crate::bybit::FreshOptions {
            batch_dwell_ms: 40,
            batch_max_rows: 3,
            ..Default::default()
        };
        let (tx, mut rx) = configured_channel(4, options);
        let start = Instant::now();
        tx.enqueue(vec![row(1)]).unwrap();
        tokio::time::advance(Duration::from_millis(10)).await;
        let (batch, ()) = tokio::join!(collect_batch(&mut rx), async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tx.enqueue(vec![row(2)]).unwrap();
        });
        assert_eq!(batch.unwrap().0.len(), 2);
        assert_eq!(start.elapsed(), Duration::from_millis(40));
        for (limit, count, close) in [
            (usize::MAX, 3, false),
            (payload_bytes(&row(1)), 1, false),
            (usize::MAX, 1, true),
        ] {
            let (tx, mut rx) = configured_channel(
                4,
                crate::bybit::FreshOptions {
                    batch_max_bytes: limit,
                    ..options
                },
            );
            tx.enqueue((1..=count).map(row).collect()).unwrap();
            if close {
                drop(tx);
            }
            let now = Instant::now();
            assert_eq!(
                collect_batch(&mut rx).await.unwrap().0.len(),
                count as usize
            );
            assert_eq!(now.elapsed(), Duration::ZERO);
        }
    }
    #[tokio::test(start_paused = true)]
    async fn pressure_limits() {
        let mut id = 0;
        let mut row = |size| Observation {
            instrument_id: {
                id += 1;
                id
            },
            open_time: chrono::Utc::now(),
            open: "1".repeat(size),
            high: "1".repeat(size),
            low: "1".repeat(size),
            close: "1".repeat(size),
            volume: "1".repeat(size),
            quote_turnover: "1".repeat(size),
        };
        let (tx, mut rx) = channel(4096);
        for i in 1..=4096 {
            tx.enqueue(vec![row(1)]).unwrap();
            if i <= 64 {
                assert_eq!(tx.pressure.allows_history(), i < 64);
            }
        }
        let mut guard = rx.recv().await.unwrap();
        guard.drain_into(&mut Vec::new());
        assert_eq!(tx.enqueue(vec![row(1)]), Err(Failure::Backpressure));
        drop(rx);
        tokio::time::advance(Duration::from_millis(999)).await;
        assert!(tx.pressure.allows_history());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!tx.pressure.allows_history());
        drop(guard);
        assert!(tx.pressure.allows_history());
        let (tx, mut rx) = channel(2);
        let mut guards = Vec::new();
        for i in 1..=2048 {
            tx.enqueue(vec![row(64)]).unwrap();
            let mut item = rx.recv().await.unwrap();
            item.drain_into(&mut Vec::new());
            guards.push(item);
            assert_eq!(tx.pressure.allows_history(), i < 1024);
        }
        assert_eq!(tx.enqueue(vec![row(1)]), Err(Failure::Backpressure));
        drop(guards);
        assert!(tx.pressure.allows_history());
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql:///unused")
            .unwrap();
        pool.close().await;
        tx.enqueue(vec![row(1)]).unwrap();
        assert!(write_batch(&pool, &mut rx, 5000).await.is_err());
        let load = tx.pressure.0.lock().unwrap();
        assert_eq!(
            (
                load.pending.len(),
                load.queued,
                load.bytes,
                load.times.len()
            ),
            (0, 0, 0, 0)
        );
    }
    #[test]
    fn pending_observations() {
        let (tx, mut rx) = channel(1);
        let first = Observation {
            instrument_id: 1,
            open_time: chrono::Utc::now(),
            open: "101".into(),
            high: "102".into(),
            low: "100".into(),
            close: "101.00".into(),
            volume: "1".into(),
            quote_turnover: "101".into(),
        };
        let same = Observation {
            close: "101".into(),
            ..first.clone()
        };
        let different = Observation {
            close: "101.000000000000000001".into(),
            ..first.clone()
        };
        tx.enqueue(vec![first.clone(), same.clone()]).unwrap();
        tx.enqueue(vec![same.clone()]).unwrap();
        assert_eq!(
            tx.enqueue(vec![different.clone()]),
            Err(Failure::Backpressure)
        );
        let mut guard = rx.try_recv().unwrap();
        let mut rows = Vec::new();
        guard.drain_into(&mut rows);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].close, "101.00");
        tx.enqueue(vec![same.clone(), different]).unwrap();
        let conflict = rx.try_recv().unwrap();
        assert_eq!(
            conflict.row.as_ref().unwrap().close,
            "101.000000000000000001"
        );
        drop(guard);
        tx.enqueue(vec![same]).unwrap();
        assert_eq!(rx.len(), 1);
        drop(rx);
        drop(conflict);
        assert!(tx.pressure.0.lock().unwrap().pending.is_empty());
    }
    #[tokio::test]
    async fn missed_pong_requires_new_ack() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (tx, mut rx) = channel(2);
        let client = tokio::spawn(async move {
            maintain(
                &url,
                &HashMap::from([("ABC".into(), 7)]),
                || 120000,
                &tx,
                1024,
            )
            .await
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
                timeout(WAIT, rx.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .row
                    .as_ref()
                    .unwrap()
                    .close,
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
        for (ack, oversized) in [
            ("wrong", false),
            ("closed-1m", false),
            ("closed-1m", true),
            ("timeout", false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let (tx, mut rx) = channel(1);
            let client = tokio::spawn(async move {
                receive(
                    &url,
                    &HashMap::from([("ABC".into(), 7)]),
                    || 120000,
                    &tx,
                    &mut Duration::from_secs(1),
                    256,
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
            let exact = format!(
                "{:<256}",
                candle("1.00000000000000001").into_text().unwrap().as_str()
            );
            assert_eq!(exact.len(), 256);
            socket.send(Message::text(exact.clone())).await.unwrap();
            let bars = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(bars.row.as_ref().unwrap().instrument_id, 7);
            assert_eq!(bars.row.as_ref().unwrap().close, "1.00000000000000001");
            if !oversized {
                drop(rx);
                assert_eq!(client.await.unwrap(), Ok(()));
                continue;
            }
            socket.send(Message::text(exact + " ")).await.unwrap();
            assert_eq!(
                timeout(WAIT, client).await.unwrap().unwrap(),
                Err(Failure::Transport)
            );
            assert!(rx.recv().await.is_none());
        }
    }
}
