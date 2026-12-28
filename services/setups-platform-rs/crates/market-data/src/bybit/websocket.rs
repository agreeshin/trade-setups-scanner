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

/// One subscription generation. Dropping this future closes its socket and timers.
pub async fn receive(
    url: &str,
    ids: &HashMap<String, i32>,
    now: impl Fn() -> i64,
    output: &mpsc::Sender<Vec<Observation>>,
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
                    Some("pong") if acknowledged=>deadline=None,
                    Some("ping") if acknowledged&&msg["ret_msg"]=="pong"=>deadline=None,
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
    async fn subscription_gate() {
        for ack in ["wrong", "closed-1m", "timeout"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let (tx, mut rx) = mpsc::channel(1);
            let client = tokio::spawn(async move {
                receive(&url, &HashMap::from([("ABC".into(), 7)]), || 120000, &tx).await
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
