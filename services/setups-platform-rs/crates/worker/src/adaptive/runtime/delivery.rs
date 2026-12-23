//! Bounded durable delivery executor, independent of detector/fetch progress.
use super::*;
use setups_db::continuous::outbox::{self, NotificationJob, NotificationOutcome};
use setups_db::push::{
    delete_push_subscription, get_or_create_vapid_keys, list_push_subscriptions,
    valid_push_endpoint, PushSubscriptionRow,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use web_push::{
    ContentEncoding, HyperWebPushClient, SubscriptionInfo, VapidSignatureBuilder, WebPushClient,
    WebPushError, WebPushMessageBuilder,
};

const DELIVERY_WORKERS: usize = 4;
const JOB_TIMEOUT: Duration = Duration::from_secs(45);
const SEND_TIMEOUT: Duration = Duration::from_secs(3);
const SUBSCRIBER_CONCURRENCY: usize = 8;

pub(super) async fn run(pool: PgPool, stopped: Arc<AtomicBool>, notify: Arc<Notify>) {
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..DELIVERY_WORKERS {
        let pool = pool.clone();
        let stopped = stopped.clone();
        let notify = notify.clone();
        tasks.spawn(async move {
            let worker = format!("adaptive-delivery-{}-{index}", std::process::id());
            while !stopped.load(Ordering::SeqCst) {
                let result = deliver_once(&pool, &worker, &stopped).await;
                if let Err(error) = result {
                    eprintln!("[adaptive-delivery] failed: {}", error.to_string().chars().take(240).collect::<String>());
                }
                tokio::select! {
                    _ = notify.notified() => {},
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {},
                }
            }
        });
    }
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result {
            eprintln!("[adaptive-delivery] executor failed: {error}");
        }
    }
}

async fn deliver_once(pool: &PgPool, worker: &str, stopped: &Arc<AtomicBool>) -> Result<(), WorkerError> {
    // Claim only work that this executor can start immediately; no RAM queue.
    for job in outbox::claim_notifications(pool, worker, 1).await? {
        let outcome = if stopped.load(Ordering::SeqCst) {
            NotificationOutcome::Retry { delay_seconds: 1, error: "executor stopping".into() }
        } else {
            match tokio::time::timeout(JOB_TIMEOUT, send_job(pool, worker, &job, stopped.clone())).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => NotificationOutcome::Retry {
                    delay_seconds: 2_i64.pow(job.attempts.clamp(0, 5) as u32),
                    error: error.to_string().chars().take(240).collect(),
                },
                Err(_) => NotificationOutcome::Retry { delay_seconds: 2, error: "delivery timeout".into() },
            }
        };
        outbox::finish_notification(pool, worker, &job, outcome).await?;
    }
    Ok(())
}

fn payload(job: &NotificationJob) -> Result<Vec<u8>, WorkerError> {
    if job.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID || job.payload.get("rawKind").is_some() {
        if job.algorithm_id != setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID { return Err(invalid("invalid native delivery kind")); }
        let instrument: AdaptiveInstrument = serde_json::from_value(job.payload["instrument"].clone())?;
        let message = crate::telegram::resistance_delivery_text(&job.payload,&job.owner_id,job.slot_id,
            job.generation_id,job.config_revision,job.fixed_config.as_ref(),job.raw_close_unix).map_err(invalid)?;
        let body = serde_json::to_vec(&json!({"symbol":instrument.symbol,"setupId":job.setup_id,"slotId":job.slot_id,
            "tag":format!("setup-{}",job.setup_id),"timestamp":job.raw_close_unix.checked_mul(1000).ok_or_else(||invalid("raw timestamp overflow"))?,
            "expiresAt":job.expires_at_unix.checked_mul(1000).ok_or_else(||invalid("expiry overflow"))?,
            "recommendation":if job.slot_id.is_some(){json!({"direction":"short"})}else{Value::Null},"message":message}))?;
        if body.len()>3800 { return Err(invalid("native notification exceeds push payload budget")); }
        return Ok(body);
    }
    let instrument: AdaptiveInstrument = serde_json::from_value(job.payload["instrument"].clone())?;
    let raw: SpikeSetup = serde_json::from_value(job.payload["raw"].clone())?;
    let recommendation = &job.payload["recommendation"];
    let external=job.payload["externalName"].as_str().ok_or_else(||invalid("outbox external name missing"))?;
    if raw.close_time_unix != job.raw_close_unix || raw.algorithm_id!=job.algorithm_id
        || external.trim().is_empty() || external.chars().count()>120 || external.len()>480 || external.chars().any(char::is_control)
        || serde_json::to_vec(recommendation)?.len() > MAX_SNAPSHOT_BYTES
    {
        return Err(invalid("outbox payload differs from saved setup"));
    }
    let message=if job.slot_id.is_none() && job.generation_id.is_none() && job.config_revision.is_none()
        && recommendation.is_null() && let Some(fence)=job.fixed_config.as_ref() {
        if fence["algorithmVersion"]!=raw.algorithm_version || fence["params"]!=serde_json::to_value(&raw.params)? {
            return Err(invalid("fixed delivery config differs from raw setup"));
        }
        let watch = crate::telegram::fixed_watch_text(&instrument.symbol, external, &instrument.exchange, raw.close_time_unix).map_err(invalid)?;
        super::fixed_message(watch, &job.payload, &raw.algorithm_id, raw.close_time_unix, &raw.close_price).map_err(invalid)?
    } else if job.slot_id.is_some() && job.generation_id.is_some() && job.config_revision.is_some()
        && job.fixed_config.is_none() && recommendation["externalName"]==job.payload["externalName"] {
        recommendation_message(&instrument,&raw,recommendation)?
    } else {return Err(invalid("outbox delivery mode is inconsistent"));};
    let payload = serde_json::to_vec(&json!({
        "symbol":instrument.symbol,"setupId":job.setup_id,"slotId":job.slot_id,
        "tag":format!("setup-{}",job.setup_id),"timestamp":job.raw_close_unix*1000,
        "expiresAt":job.expires_at_unix*1000,
        "recommendation":if recommendation.is_null(){Value::Null}else{json!({"direction":recommendation["direction"]})},"message":message,
    }))?;
    if payload.len() > 3800 {
        return Err(invalid("adaptive notification exceeds push payload budget"));
    }
    Ok(payload)
}

fn push_ttl(expires_at_unix: i64, now: chrono::DateTime<chrono::Utc>) -> Option<u32> {
    let deadline = chrono::DateTime::from_timestamp(expires_at_unix, 0)?;
    // Reject negative durations before rounding: zero TTL still permits immediate delivery.
    let remaining = (deadline - now).to_std().ok()?;
    Some(remaining.as_secs().min(28 * 24 * 60 * 60) as u32)
}

async fn send_job(
    pool: &PgPool,
    worker: &str,
    job: &NotificationJob,
    stopped: Arc<AtomicBool>,
) -> Result<NotificationOutcome, WorkerError> {
    if push_ttl(job.expires_at_unix, chrono::Utc::now()).is_none()
        || !notification_permitted(pool, worker, job).await?
    {
        return Ok(NotificationOutcome::Skipped);
    }
    let payload = match payload(job) {
        Ok(payload) => payload,
        Err(_) => return Ok(NotificationOutcome::Failed { error: "invalid saved delivery payload".into() }),
    };
    let subscriptions = list_push_subscriptions(pool, 100).await?;
    if subscriptions.is_empty() {
        return Ok(NotificationOutcome::Skipped);
    }
    let (_, private_key) = get_or_create_vapid_keys(pool).await?;
    let context=Arc::new(SendContext {pool:pool.clone(),worker:worker.into(),job:job.clone(),payload,
        private_key,stopped,client:HyperWebPushClient::new()});
    let mut tasks=tokio::task::JoinSet::new();
    for row in subscriptions {
        if !valid_push_endpoint(&row.endpoint) {continue;}
        let context=context.clone();
        tasks.spawn(async move {context.send(row).await});
        if tasks.len()>=SUBSCRIBER_CONCURRENCY && !send_result(tasks.join_next().await.unwrap())? {
            return Ok(NotificationOutcome::Skipped);
        }
    }
    while let Some(result)=tasks.join_next().await {
        if !send_result(result)? {return Ok(NotificationOutcome::Skipped);}
    }
    Ok(NotificationOutcome::Sent)
}

async fn notification_permitted(pool:&PgPool,worker:&str,job:&NotificationJob)->Result<bool,WorkerError> {
    outbox::notification_permitted(pool,worker,job).await.map_err(Into::into)
}

fn send_result(result:Result<Result<bool,WorkerError>,tokio::task::JoinError>)->Result<bool,WorkerError> {
    result.map_err(|_|invalid("push subscriber task failed"))?
}
struct SendContext {
    pool:PgPool,worker:String,job:NotificationJob,payload:Vec<u8>,private_key:String,
    stopped:Arc<AtomicBool>,client:HyperWebPushClient,
}
impl SendContext {
    async fn send(&self,row:PushSubscriptionRow)->Result<bool,WorkerError> {
        let info=SubscriptionInfo::new(row.endpoint.clone(),row.p256dh,row.auth);
        let mut signature=VapidSignatureBuilder::from_base64(&self.private_key,&info).map_err(|_|invalid("invalid push signing keys"))?;
        signature.add_claim("sub","mailto:admin@example.invalid");
        let signature=signature.build().map_err(|_|invalid("invalid push signature"))?;
        if self.stopped.load(Ordering::SeqCst) || push_ttl(self.job.expires_at_unix, chrono::Utc::now()).is_none()
            || !outbox::renew_notification(&self.pool,&self.worker,&self.job).await?
            || !notification_permitted(&self.pool,&self.worker,&self.job).await? {return Ok(false);}
        let Some(ttl) = push_ttl(self.job.expires_at_unix, chrono::Utc::now()) else { return Ok(false); };
        let mut builder=WebPushMessageBuilder::new(&info);
        builder.set_payload(ContentEncoding::Aes128Gcm,&self.payload);
        builder.set_ttl(ttl);builder.set_vapid_signature(signature);
        let notification=builder.build().map_err(|_|invalid("invalid push message"))?;
        match tokio::time::timeout(SEND_TIMEOUT,self.client.send(notification)).await {
            Ok(Ok(()))=>Ok(true),
            Ok(Err(WebPushError::EndpointNotFound(_))) | Ok(Err(WebPushError::EndpointNotValid(_)))=>{
                delete_push_subscription(&self.pool,&row.endpoint).await?;Ok(true)
            },
            _=>Err(invalid("push transport failed or timed out")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_ttl_includes_deadline_and_floors_remaining_seconds() {
        let expiry = 1_800_000_060;
        let deadline = chrono::DateTime::from_timestamp(expiry, 0).unwrap();
        for (offset_us, expected) in [
            (-1_999_999, Some(1)), (-1_000_000, Some(1)), (-500_000, Some(0)),
            (-1, Some(0)), (0, Some(0)), (1, None),
        ] {
            let now = deadline + chrono::TimeDelta::microseconds(offset_us);
            assert_eq!(push_ttl(expiry, now), expected, "offset_us={offset_us}");
        }
    }

    #[test]
    fn push_ttl_caps_storage_at_28_days() {
        let now = chrono::DateTime::UNIX_EPOCH;
        assert_eq!(push_ttl(2_419_199, now), Some(2_419_199));
        assert_eq!(push_ttl(2_419_200, now), Some(2_419_200));
        assert_eq!(push_ttl(2_419_201, now), Some(2_419_200));
    }

    fn fixed()->NotificationJob {
        let raw=SpikeSetup {algorithm_id:"price_volume_spike".into(),algorithm_version:"1.1.1".into(),
            open_time_unix:86340,close_time_unix:86400,close_price:"100".into(),params:AlgorithmParams::default(),details:None};
        NotificationJob {id:1,setup_id:2,owner_id:"admin".into(),algorithm_id:raw.algorithm_id.clone(),slot_id:None,
            generation_id:None,config_revision:None,fixed_config:Some(json!({"algorithmVersion":raw.algorithm_version,"params":raw.params})),
            lease_token:1,raw_close_unix:raw.close_time_unix,expires_at_unix:86460,attempts:1,
            payload:json!({"instrument":{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"},"raw":raw,
                "recommendation":null,"externalName":"Saved fixed name"})}
    }
    fn adaptive()->NotificationJob {
        let mut job=fixed();job.slot_id=Some(7);job.generation_id=Some(3);job.config_revision=Some(1);job.fixed_config=None;
        job.payload["externalName"]="Saved adaptive name".into();
        job.payload["recommendation"]=json!({"direction":"short","tpPct":14,"slPct":4,"rawR":0.32,"meanR":0.21,"robustScore":0.29,
            "timeShiftMinutes":3,"priceChangePct":1,"clusterEnabled":false,"clusterGapMinutes":null,
            "provenance":{"algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","optimizerVersion":"plan-a-continuous-1","seed":42,
                "snapshotHash":"fixture","capturedAt":"2026-11-12T00:00:00Z","fromUnix":0,"toUnix":86400,"observationCutoff":86400},
            "studyId":42,"generationId":3,"slotId":7,"ownerId":"admin","externalName":"Saved adaptive name","params":job.payload["raw"]["params"],
            "rawSignalAt":86400,"recommendedEntryAt":86580});
        job
    }
    #[test]
    fn fixed_job_with_null_recommendation_builds_watch_not_adaptive_payload() {
        let value:Value=serde_json::from_slice(&payload(&fixed()).unwrap()).unwrap();
        assert!(value["message"].as_str().unwrap().starts_with("WATCH BTCUSDT"));
        assert!(value["message"].as_str().unwrap().contains("1970-01-02 00:00:00 UTC"));
        assert!(value["recommendation"].is_null());assert!(value["slotId"].is_null());assert_eq!(value["expiresAt"],86460000);
    }
    #[test]
    fn fixed_message_push_keeps_adaptive_metadata_empty() {
        let mut job = fixed();
        job.payload["fixedRecommendation"] = json!({"direction":"long","tpPct":30,"slPct":10,
            "timeShiftMinutes":90,"priceChangePct":1});
        let value: Value = serde_json::from_slice(&payload(&job).unwrap()).unwrap();
        let text = value["message"].as_str().unwrap();
        assert!(text.starts_with("LONG BTCUSDT · Saved fixed name"));
        assert!(text.contains("не выше 99,00 USDT"));
        assert!(value["recommendation"].is_null() && value["slotId"].is_null());
        let mut adaptive = adaptive();
        let before = payload(&adaptive).unwrap();
        adaptive.payload["fixedRecommendation"] = job.payload["fixedRecommendation"].clone();
        assert_eq!(payload(&adaptive).unwrap(), before);
    }
    #[test]
    fn adaptive_job_uses_immutable_saved_recommendation_and_seconds() {
        let value:Value=serde_json::from_slice(&payload(&adaptive()).unwrap()).unwrap();
        assert_eq!(value["recommendation"]["direction"],"short");assert_eq!(value["slotId"],7);
        let text=value["message"].as_str().unwrap();
        assert!(text.contains("SHORT"));assert!(text.contains("⏳ Рекомендуемое время входа: 00:03:00 UTC"));assert!(text.contains("Saved adaptive name"));
        assert!(text.contains("🎯 TP = 14%, SL = 4% (от фактической цены входа)"));
        assert!(!text.contains("1970-") && !text.contains("Прогноз") && !text.contains("матрица"));
    }
    #[test]
    fn mixed_delivery_modes_mismatched_snapshots_and_oversized_payloads_fail() {
        let mut job=fixed();job.slot_id=Some(1);assert!(payload(&job).is_err());
        let mut job=fixed();job.fixed_config.as_mut().unwrap()["algorithmVersion"]="wrong".into();assert!(payload(&job).is_err());
        let mut job=adaptive();job.payload["externalName"]="renamed".into();assert!(payload(&job).is_err());
        let mut job=adaptive();job.raw_close_unix+=60;assert!(payload(&job).is_err());
        let mut job=adaptive();job.payload["recommendation"]["padding"]="x".repeat(MAX_SNAPSHOT_BYTES).into();assert!(payload(&job).is_err());
    }

    #[test]
    fn native_delivery_webpush_preserves_exact_native_short_and_saved_expiry() {
        for adaptive in [false,true] {
            let (saved,_) = crate::telegram::resistance_delivery_tests::fixture(adaptive);
            let job = NotificationJob { id:saved.id,setup_id:saved.setup_id,owner_id:saved.owner_id,algorithm_id:saved.algorithm_id,
                slot_id:saved.slot_id,generation_id:saved.generation_id,config_revision:saved.config_revision,fixed_config:saved.fixed_config,
                lease_token:saved.lease_token,raw_close_unix:saved.raw_close_unix,expires_at_unix:saved.expires_at_unix,
                attempts:saved.attempts,payload:saved.payload };
            let bytes=payload(&job).unwrap();
            let value:Value=serde_json::from_slice(&bytes).unwrap();
            assert!(value["message"].as_str().unwrap().starts_with("SHORT TEST"));
            assert!(value["message"].as_str().unwrap().contains("9007199254740993.00000001"));
            assert_eq!(value["expiresAt"],job.expires_at_unix*1000);
            assert_eq!(value["timestamp"],job.raw_close_unix*1000);
            assert_eq!(value["recommendation"],if adaptive {json!({"direction":"short"})}else{Value::Null});
            assert_eq!(payload(&job).unwrap(),bytes);
        }
    }
}
