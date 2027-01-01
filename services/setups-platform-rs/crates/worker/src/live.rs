use crate::WorkerError;
use serde_json::{Value, json};
use setups_db::controls::instrument_list_by_kind;
use setups_db::push::{
    delete_push_subscription, get_or_create_vapid_keys, list_push_subscriptions,
    valid_push_endpoint,
};
use setups_db::runs::{insert_live_setup, last_live_setup_open_time};
use setups_domain::{
    AlgorithmParams, PushStatus, SpikeSetup,
    parameter_metadata::{ALGORITHMS, FixedLivePath},
};
use setups_mdclient::{CatalogInstrument, MarketDataClient};
use setups_replay::{CandleSource, ReplayRunOptions, replay_run};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgPool;
use sqlx::Row;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use web_push::{
    ContentEncoding, HyperWebPushClient, SubscriptionInfo, VapidSignatureBuilder, WebPushClient,
    WebPushError, WebPushMessageBuilder,
};

mod fixed;
pub(crate) use fixed::triangles::VerifiedHistory;

/// One algorithm participating in a live tick. The spike checkpoint suffix
/// stays empty so existing `live-checkpoint:{instrument}` entries keep
/// working; the drop algorithm uses its own namespaced key.
#[derive(Clone)]
struct LiveAlgorithm {
    params: AlgorithmParams,
    config_hash: String,
    checkpoint_suffix: String,
    stored: Option<Arc<Value>>,
    profile_id: Option<i64>,
    profile_updated: Option<chrono::DateTime<chrono::Utc>>,
    fixed_analytics: Option<Value>,
}

fn detector_settings(mut value: Value) -> Value {
    if let Some(fields) = value.as_object_mut() {
        fields.remove("fixedAnalytics");
    }
    value
}

fn live_config_hash(version: &str, params_value: &Value) -> String {
    let payload = json!([version, params_value]);
    let mut hasher = Sha256::new();
    hasher.update(payload.to_string());
    format!("{:x}", hasher.finalize())
}

async fn active_live_algorithms(pool: &PgPool) -> Result<Vec<LiveAlgorithm>, WorkerError> {
    // The previous plan has been dropped by the time the loop re-reads the list:
    // profiles the user deleted while running are removed here.
    if let Err(error) = setups_db::fixed_profiles::purge_deleted(pool, "admin").await {
        eprintln!("fixed profile purge failed: {error}");
    }
    let mut algorithms = Vec::new();
    let rows = sqlx::query(
        "select id,algorithm_id,algorithm_version,params,fixed_analytics,p.updated_at,
                s.detail->>'numericConfigError' as config_error,
                s.updated_at < greatest(p.updated_at,(select updated_at from settings where key='live')) as stale_error
         from fixed_live_profiles p
         left join fixed_live_profile_status s on s.profile_id=p.id
         where owner_id='admin' and enabled and not delete_requested
           and algorithm_id not in ('triangles_bullish','triangles_bearish')
         order by id",
    )
    .fetch_all(pool)
    .await?;
    for row in rows {
        let profile_id: i64 = row.try_get("id")?;
        let algorithm_id: String = row.try_get("algorithm_id")?;
        let algorithm_version: String = row.try_get("algorithm_version")?;
        let params_value: Value = row.try_get("params")?;
        let fixed_analytics: Option<Value> = row.try_get("fixed_analytics")?;
        let decoded = (|| {
            let live = ALGORITHMS.iter().find(|entry| entry.identity.algorithm_id == algorithm_id)
                .ok_or("unknown_algorithm")?;
            let FixedLivePath::Numeric { checkpoint_suffix } = live.fixed else {
                return Err("native_live_unavailable");
            };
            let registration = live.numeric.ok_or("unknown_algorithm")?;
            if registration.version != algorithm_version { return Err("invalid_algorithm_version"); }
            let params = (registration.decode)(params_value.clone()).map_err(|_| "invalid_params")?;
            setups_detector::shared::SharedProfile::validate_fixed(&params).map_err(|_| "invalid_params")?;
            setups_domain::parameter_metadata::fixed_analytics(&algorithm_id, fixed_analytics.as_ref())
                .map_err(|_| "invalid_analytics")?;
            Ok((params, checkpoint_suffix))
        })();
        let previous: Option<String> = row.try_get("config_error")?;
        let error = decoded.as_ref().err().copied();
        if previous.as_deref() != error || (error.is_some() && row.try_get::<Option<bool>, _>("stale_error")? == Some(true)) {
            let updated: chrono::DateTime<chrono::Utc> = row.try_get("updated_at")?;
            // Only touch our own diagnostic, and never apply a stale scan after an edit.
            let result = if let Some(code) = error {
                sqlx::query("insert into fixed_live_profile_status(profile_id,state,ready,total,waiting,errors,detail,last_scan_at,updated_at)
                    select id,'error',0,0,0,1,$3,now(),now() from fixed_live_profiles
                    where id=$1 and updated_at=$2 and enabled and not delete_requested for share
                    on conflict(profile_id) do update set state='error',ready=0,total=0,waiting=0,errors=1,
                    detail=excluded.detail,last_scan_at=now(),updated_at=now()")
                    .bind(profile_id).bind(updated).bind(json!({"lastError":code,"numericConfigError":code})).execute(pool).await
            } else {
                sqlx::query("delete from fixed_live_profile_status s using fixed_live_profiles p
                    where s.profile_id=p.id and p.id=$1 and p.updated_at=$2 and s.detail ? 'numericConfigError'")
                    .bind(profile_id).bind(updated).execute(pool).await
            };
            if let Err(e) = result { eprintln!("numeric profile {profile_id} status failed: {e}"); }
        }
        let Ok((params, checkpoint_suffix)) = decoded else { continue };
        // JSONB reorders fields. Keep the detector's typed serialization used by legacy checkpoints.
        let config_hash = live_config_hash(&algorithm_version, &serde_json::to_value(&params)?);
        let stored = json!({
            "params": params_value,
            "algorithmVersion": algorithm_version,
            "fixedAnalytics": fixed_analytics,
        });
        algorithms.push(LiveAlgorithm {
            params,
            config_hash,
            checkpoint_suffix: format!("{checkpoint_suffix}:profile:{profile_id}"),
            stored: Some(Arc::new(stored)),
            profile_id: Some(profile_id),
            profile_updated: Some(row.try_get("updated_at")?),
            fixed_analytics,
        });
    }
    Ok(algorithms)
}

pub fn evaluate_delivery_age(
    close_time_unix: i64,
    now_unix: i64,
    max_age_seconds: i64,
) -> (Option<i64>, bool) {
    let age = now_unix - close_time_unix;
    if age < 0 {
        return (None, false);
    }
    (Some(age), age <= max_age_seconds)
}

pub struct LiveScanResult {
    pub new_setups: Vec<SpikeSetup>,
    pub notified: u64,
    pub last_processed_unix: Option<i64>,
    pub ready: bool,
}

#[allow(clippy::too_many_arguments)]
pub async fn live_scan_once<S: CandleSource>(
    pool: &PgPool,
    source: &S,
    instruments: &[(String, String, String)],
    now_unix: i64,
    from_unix: Option<i64>,
    delivery_now_unix: Option<i64>,
    params: &AlgorithmParams,
    max_age_seconds: i64,
    stopped: Option<&AtomicBool>,
) -> Result<LiveScanResult, WorkerError> {
    let required_minutes = i64::from(params.baseline_long_days()) * 1440;
    let from_unix = from_unix.unwrap_or(now_unix - 600);
    // Align the warmup start down to a whole minute like the TS scanner.
    let warmup_unix = (from_unix - required_minutes * 60).div_euclid(60) * 60;
    let params_value = serde_json::to_value(params).unwrap_or(Value::Null);
    let mut result = LiveScanResult {
        new_setups: Vec::new(),
        notified: 0,
        last_processed_unix: None,
        ready: false,
    };
    for (exchange, category, symbol) in instruments {
        if stopped.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
            break;
        }
        let previous = last_live_setup_open_time(
            pool,
            exchange,
            category,
            symbol,
            params.algorithm_id(),
            params.algorithm_version(),
            &params_value,
            None,
        )
        .await?;
        let run = replay_run(ReplayRunOptions {
            source,
            from_unix,
            to_unix: now_unix,
            params: Some(params.clone()),
            last_setup_unix: previous,
            warmup_unix: Some(warmup_unix),
            cancel: None,
        })
        .await
        .map_err(|error| WorkerError::Source(error.to_string()))?;
        if run.cancelled {
            break;
        }
        result.last_processed_unix = run.last_processed_unix;
        result.ready = run.last_status == Some(PushStatus::Evaluated);
        for setup in &run.setups {
            let inserted = insert_live_setup(pool, exchange, category, symbol, setup).await?;
            if inserted.is_some() {
                let (_, eligible) = evaluate_delivery_age(
                    setup.close_time_unix,
                    delivery_now_unix.unwrap_or(now_unix),
                    max_age_seconds,
                );
                if eligible {
                    send_web_push_notifications(
                        pool,
                        symbol,
                        setup.close_time_unix,
                        max_age_seconds,
                    )
                    .await;
                    result.notified += 1;
                }
                result.new_setups.push(setup.clone());
            }
        }
    }
    Ok(result)
}

pub struct LiveHandle {
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl LiveHandle {
    pub async fn stop(self) {
        let started=std::time::Instant::now();
        setups_db::diagnostics::emit(setups_db::diagnostics::Level::Info,"live_shutdown_requested",json!({"stage":"drain_and_join"}));
        self.stopped.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
        let result=self.task.await;
        setups_db::diagnostics::emit(if result.is_err(){setups_db::diagnostics::Level::Error}else{setups_db::diagnostics::Level::Info},
            "live_shutdown_joined",json!({"duration_ms":started.elapsed().as_millis() as u64,
                "outcome":match result {Ok(())=>"joined",Err(error) if error.is_cancelled()=>"cancelled",Err(_)=>"task_panicked"}}));
    }
}

/// Data producers never receive the dedicated serial adaptive control pool.
pub type TryLiveExtra = fn(usize, u64) -> Option<(usize, Box<dyn Send>)>;
pub type FixedMemory = Box<dyn Fn() -> Option<Box<dyn Send>> + Send + Sync>;
pub type FixedReserve = Arc<dyn Fn(u64) -> Option<FixedMemory> + Send + Sync>;

pub fn start_live_runtime(data_pool: PgPool, control_pool: PgPool, market_url: String, market_key: String,
    pressure: setups_mdclient::FreshPressure, try_extra: TryLiveExtra, fixed_reserve: FixedReserve,
    market_data: Option<PgPool>) -> LiveHandle {
    let stopped = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());
    let task_stopped = stopped.clone();
    let task_notify = notify.clone();
    let task = tokio::spawn(async move {
        // Independent timers: an expensive fixed catch-up must not keep an
        // otherwise current adaptive slot waiting for the next closed minute.
        tokio::join!(
            fixed::run(
                data_pool.clone(),
                setups_mdclient::MarketDataClient::new(&market_url, &market_key).with_fresh_pressure(pressure.clone()),
                task_stopped.clone(),
                task_notify.clone(),
                fixed_reserve,
                market_data,
            ),
            crate::adaptive::adaptive_live_loop(
                data_pool.clone(),
                control_pool,
                setups_mdclient::MarketDataClient::new(&market_url, &market_key).with_fresh_pressure(pressure),
                task_stopped.clone(),
                task_notify.clone(),
                try_extra
            ),
            crate::telegram::run(data_pool, task_stopped, task_notify, MarketDataClient::new(market_url, market_key)),
        );
    });
    LiveHandle {
        stopped,
        notify,
        task,
    }
}

pub async fn send_web_push_notifications(
    pool: &PgPool,
    symbol: &str,
    close_time_unix: i64,
    max_age_seconds: i64,
) {
    if max_age_seconds <= 0 {
        return;
    }
    let now = chrono::Utc::now().timestamp();
    if now < close_time_unix || max_age_seconds - (now - close_time_unix) < 0 {
        return;
    }
    let Ok((_, private_key)) = get_or_create_vapid_keys(pool).await else {
        eprintln!("[web-push] delivery unavailable");
        return;
    };
    let Ok(subscriptions) = list_push_subscriptions(pool, 100).await else {
        eprintln!("[web-push] delivery unavailable");
        return;
    };
    if subscriptions.is_empty() {
        return;
    }
    let payload = serde_json::to_vec(&json!({
        "symbol": symbol.chars().take(80).collect::<String>(),
        "timestamp": close_time_unix * 1000,
        "expiresAt": (close_time_unix + max_age_seconds) * 1000,
    }))
    .unwrap_or_default();
    let client = HyperWebPushClient::new();
    for row in &subscriptions {
        let remaining = max_age_seconds - (chrono::Utc::now().timestamp() - close_time_unix);
        if remaining < 0 || !valid_push_endpoint(&row.endpoint) {
            continue;
        }
        let info =
            SubscriptionInfo::new(row.endpoint.clone(), row.p256dh.clone(), row.auth.clone());
        let Ok(mut signature_builder) = VapidSignatureBuilder::from_base64(&private_key, &info)
        else {
            eprintln!("[web-push] delivery failed: invalid_keys");
            continue;
        };
        signature_builder.add_claim("sub", "mailto:admin@example.invalid");
        let Ok(signature) = signature_builder.build() else {
            continue;
        };
        let mut builder = WebPushMessageBuilder::new(&info);
        builder.set_payload(ContentEncoding::Aes128Gcm, &payload);
        builder.set_ttl(remaining.min(28 * 24 * 60 * 60) as u32);
        builder.set_vapid_signature(signature);
        let Ok(message) = builder.build() else {
            continue;
        };
        match client.send(message).await {
            Ok(()) => {}
            Err(WebPushError::EndpointNotFound(_)) | Err(WebPushError::EndpointNotValid(_)) => {
                let _ = delete_push_subscription(pool, &row.endpoint).await;
            }
            Err(_) => eprintln!("[web-push] delivery failed: network"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_age_boundaries_match_ts() {
        assert_eq!(evaluate_delivery_age(1000, 900, 60), (None, false));
        assert_eq!(evaluate_delivery_age(1000, 1000, 60), (Some(0), true));
        assert_eq!(evaluate_delivery_age(1000, 1060, 60), (Some(60), true));
        assert_eq!(evaluate_delivery_age(1000, 1061, 60), (Some(61), false));
    }

    #[test]
    fn warmup_start_aligns_down_to_whole_minute() {
        let aligned = (61i64 - 60).div_euclid(60) * 60;
        assert_eq!(aligned, 0);
        let exact = (120i64 - 60).div_euclid(60) * 60;
        assert_eq!(exact, 60);
        let negative = (1i64 - 120).div_euclid(60) * 60;
        assert_eq!(negative, -120);
    }
}
