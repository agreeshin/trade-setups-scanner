//! Authenticated process API. Research identity and independent live permission are separate.
pub mod runtime;
pub mod frozen;
use crate::{SessionAuth, config::OptimizationConfig, replay::guard_auth};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_db::continuous::{self as db, ADMIN_OWNER};
use setups_domain::parameter_metadata::{AdaptiveLivePath, algorithm_registration, numeric_parameters};
use setups_optimizer::{ContinuousContext, StudyRequest};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Debug, Clone)]
pub struct ContinuousRuntimeConfig {
    #[cfg(test)]
    pub(crate) checkpoint_barrier: Option<tokio::sync::mpsc::Sender<(u64,tokio::sync::oneshot::Sender<()>)>>,
    /// This lane never borrows the manual optimizer's admission or worker budget.
    pub optimizer: OptimizationConfig,
    pub workers: usize,
    /// Actual admission for complete resident chains, including CPU and frozen input.
    pub max_concurrent_chains: usize,
    pub poll: Duration,
    pub max_database_bytes: i64,
    /// Private durable snapshots/checkpoints, separate from resident RAM and history.
    pub max_runtime_bytes: i64,
    pub replay_admission: setups_db::admission::ReplayAdmissionLimits,
}
impl Default for ContinuousRuntimeConfig {
    fn default() -> Self {
        Self {
            #[cfg(test)]
            checkpoint_barrier: None,
            optimizer: OptimizationConfig {
                cpu_threads: 1,
                batch_size: 1,
                max_snapshot_bytes: 256 * 1024 * 1024,
                max_working_bytes: 64 * 1024 * 1024,
                max_setups_per_candidate: 10000,
                ..OptimizationConfig::default()
            },
            workers: 1,
            max_concurrent_chains: 1,
            poll: Duration::from_millis(250),
            max_database_bytes: 48 * 1024 * 1024 * 1024,
            max_runtime_bytes: 16 * 1024 * 1024 * 1024,
            replay_admission: Default::default(),
        }
    }
}
impl ContinuousRuntimeConfig {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(&mut |key| std::env::var(key).ok())
    }

    fn from_lookup(get: &mut dyn FnMut(&str) -> Option<String>) -> Result<Self, String> {
        let mut config = Self::default();
        for (key, target, max) in [
            ("CONTINUOUS_WORKERS", &mut config.workers, 4),
            ("CONTINUOUS_MAX_CONCURRENT_CHAINS", &mut config.max_concurrent_chains, 4),
            (
                "CONTINUOUS_MAX_SNAPSHOT_BYTES",
                &mut config.optimizer.max_snapshot_bytes,
                8 * 1024 * 1024 * 1024u64,
            ),
            (
                "CONTINUOUS_MAX_WORKING_BYTES",
                &mut config.optimizer.max_working_bytes,
                512 * 1024 * 1024,
            ),
            (
                "CONTINUOUS_MAX_SETUPS_PER_CANDIDATE",
                &mut config.optimizer.max_setups_per_candidate,
                100000,
            ),
        ] {
            if let Some(value) = get(key) {
                let value = value
                    .parse::<u64>()
                    .map_err(|_| format!("{key} must be a positive integer"))?;
                if value == 0 || value > max {
                    return Err(format!("{key} must be in 1..={max}"));
                }
                *target = usize::try_from(value)
                    .map_err(|_| format!("{key} does not fit this platform"))?;
            }
        }
        if let Some(value) = get("CONTINUOUS_MAX_DATABASE_BYTES") {
            config.max_database_bytes = value
                .parse::<i64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or("CONTINUOUS_MAX_DATABASE_BYTES must be a positive integer")?;
        }
        if let Some(value)=get("CONTINUOUS_MAX_RUNTIME_BYTES") {
            config.max_runtime_bytes=value.parse::<i64>().ok().filter(|value|*value>0 && *value<=64*1024*1024*1024)
                .ok_or("CONTINUOUS_MAX_RUNTIME_BYTES must be in 1..=68719476736")?;
        }
        Ok(config)
    }
}

pub struct ContinuousState {
    pub pool: sqlx::PgPool,
    pub auth: Arc<SessionAuth>,
    pub config: ContinuousRuntimeConfig,
    pub notify: Arc<Notify>,
    pub available: Arc<AtomicBool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinuousConfig {
    pub lookback_days: f64,
    pub min_setups_per_day: Vec<f64>,
    #[serde(default = "default_mean")]
    pub min_mean_expectancy: f64,
    pub adaptive_enabled: bool,
    pub study: Value,
}
fn default_mean() -> f64 {
    0.15
}

pub fn registered(id: &str) -> bool {
    numeric_parameters(id).is_some()
}

pub(crate) fn research_control_algorithm(id: &str) -> bool {
    crate::controls::continuous_adapter(id).is_some() || crate::optimization::triangle_direction(id).is_some()
}

// HTTP research admission is separate from the legacy numeric optimizer registry.
fn normalize_config_with_runtime(
    config: ContinuousConfig,
    algorithm: &str,
    runtime: &ContinuousRuntimeConfig,
) -> Result<ContinuousConfig, String> {
    match crate::controls::continuous_adapter(algorithm) {
        Some(crate::controls::ContinuousAdapter::Resistance) => {
            runtime::resistance_admission::normalize(config, runtime, &runtime::resistance_resources(runtime))
                .map_err(|error| error.message)
        }
        Some(crate::controls::ContinuousAdapter::Legacy) => normalize_config(config, algorithm, &runtime.optimizer),
        None if crate::optimization::triangle_direction(algorithm).is_some() => normalize_config(config, algorithm, &runtime.optimizer),
        None => Err("unknown_algorithm".into()),
    }
}

pub fn normalize_config(
    mut config: ContinuousConfig,
    algorithm: &str,
    limits: &OptimizationConfig,
) -> Result<ContinuousConfig, String> {
    let (spec, _) = study_at(&mut config, algorithm, limits, chrono::Utc::now().timestamp(), None)?;
    config.study = serde_json::to_value(spec).map_err(|e| e.to_string())?;
    for field in ["fromUnix", "toUnix", "minSetupsPerDay", "setupMaturity"] {
        config.study.as_object_mut().unwrap().remove(field);
    }
    Ok(config)
}

/// Validate the scheduler's frozen coordinates without admitting a runtime adapter.
pub(crate) fn directional_study_request(
    job: &db::scheduler::ChainJob,
    limits: &OptimizationConfig,
) -> Result<(StudyRequest, ContinuousContext), String> {
    if crate::optimization::triangle_direction(&job.algorithm_id).is_none()
        || job.generation_id <= 0 || job.study_id <= 0 || job.slot_id <= 0 || job.config_revision <= 0
        || job.lease.token <= 0 || job.lease.owner_id.is_empty() || job.lease.worker.is_empty()
    {
        return Err("invalid directional continuous job identity".into());
    }
    let mut config = serde_json::from_value(job.config.clone()).map_err(|e| e.to_string())?;
    let (spec, context) = study_at(&mut config, &job.algorithm_id, limits, job.execution_started_at.timestamp(), Some(&job.spec))?;
    let deadline = job.execution_started_at.checked_add_signed(chrono::Duration::seconds(spec.max_seconds as i64));
    if job.observation_cutoff != context.observation_cutoff || deadline.is_none() || deadline != job.research_deadline {
        return Err("continuous cutoff or deadline differs from execution start".into());
    }
    Ok((spec, context))
}

fn study_at(
    config: &mut ContinuousConfig,
    algorithm: &str,
    limits: &OptimizationConfig,
    to: i64,
    materialized: Option<&Value>,
) -> Result<(StudyRequest, ContinuousContext), String> {
    let seconds = config.lookback_days * 86400.0;
    if !config.lookback_days.is_finite()
        || seconds < 60.0
        || seconds > 3660.0 * 86400.0
        || seconds.fract() != 0.0
        || !config.min_mean_expectancy.is_finite()
        || config.min_setups_per_day.is_empty()
        || config.min_setups_per_day.len() > 64
    {
        return Err("invalid continuous window, gate or threshold count".into());
    }
    for (index, value) in config.min_setups_per_day.iter().enumerate() {
        if !value.is_finite() || *value < 0.0 || config.min_setups_per_day[..index].contains(value)
        {
            return Err("frequency thresholds must be unique finite nonnegative numbers".into());
        }
    }
    let object = config
        .study
        .as_object_mut()
        .ok_or("study must be an object")?;
    for field in ["fromUnix", "toUnix", "minSetupsPerDay", "setupMaturity"] {
        if object.contains_key(field) {
            return Err(format!("{field} is owned by continuous execution"));
        }
    }
    object.insert("fromUnix".into(), json!(to - seconds as i64));
    object.insert("toUnix".into(), json!(to));
    if let Some(saved) = materialized {
        if !saved["minSetupsPerDay"].as_f64().is_some_and(|value| config.min_setups_per_day.contains(&value))
            || saved["setupMaturity"].as_f64() != Some(0.0)
        {
            return Err("invalid continuous slot frequency or maturity".into());
        }
        for field in ["minSetupsPerDay", "setupMaturity"] {
            object.insert(field.into(), saved[field].clone());
        }
        if saved != &config.study {
            return Err("materialized continuous study differs from configuration or execution window".into());
        }
    } else {
        object.insert("minSetupsPerDay".into(), json!(config.min_setups_per_day[0]));
        object.insert("setupMaturity".into(), json!(0));
    }
    let mut spec: StudyRequest = serde_json::from_value(config.study.take()).map_err(|e| e.to_string())?;
    let directional = crate::optimization::triangle_direction(algorithm).is_some();
    if spec.algorithm_id != algorithm || (!directional && !registered(algorithm)) {
        return Err("algorithmId differs from process identity".into());
    }
    if spec.instruments.len() > limits.max_instruments
        || spec
            .algorithm_search
            .values()
            .chain(spec.analytics_search.values())
            .map(Vec::len)
            .sum::<usize>()
            > limits.max_domain_values
    {
        return Err("continuous instrument/domain resource limit exceeded".into());
    }
    let context = ContinuousContext { observation_cutoff: to.div_euclid(60) * 60 };
    if directional {
        setups_optimizer::normalize_continuous_triangles(&mut spec, context)
    } else {
        setups_optimizer::validate_continuous_request(&spec, context)
    }
    .map_err(|e| e.to_string())?;
    Ok((spec, context))
}

fn response(status: StatusCode, body: Value) -> Response {
    (status, [("cache-control", "no-store")], Json(body)).into_response()
}
fn failure(operation: &str, error: impl std::fmt::Display) -> Response {
    eprintln!("continuous {operation} failed: {error}");
    response(
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({"error":"internal_error"}),
    )
}
fn unconfigured(algorithm: &str) -> Value {
    json!({"algorithmId":algorithm,"status":"stopped","desiredRunning":false,"pauseRequested":false,"pauseState":null,"configRevision":0,"config":null,"activeStudyId":null,"phase":null,"error":null,"slots":[]})
}
async fn current_response(
    state: &ContinuousState,
    algorithm: &str,
    status: StatusCode,
) -> Response {
    match db::get(&state.pool, ADMIN_OWNER, algorithm).await {
        Ok(Some(p)) => response(status, json!(p)),
        Ok(None) => response(status, unconfigured(algorithm)),
        Err(e) => failure("get", e),
    }
}

pub fn continuous_router(state: Arc<ContinuousState>) -> Router {
    let cap = state.config.optimizer.max_request_bytes;
    Router::new()
        .route("/v1/continuous-studies", get(list))
        .route("/v1/continuous-studies/cleanup", get(cleanup_preview).post(cleanup_history))
        .route("/v1/continuous-studies/maintenance",get(maintenance_status))
        .route("/v1/continuous-studies/maintenance/drain",post(maintenance_drain))
        .route("/v1/continuous-studies/maintenance/resume",post(maintenance_resume))
        .route(
            "/v1/continuous-studies/{algorithm}",
            get(detail).put(configure),
        )
        .route("/v1/continuous-studies/{algorithm}/start", post(start))
        .route("/v1/continuous-studies/{algorithm}/pause", post(pause))
        .route("/v1/continuous-studies/{algorithm}/stop", post(stop))
        .route("/v1/continuous-studies/{algorithm}/recovery/retry",post(retry_recovery))
        .route("/v1/continuous-studies/{algorithm}/slots/{slot}/live-readmission",post(live_readmission))
        .route("/v1/adaptive-profiles",get(profiles))
        .route("/v1/profiles",get(profiles_summary))
        .route("/v1/adaptive-profiles/manual",post(manual_profile_create))
        .route("/v1/adaptive-profiles/{profile}",get(profile_detail))
        .route("/v1/adaptive-profiles/{profile}",delete(manual_profile_delete))
        .route("/v1/adaptive-profiles/{profile}/stop",post(profile_stop))
        .route("/v1/adaptive-profiles/{profile}/play",post(profile_play))
        .route("/v1/adaptive-live/{algorithm}/permission",get(live_permission).put(save_live_permission))
        .layer(DefaultBodyLimit::max(cap))
        .with_state(state)
}

#[derive(Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct ProfilesQuery {algorithm_id:Option<String>,offset:Option<i64>,limit:Option<i64>}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LivePermissionRequest {enabled:bool}

#[derive(Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct ManualProfileRequest {study_id:i64}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SummaryQuery {offset:Option<i64>,limit:Option<i64>,active:Option<bool>}

async fn profiles_summary(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,query:Result<Query<SummaryQuery>,QueryRejection>)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,false) {return error;}
    let Ok(Query(query))=query else {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_query"}));};
    let offset=query.offset.unwrap_or(0);
    let limit=query.limit.unwrap_or(50);
    if offset<0 || !(1..=100).contains(&limit) {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_query"}));}
    let (adaptive,fixed,total)=match db::profiles::summary_page(&state.pool,ADMIN_OWNER,offset,limit,query.active.unwrap_or(false)).await {
        Ok(value)=>value,Err(error)=>return failure("profile summary",error),
    };
    let mut profiles:Vec<Value>=Vec::new();
    for item in adaptive {
            let kind=match item.get("kind").and_then(Value::as_str) {Some("manual")=>"manual",_=>"adaptive"};
            profiles.push(json!({
                "id":format!("{kind}-{}",item["id"]),
                "kind":kind,
                "profileId":item["id"],
                "algorithmId":item["algorithmId"],
                "source":item["source"],
                "pendingStudyId":item["pendingStudyId"],
                "minSetupsPerDay":item["minSetupsPerDay"],
                "direction":item["direction"],
                "selectedCell":item["selectedCell"],
                "meanExpectancy":item["meanExpectancy"],
                "desiredRunning":item["desiredRunning"],
                "status":item["status"],
                "activeStatus":item["activeStatus"],
                "pendingStatus":item["pendingStatus"],
                "pendingError":item["pendingError"],
                "pendingGenerationId":item["pendingGenerationId"],
                "activeGenerationId":item["activeGenerationId"],
                "blockingReason":item["blockingReason"],
                "liveReadinessSummary":item["liveReadinessSummary"],
                "updatedAt":item["updatedAt"],
            }));
    }
    for item in fixed {
            profiles.push(json!({
                "id":format!("fixed-{}",item["id"]),
                "kind":"fixed",
                "profileId":item["id"],
                "algorithmId":item["algorithmId"],
                "label":item["label"],
                "algorithmVersion":item["algorithmVersion"],
                "fixedAnalytics":item["fixedAnalytics"],
                "enabled":item["enabled"],
                "status":item["status"],
                "updatedAt":item["updatedAt"],
            }));
    }
    response(StatusCode::OK,json!({"profiles":profiles,"total":total,"offset":offset,"limit":limit}))
}

async fn manual_profile_create(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,body:String)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    let Ok(request)=serde_json::from_str::<ManualProfileRequest>(&body) else {
        return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_manual_profile_request"}));
    };
    if request.study_id<=0 {
        return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_study_id"}));
    }
    match db::manual_profiles::create(&state.pool,ADMIN_OWNER,request.study_id).await {
        Ok(db::manual_profiles::ManualProfileOutcome::Created(value))=>response(StatusCode::CREATED,value),
        Ok(db::manual_profiles::ManualProfileOutcome::NotFound)=>response(StatusCode::NOT_FOUND,json!({"error":"study_not_found"})),
        Ok(db::manual_profiles::ManualProfileOutcome::Invalid(code))=>response(StatusCode::UNPROCESSABLE_ENTITY,json!({"error":code})),
        Ok(db::manual_profiles::ManualProfileOutcome::Conflict(code))=>response(StatusCode::CONFLICT,json!({"error":code})),
        Ok(db::manual_profiles::ManualProfileOutcome::Limited{resource,limit})=>response(StatusCode::TOO_MANY_REQUESTS,json!({"error":resource,"resource":resource,"limit":limit})),
        Err(error)=>failure("manual profile create",error),
    }
}

async fn manual_profile_delete(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path(id):Path<i64>)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    match db::manual_profiles::delete(&state.pool,ADMIN_OWNER,id).await {
        Ok(db::profiles::CommandOutcome::Applied(value))=>response(StatusCode::OK,value),
        Ok(db::profiles::CommandOutcome::NotFound)=>response(StatusCode::NOT_FOUND,json!({"error":"profile_not_found"})),
        Ok(db::profiles::CommandOutcome::Conflict(code))=>response(StatusCode::CONFLICT,json!({"error":code})),
        Ok(db::profiles::CommandOutcome::Limited{resource,limit})=>response(StatusCode::TOO_MANY_REQUESTS,json!({"error":resource,"resource":resource,"limit":limit})),
        Err(error)=>failure("manual profile delete",error),
    }
}
async fn live_permission(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path(id):Path<String>)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,false) {return error;}
    if !research_control_algorithm(&id) {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_algorithm_id"}));}
    match db::profiles::permission(&state.pool,ADMIN_OWNER,&id).await {
        Ok(enabled)=>response(StatusCode::OK,json!({"algorithmId":id,"enabled":enabled})),Err(error)=>failure("live permission",error),
    }
}
async fn save_live_permission(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path(id):Path<String>,body:String)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    if !research_control_algorithm(&id) {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_algorithm_id"}));}
    let Ok(request)=serde_json::from_str::<LivePermissionRequest>(&body) else {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_live_permission"}));};
    match db::profiles::set_permission(&state.pool,ADMIN_OWNER,&id,request.enabled).await {
        Ok(db::profiles::PermissionOutcome::Saved)=>response(StatusCode::OK,json!({"algorithmId":id,"enabled":request.enabled})),
        Ok(db::profiles::PermissionOutcome::Conflict(code))=>response(StatusCode::CONFLICT,json!({"error":code})),
        Err(error)=>failure("live permission",error),
    }
}
async fn profiles(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,query:Result<Query<ProfilesQuery>,QueryRejection>)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,false) {return error;}
    let Ok(Query(query))=query else {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_query"}));};
    let offset=query.offset.unwrap_or(0);let limit=query.limit.unwrap_or(50);
    if offset<0 || !(1..=100).contains(&limit) || query.algorithm_id.as_deref().is_some_and(|a|!research_control_algorithm(a)) {
        return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_query"}));
    }
    match db::profiles::list(&state.pool,ADMIN_OWNER,query.algorithm_id.as_deref(),offset,limit).await {
        Ok(value)=>response(StatusCode::OK,value),Err(error)=>failure("profile list",error),
    }
}
async fn profile_detail(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path(id):Path<i64>)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,false) {return error;}
    match db::profiles::detail(&state.pool,ADMIN_OWNER,id).await {
        Ok(Some(value))=>response(StatusCode::OK,value),Ok(None)=>response(StatusCode::NOT_FOUND,json!({"error":"profile_not_found"})),
        Err(error)=>failure("profile detail",error),
    }
}
async fn profile_change(state:Arc<ContinuousState>,headers:HeaderMap,id:i64,body:String,play:bool)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    let request=match serde_json::from_str::<db::profiles::ProfileCommand>(&body) {
        Ok(request) if id>0 && request.validate().is_ok()=>request,
        _=>return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_profile_command"})),
    };
    match db::profiles::command(&state.pool,ADMIN_OWNER,id,play,&request).await {
        Ok(db::profiles::CommandOutcome::Applied(value))=>response(StatusCode::OK,value),
        Ok(db::profiles::CommandOutcome::NotFound)=>response(StatusCode::NOT_FOUND,json!({"error":"profile_not_found"})),
        Ok(db::profiles::CommandOutcome::Conflict(code))=>response(StatusCode::CONFLICT,json!({"error":code})),
        Ok(db::profiles::CommandOutcome::Limited{resource,limit})=>response(StatusCode::TOO_MANY_REQUESTS,json!({"error":resource,"resource":resource,"limit":limit})),
        Err(error)=>failure("profile command",error),
    }
}
async fn profile_stop(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path(id):Path<i64>,body:String)->Response {
    profile_change(state,headers,id,body,false).await
}
async fn profile_play(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path(id):Path<i64>,body:String)->Response {
    profile_change(state,headers,id,body,true).await
}
async fn retry_recovery(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path(id):Path<String>)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    if !research_control_algorithm(&id) {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_algorithm_id"}));}
    match db::retry_recovery(&state.pool,ADMIN_OWNER,&id).await {
        Ok(true)=>{state.notify.notify_waiters();current_response(&state,&id,StatusCode::ACCEPTED).await},
        Ok(false)=>response(StatusCode::CONFLICT,json!({"error":"research_recovery_not_eligible"})),
        Err(error)=>failure("research recovery",error),
    }
}

/// Optional deployment overrides. Per-owner limits remain an externally owned
/// DB configuration, never supplied by browser profile/research commands.
pub async fn configure_profile_limits_from_env(pool:&sqlx::PgPool)->Result<(),String> {
    let total=std::env::var("ADAPTIVE_PROFILE_TOTAL_LIMIT").ok();
    let running=std::env::var("ADAPTIVE_PROFILE_RUNNING_LIMIT").ok();
    if total.is_none() && running.is_none() {return Ok(());}
    let base=setups_db::settings_get(pool,"adaptiveProfileLimits").await.map_err(|e|e.to_string())?.ok_or("missing adaptive profile limits")?;
    let mut limits:db::profiles::ProfileLimits=serde_json::from_value(base).map_err(|e|e.to_string())?;
    for (value,target,name) in [(total,&mut limits.total_profiles,"ADAPTIVE_PROFILE_TOTAL_LIMIT"),(running,&mut limits.running_profiles,"ADAPTIVE_PROFILE_RUNNING_LIMIT")] {
        if let Some(value)=value {*target=value.parse().map_err(|_|format!("{name} must be a positive integer"))?;}
    }
    db::profiles::configure_default_limits(pool,limits).await.map_err(|e|e.to_string())
}

async fn live_readmission(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,Path((algorithm,slot)):Path<(String,String)>,body:String)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    let Ok(slot)=slot.parse::<i64>() else {return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_live_readmission"}));};
    let numeric = algorithm_registration(&algorithm)
        .is_some_and(|entry| matches!(entry.adaptive, AdaptiveLivePath::Numeric));
    let parsed=serde_json::from_str::<db::readmission::LiveReadmissionRequest>(&body);
    let request=match parsed {
        Ok(request) if numeric && slot>0 && request.validate().is_ok()=>request,
        _=>return response(StatusCode::BAD_REQUEST,json!({"error":"invalid_live_readmission"})),
    };
    match db::readmission::grant(&state.pool,ADMIN_OWNER,&algorithm,slot,&request).await {
        Ok(db::readmission::LiveReadmissionOutcome::Granted(receipt))=>response(StatusCode::OK,json!(receipt)),
        Ok(db::readmission::LiveReadmissionOutcome::NotFound)=>response(StatusCode::NOT_FOUND,json!({"error":"live_readmission_not_found"})),
        Ok(db::readmission::LiveReadmissionOutcome::Conflict(code))=>response(StatusCode::CONFLICT,json!({"error":code})),
        Err(error)=>failure("live readmission",error),
    }
}

async fn maintenance_status(State(state):State<Arc<ContinuousState>>,headers:HeaderMap)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,false) {return error;}
    match db::maintenance::status(&state.pool,ADMIN_OWNER).await {
        Ok(status)=>response(StatusCode::OK,json!(status)),Err(error)=>failure("maintenance status",error),
    }
}
async fn maintenance_change(state:Arc<ContinuousState>,headers:HeaderMap,paused:bool)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    match db::maintenance::set_paused(&state.pool,ADMIN_OWNER,paused).await {
        Ok(status)=>{state.notify.notify_waiters();response(StatusCode::OK,json!(status))},Err(error)=>failure("maintenance change",error),
    }
}
async fn maintenance_drain(State(state):State<Arc<ContinuousState>>,headers:HeaderMap)->Response {maintenance_change(state,headers,true).await}
async fn maintenance_resume(State(state):State<Arc<ContinuousState>>,headers:HeaderMap)->Response {maintenance_change(state,headers,false).await}

async fn cleanup_preview(State(state): State<Arc<ContinuousState>>, headers: HeaderMap) -> Response {
    if let Err(error)=guard_auth(&state.auth,&headers,false) {return error;}
    match db::cleanup::preview(&state.pool,ADMIN_OWNER).await {
        Ok(preview)=>response(StatusCode::OK,json!(preview)),
        Err(error)=>failure("cleanup preview",error),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CleanupRequest {confirm:bool,fingerprint:String}

async fn cleanup_history(State(state):State<Arc<ContinuousState>>,headers:HeaderMap,body:String)->Response {
    if let Err(error)=guard_auth(&state.auth,&headers,true) {return error;}
    let request=match serde_json::from_str::<CleanupRequest>(&body) {
        Ok(request) if request.confirm && request.fingerprint.len()==32 && request.fingerprint.bytes().all(|b|b.is_ascii_hexdigit())=>request,
        _=>return response(StatusCode::BAD_REQUEST,json!({"error":"continuous_cleanup_confirmation_required"})),
    };
    match db::cleanup::purge(&state.pool,ADMIN_OWNER,&request.fingerprint).await {
        Ok(db::cleanup::Outcome::Deleted(result))=>response(StatusCode::OK,json!(result)),
        Ok(db::cleanup::Outcome::Blocked(preview))=>response(StatusCode::CONFLICT,json!({"error":"continuous_cleanup_blocked","message":"Stop and drain all continuous processes and deliveries before cleanup","preview":preview})),
        Ok(db::cleanup::Outcome::Stale(preview))=>response(StatusCode::CONFLICT,json!({"error":"continuous_cleanup_preview_stale","preview":preview})),
        Err(error)=>failure("cleanup",error),
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListQuery {
    algorithm_id: Option<String>,
}
async fn list(
    State(state): State<Arc<ContinuousState>>,
    headers: HeaderMap,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, false) {
        return e;
    }
    let Ok(Query(query)) = query else {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_query"}));
    };
    if query
        .algorithm_id
        .as_deref()
        .is_some_and(|id| !research_control_algorithm(id))
    {
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":"unknown_algorithm"}),
        );
    }
    match db::list(&state.pool, ADMIN_OWNER, query.algorithm_id.as_deref()).await {
        Ok(processes) => match db::maintenance::status(&state.pool,ADMIN_OWNER).await {
            Ok(maintenance)=>response(StatusCode::OK,json!({"processes":processes,"maintenance":maintenance})),
            Err(error)=>failure("maintenance list",error),
        },
        Err(e) => failure("list", e),
    }
}
async fn detail(
    State(state): State<Arc<ContinuousState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, false) {
        return e;
    }
    if !research_control_algorithm(&id) {
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":"unknown_algorithm"}),
        );
    }
    current_response(&state, &id, StatusCode::OK).await
}
async fn configure(
    State(state): State<Arc<ContinuousState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: String,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, true) {
        return e;
    }
    let config = serde_json::from_str::<ContinuousConfig>(&body)
        .map_err(|e| e.to_string())
        .and_then(|c| {
            if !research_control_algorithm(&id) {
                return Err("algorithmId differs from process identity".into());
            }
            normalize_config_with_runtime(c, &id, &state.config)
        });
    let config = match config {
        Ok(c) => c,
        Err(e) => {
            return response(
                StatusCode::BAD_REQUEST,
                json!({"error":"invalid_config","message":e.chars().take(300).collect::<String>()}),
            );
        }
    };
    match db::configure(
        &state.pool,
        ADMIN_OWNER,
        &id,
        &json!(config),
        &config.min_setups_per_day,
    )
    .await
    {
        Ok(true) => current_response(&state, &id, StatusCode::OK).await,
        Ok(false) => response(
            StatusCode::CONFLICT,
            json!({"error":"continuous_process_active","message":"Stop and drain research, or pause maintenance and wait for all owner chains to drain before changing research configuration; adaptive live permission is independent"}),
        ),
        Err(e) => failure("configure", e),
    }
}
async fn start(
    State(state): State<Arc<ContinuousState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, true) {
        return e;
    }
    if !research_control_algorithm(&id) {
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":"unknown_algorithm"}),
        );
    }
    if !state.available.load(Ordering::SeqCst) {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"continuous_runtime_unavailable"}),
        );
    }
    match db::start(&state.pool, ADMIN_OWNER, &id).await {
        Ok(true) => {
            state.notify.notify_waiters();
            current_response(&state, &id, StatusCode::ACCEPTED).await
        }
        Ok(false) => response(
            StatusCode::CONFLICT,
            json!({"error":"configure_required_or_stopping"}),
        ),
        Err(e) => failure("start", e),
    }
}
async fn pause(
    State(state): State<Arc<ContinuousState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(error) = guard_auth(&state.auth, &headers, true) {
        return error;
    }
    if !research_control_algorithm(&id) {
        return response(StatusCode::BAD_REQUEST, json!({"error":"unknown_algorithm"}));
    }
    match db::pause(&state.pool, ADMIN_OWNER, &id).await {
        Ok(true) => {
            state.notify.notify_waiters();
            current_response(&state, &id, StatusCode::ACCEPTED).await
        }
        Ok(false) => response(StatusCode::CONFLICT, json!({"error":"research_pause_not_running"})),
        Err(error) => failure("pause", error),
    }
}
async fn stop(
    State(state): State<Arc<ContinuousState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(e) = guard_auth(&state.auth, &headers, true) {
        return e;
    }
    if !research_control_algorithm(&id) {
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":"unknown_algorithm"}),
        );
    }
    match db::stop(&state.pool, ADMIN_OWNER, &id).await {
        Ok(_) => {
            state.notify.notify_waiters();
            current_response(&state, &id, StatusCode::ACCEPTED).await
        }
        Err(e) => failure("stop", e),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::ContinuousRuntimeConfig;

    fn native_config() -> super::ContinuousConfig {
        serde_json::from_value(serde_json::json!({"lookbackDays":1.5,"minSetupsPerDay":[0,0.6],"minMeanExpectancy":-0.25,"adaptiveEnabled":true,"study":{
            "algorithmId":"resistance_short","algorithmVersion":setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION,
            "algorithmParams":setups_domain::ResistanceShortParams::default(),"algorithmSearch":{"requireDivergence":[false,true]},
            "analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},"analyticsSearch":{},
            "instruments":[{"exchange":"venue","category":"linear","symbol":"TEST"}],"direction":"short","seed":42,"maxTrials":3,"maxSeconds":120
        }})).unwrap()
    }

    #[test]
    fn native_continuous_normalization_selects_typed_mapper_without_registry_activation() {
        let runtime = ContinuousRuntimeConfig::default();
        let original = native_config();
        let expected = super::runtime::resistance_admission::normalize(original.clone(), &runtime, &super::runtime::resistance_resources(&runtime)).unwrap();
        let actual = super::normalize_config_with_runtime(original, "resistance_short", &runtime).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(super::normalize_config_with_runtime(actual.clone(), "resistance_short", &runtime).unwrap(), actual);
        for bytes in [32*1024*1024, 64*1024*1024, 512*1024*1024] {
            let mut configured = runtime.clone(); configured.optimizer.max_working_bytes = bytes;
            let limits = super::runtime::resistance_resources(&configured).limits;
            let detector = limits.study.research.detector;
            assert!(2*(detector.max_working_bytes + detector.max_output_bytes) <= limits.max_working_bytes);
            let original_bytes = setups_optimizer::RESISTANCE_CONTINUOUS_ORIGINAL_MAX_BYTES.min(limits.max_working_bytes / 8);
            assert!(2*(detector.max_working_bytes + detector.max_output_bytes) + original_bytes <= limits.max_working_bytes);
            assert!(2*original_bytes + detector.max_output_bytes <= limits.max_working_bytes);
            assert!(8*limits.max_replay_bytes + 2*detector.max_output_bytes <= limits.max_working_bytes);
            assert!(2*limits.max_analysis_bytes + detector.max_output_bytes <= limits.max_working_bytes);
            assert!(limits.max_working_bytes <= bytes);
            super::normalize_config_with_runtime(native_config(), "resistance_short", &configured).unwrap();
        }
        assert_eq!(actual.study["algorithmSearch"]["requireDivergence"], serde_json::json!([false,true]));
        for field in ["fromUnix","toUnix","minSetupsPerDay","setupMaturity","bootstrap","failurePolicy","limits","archiveRoot"] {
            assert!(actual.study.get(field).is_none(), "{field} stays server-owned");
        }
        assert!(super::research_control_algorithm("resistance_short"));
        assert!(super::research_control_algorithm(setups_domain::SPIKE_ALGORITHM_ID));
        assert!(super::research_control_algorithm(setups_domain::SPIKE_DROP_ALGORITHM_ID));
        assert!(!super::research_control_algorithm("missing"));
        assert!(!super::registered("resistance_short"));
        assert!(!super::registered("missing"));
        assert!(setups_optimizer::default_parameter_descriptors("resistance_short").is_err());
        assert!(super::normalize_config(native_config(), "resistance_short", &runtime.optimizer).is_err());
        assert!(super::normalize_config(native_config(), "price_volume_spike", &runtime.optimizer).is_err());
        let mut invalid_runtime = runtime.clone(); invalid_runtime.max_runtime_bytes = 0;
        assert_eq!(super::normalize_config_with_runtime(native_config(), "resistance_short", &invalid_runtime).unwrap_err(), "invalid trusted native continuous resources");
        for field in ["fromUnix","setupMaturity","bootstrap","failurePolicy","limits","archiveRoot"] {
            let mut config = native_config(); config.study[field] = serde_json::json!(0);
            assert!(super::normalize_config_with_runtime(config, "resistance_short", &runtime).is_err(), "{field}");
        }
    }

    fn test_router() -> axum::Router {
        router_with_pool(sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://invalid:invalid@127.0.0.1:1/never_connect_test").unwrap())
    }

    pub(crate) fn router_with_pool(pool: sqlx::PgPool) -> axum::Router {
        let state = std::sync::Arc::new(super::ContinuousState {
            pool,
            auth:std::sync::Arc::new(crate::auth::SessionAuth::new(&["fixture-key".into()])),config:ContinuousRuntimeConfig::default(),
            notify:std::sync::Arc::new(tokio::sync::Notify::new()),available:std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
        });
        super::continuous_router(state)
    }

    #[test]
    fn directional_continuous_job_preserves_start_slot_and_saved_recipe() {
        use super::db::scheduler::{ChainJob, OwnerLease};
        use serde_json::json;
        let limits = crate::config::OptimizationConfig::default();
        let start = chrono::DateTime::from_timestamp(1_800_000_037, 123_456_000).unwrap();
        for (id, side, other, own) in [
            ("triangles_bullish", "long", "triangles_bearish", "bullishAscending"),
            ("triangles_bearish", "short", "triangles_bullish", "bearishAscending"),
        ] {
            let mut config = native_config();
            config.lookback_days = 87_750.0 / 86_400.0;
            config.study["algorithmId"] = json!(id);
            config.study["algorithmVersion"] = json!("1");
            config.study["direction"] = json!(side);
            config.study["algorithmParams"] = json!({(own):true,"timeframes":["2m","1m"],"signalMode":"retest"});
            config.study["algorithmSearch"] = json!({(own):[true,false]});
            config.study["analyticsSearch"] = json!({"timeShiftMinutes":[0,1]});
            let config = super::normalize_config(config, id, &limits).unwrap();
            let mut spec = config.study.clone();
            spec["fromUnix"] = json!(1_799_912_287);
            spec["toUnix"] = json!(1_800_000_037);
            spec["minSetupsPerDay"] = json!(0.6);
            spec["setupMaturity"] = json!(0);
            let job = ChainJob {
                lease: OwnerLease { owner_id: "owner".into(), worker: "worker".into(), token: 1 },
                algorithm_id: id.into(), generation_id: 2, slot_id: 3, study_id: 4, config_revision: 5,
                execution_started_at: start, research_deadline: Some(start + chrono::Duration::seconds(120)),
                observation_cutoff: 1_800_000_000, config: json!(config), spec,
            };
            let request = |job: &ChainJob| super::directional_study_request(job, &limits);
            let (study, context) = request(&job).unwrap();
            assert_eq!((study.from_unix, study.to_unix, context.observation_cutoff), (1_799_912_287, 1_800_000_037, 1_800_000_000));
            assert_eq!((study.min_setups_per_day, study.setup_maturity), (0.6, 0.0));
            let actual = json!(study);
            for (key, value) in config.study.as_object().unwrap() {
                assert_eq!(&actual[key], value, "{id} {key}");
            }
            for (field, value) in [("fromUnix",json!(1_799_912_288)), ("toUnix",json!(1_800_000_000)),
                ("minSetupsPerDay",json!(0.7)), ("minSetupsPerDay",json!(null)), ("setupMaturity",json!(0.1)),
                ("algorithmId",json!(other)), ("algorithmVersion",json!("2")), ("seed",json!(43))] {
                let mut invalid = job.clone();
                invalid.spec[field] = value;
                assert!(request(&invalid).is_err(), "{id} {field}");
            }
            let mut invalid = job.clone();
            invalid.config["study"]["direction"] = json!(if side == "long" { "short" } else { "long" });
            invalid.spec["direction"] = invalid.config["study"]["direction"].clone();
            assert!(request(&invalid).is_err());
            for invalid in [ChainJob { algorithm_id: other.into(), ..job.clone() },
                ChainJob { slot_id: 0, ..job.clone() }, ChainJob { research_deadline: None, ..job.clone() },
                ChainJob { observation_cutoff: job.observation_cutoff - 60, ..job.clone() },
                ChainJob { execution_started_at: start + chrono::Duration::microseconds(1), ..job.clone() }] {
                assert!(request(&invalid).is_err());
            }
        }
    }

    #[tokio::test]
    async fn directional_continuous_config_is_typed_and_controls_require_auth() {
        use serde_json::json;
        use tower::ServiceExt;
        let runtime = ContinuousRuntimeConfig::default();
        let app = test_router();
        for (id, side, opposite, other, own, foreign) in [
            ("triangles_bullish", "long", "short", "triangles_bearish", "bullishAscending", "bearishAscending"),
            ("triangles_bearish", "short", "long", "triangles_bullish", "bearishAscending", "bullishAscending"),
        ] {
            let mut config = native_config();
            config.lookback_days = 87_750.0 / 86_400.0; // Not a whole number of minutes.
            config.study["algorithmId"] = json!(id);
            config.study["algorithmVersion"] = json!("1");
            config.study["direction"] = json!(side);
            config.study["algorithmParams"] = json!({(own):true,"timeframes":["2m","1m"]});
            config.study["algorithmSearch"] = json!({(own):[true,false],"signalMode":["recognition","retest"]});
            let normalize = |c| super::normalize_config(c, id, &runtime.optimizer);
            let normalized = normalize(config.clone()).unwrap();
            assert_eq!(normalize(normalized.clone()).unwrap(), normalized);
            assert_eq!(normalized.study["direction"], side);
            assert_eq!(normalized.study["algorithmId"], id);
            assert_eq!(normalized.study["algorithmSearch"], config.study["algorithmSearch"]);
            let params = &normalized.study["algorithmParams"];
            assert_eq!(params["timeframes"], json!(["2m","1m"]));
            assert_eq!(params["signalMode"], "recognition");
            assert_eq!(params[own], true);
            assert!(params.get(foreign).is_none());
            for field in ["fromUnix", "toUnix", "minSetupsPerDay", "setupMaturity"] {
                assert!(normalized.study.get(field).is_none());
                let mut invalid = config.clone();
                invalid.study[field] = json!(0);
                assert!(normalize(invalid).is_err(), "{id} {field}");
            }
            assert!(super::normalize_config(config.clone(), other, &runtime.optimizer).is_err());
            for (field, value) in [
                ("direction", json!(opposite)), ("algorithmVersion", json!("2")),
                ("algorithmParams", json!({(foreign):true})), ("algorithmSearch", json!({(foreign):[true]})),
                ("algorithmSearch", json!({"direction":[side,opposite]})),
            ] {
                let mut invalid = config.clone();
                invalid.study[field] = value;
                assert!(normalize(invalid).is_err(), "{id} {field}");
            }
            assert!(!super::registered(id));
            assert!(super::research_control_algorithm(id));
            assert_eq!(super::normalize_config_with_runtime(config.clone(), id, &runtime).unwrap(), normalized);
            for command in ["start", "pause", "stop", "recovery/retry"] {
                let request = axum::http::Request::post(format!("/v1/continuous-studies/{id}/{command}"))
                    .body(axum::body::Body::empty()).unwrap();
                let result = app.clone().oneshot(request).await.unwrap();
                assert_eq!(result.status(), axum::http::StatusCode::UNAUTHORIZED);
            }
        }
    }

    #[tokio::test]
    #[ignore = "isolated PG16 TEST_DATABASE_URL"]
    async fn directional_continuous_config_http_pg() {
        use serde_json::{Value, json};
        use tower::ServiceExt;
        async fn call(app: &axum::Router, method: &str, path: &str, body: &Value, status: u16) -> Value {
            let request = axum::http::Request::builder().method(method).uri(path)
                .header("x-api-key", "fixture-key").header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string())).unwrap();
            let result = app.clone().oneshot(request).await.unwrap();
            let code = result.status();
            let bytes = axum::body::to_bytes(result.into_body(), 128 * 1024).await.unwrap();
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(code.as_u16(), status, "{method} {path}: {value}");
            value
        }
        super::runtime::persistence_tests::isolated(|pool| async move {
            let app = router_with_pool(pool.clone());
            let mut saved = Vec::new();
            for (id, direction, axis, timeframe) in [
                ("triangles_bullish", "long", "bullishAscending", "1m"),
                ("triangles_bearish", "short", "bearishDescending", "5m"),
            ] {
                let path = format!("/v1/continuous-studies/{id}");
                assert_eq!(call(&app,"GET",&path,&Value::Null,200).await, super::unconfigured(id));
                assert_eq!(call(&app,"POST",&format!("{path}/start"),&Value::Null,409).await["error"],"configure_required_or_stopping");
                let mut config = native_config();
                config.min_setups_per_day = vec![if direction == "long" { 0.3 } else { 0.6 }];
                config.study["algorithmId"] = json!(id);
                config.study["algorithmVersion"] = json!("1");
                config.study["direction"] = json!(direction);
                config.study["algorithmParams"] = json!({"timeframes":[timeframe],(axis):false});
                config.study["algorithmSearch"] = json!({(axis):[true,false]});
                let result = call(&app,"PUT",&path,&json!(config),200).await;
                let mut expected = super::normalize_config(config,id,&ContinuousRuntimeConfig::default().optimizer).unwrap();
                expected.adaptive_enabled = false;
                assert_eq!(result["config"], json!(expected));
                assert_eq!(result["status"], "stopped");
                assert_eq!(result["desiredRunning"], false);
                assert_eq!(result["algorithmId"], id);
                assert_eq!(call(&app,"POST",&format!("{path}/pause"),&Value::Null,409).await["error"],"research_pause_not_running");
                let profiles = call(&app,"GET",&format!("/v1/adaptive-profiles?algorithmId={id}"),&Value::Null,200).await;
                assert_eq!(profiles["profiles"],json!([]));
                let permission=format!("/v1/adaptive-live/{id}/permission");
                {
                    assert_eq!(call(&app,"GET",&permission,&Value::Null,200).await,
                        json!({"algorithmId":id,"enabled":false}));
                    assert_eq!(call(&app,"PUT",&permission,&json!({"enabled":true}),200).await,
                        json!({"algorithmId":id,"enabled":true}));
                    assert_eq!(call(&app,"GET",&permission,&Value::Null,200).await["enabled"],true);
                    assert!(sqlx::query_scalar::<_,bool>("select enabled from adaptive_live_permissions where owner_id='admin' and algorithm_id=$1")
                        .bind(id).fetch_one(&pool).await.unwrap());
                    assert_eq!(call(&app,"PUT",&permission,&json!({"enabled":false}),200).await["enabled"],false);
                    assert_eq!(call(&app,"GET",&permission,&Value::Null,200).await["enabled"],false);
                }
                saved.push((path,result));
            }
            for (index,(path, result)) in saved.iter().enumerate() {
                let other = &saved[1-index].1["config"];
                call(&app,"PUT",path,other,400).await;
                for key in ["direction", "algorithmParams", "algorithmSearch"] {
                    let mut invalid = result["config"].clone();
                    invalid["study"][key] = other["study"][key].clone();
                    assert_eq!(call(&app,"PUT",path,&invalid,400).await["error"],"invalid_config");
                }
            }
            for method in ["GET","PUT"] {
                call(&app,method,"/v1/continuous-studies/triangles",&saved[0].1["config"],400).await;
            }
            for command in ["start","pause","stop"] {
                assert_eq!(call(&app,"POST",&format!("/v1/continuous-studies/triangles/{command}"),&Value::Null,400).await["error"],"unknown_algorithm");
            }
            assert_eq!(call(&app,"POST","/v1/continuous-studies/triangles/recovery/retry",&Value::Null,400).await["error"],"invalid_algorithm_id");
            let list = "/v1/continuous-studies";
            let all = call(&app,"GET",list,&Value::Null,200).await;
            let processes = all["processes"].as_array().unwrap();
            assert_eq!(processes.len(), saved.len());
            for (path,result) in &saved {
                assert_eq!(call(&app,"GET",path,&Value::Null,200).await,*result);
                assert!(processes.contains(result));
                let id = result["algorithmId"].as_str().unwrap();
                let filtered = call(&app,"GET",&format!("{list}?algorithmId={id}"),&Value::Null,200).await;
                assert_eq!(filtered["processes"],json!([result]));
            }
            for id in ["triangles","unknown"] {
                assert_eq!(call(&app,"GET",&format!("/v1/adaptive-profiles?algorithmId={id}"),&Value::Null,400).await["error"],"invalid_query");
                assert_eq!(call(&app,"GET",&format!("{list}?algorithmId={id}"),&Value::Null,400).await["error"],"unknown_algorithm");
            }
            assert_eq!(call(&app,"GET",&format!("{list}?algorithm_id=triangles_bullish"),&Value::Null,400).await["error"],"invalid_query");
            for id in ["price_volume_spike","price_drop_volume_spike","resistance_short"] {
                assert!(super::research_control_algorithm(id));
                assert_eq!(call(&app,"GET",&format!("{list}?algorithmId={id}"),&Value::Null,200).await["processes"],json!([]));
                assert_eq!(call(&app,"GET",&format!("/v1/continuous-studies/{id}"),&Value::Null,200).await,super::unconfigured(id));
            }
            assert!(sqlx::query_scalar::<_,bool>("select (select count(*) from continuous_processes)=2
                and not exists(select from continuous_processes where desired_running or active_generation_id is not null or active_study_id is not null)
                and not exists(select from adaptive_live_permissions where enabled)
                and not exists(select from continuous_generations) and not exists(select from optimization_studies)
                and not exists(select from adaptive_profiles) and not exists(select from replay_runs)
                and not exists(select from live_setups)").fetch_one(&pool).await.unwrap());

            // Flat candles exercise search without a winner.
            use super::db::{recovery, scheduler};
            use axum::{Json, Router, extract::Query, routing::{get, post}};
            use tokio_util::sync::CancellationToken;
            let market = Router::new()
                .route("/v1/instruments", get(|| async { Json(json!({"instruments":[{
                    "id":1,"exchange":"venue","category":"linear","symbol":"TEST","status":"active"}]})) }))
                .route("/v1/candles/tail-batch", post(|Json(body): Json<Value>| async move {
                    let cutoff = body["readGuards"][0]["toUnix"].as_i64().unwrap();
                    Json(json!({"checkedAt":"2026-12-04T00:00:00Z","instruments":[{"instrumentId":1,
                        "status":"known","earliestStoredOpenTimeUnix":cutoff-3600,
                        "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
                }))
                .route("/v1/candles", get(|Query(q): Query<std::collections::HashMap<String,i64>>| async move {
                    assert_eq!(q["fromUnix"], q["toUnix"] - 3600);
                    let rows = (q["fromUnix"]..q["toUnix"]).step_by(60).map(|at| json!({
                        "instrumentId":1,"openTimeUnix":at,"open":"100","high":"101","low":"99",
                        "close":"100","volume":"1","quoteTurnover":"100"})).collect::<Vec<_>>();
                    Json(json!({"candles":rows,"nextCursorUnix":null}))
                }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let verify = async {
                let runtime = ContinuousRuntimeConfig::default();
                let permissions = async || sqlx::query_as::<_,(String,bool)>(
                    "select algorithm_id,enabled from adaptive_live_permissions order by algorithm_id")
                    .fetch_all(&pool).await.unwrap();
                let before = permissions().await;
                let maintenance = "/v1/continuous-studies/maintenance";
                call(&app,"POST",&format!("{maintenance}/drain"),&Value::Null,200).await;
                for (index,(path, result)) in saved.iter().enumerate() {
                    let id = result["algorithmId"].as_str().unwrap();
                    let started = call(&app,"POST",&format!("{path}/start"),&Value::Null,202).await;
                    assert_eq!(started["desiredRunning"],true);
                    assert_eq!(started["pauseRequested"],false);
                    assert_eq!(permissions().await,before);
                    if index == 0 {
                        assert!(scheduler::claim_owner(&pool,"config-fixture").await.unwrap().is_none());
                        call(&app,"POST",&format!("{maintenance}/resume"),&Value::Null,200).await;
                    }
                    let lease = scheduler::claim_owner(&pool,"config-fixture").await.unwrap().unwrap();
                    let job = scheduler::prepare_next(&pool,&lease).await.unwrap().unwrap();
                    if index == 0 {
                        let other = &saved[1].0;
                        let active = call(&app,"GET",path,&Value::Null,200).await;
                        assert_eq!(active["activeStudyId"],job.study_id);
                        call(&app,"POST",&format!("{other}/start"),&Value::Null,202).await;
                        let paused = call(&app,"POST",&format!("{other}/pause"),&Value::Null,202).await;
                        assert_eq!(paused["desiredRunning"],true);
                        assert_eq!(paused["pauseRequested"],true);
                        assert_eq!(call(&app,"GET",path,&Value::Null,200).await,active);
                        assert_eq!(permissions().await,before);
                    }
                    assert_eq!(job.algorithm_id, id);
                    assert_eq!(job.config, result["config"]);
                    assert_eq!(job.config_revision, result["configRevision"].as_i64().unwrap());
                    assert_eq!(job.slot_id, result["slots"][0]["id"].as_i64().unwrap());
                    let (spec, context) = super::directional_study_request(&job,&runtime.optimizer).unwrap();
                    let actual = json!(spec);
                    for (key,value) in result["config"]["study"].as_object().unwrap() {
                        assert_eq!(&actual[key], value, "{id} {key}");
                    }
                    assert_eq!(actual["minSetupsPerDay"], result["config"]["minSetupsPerDay"][0]);
                    let start = job.execution_started_at;
                    let to = start.timestamp();
                    assert_eq!((spec.from_unix,spec.to_unix,context.observation_cutoff), (to-129600,to,to.div_euclid(60)*60));
                    assert_eq!(job.research_deadline, Some(start + chrono::Duration::seconds(120)));
                    // A geometry edit belongs to the next generation, even across recovery.
                    let mut geometry = result["config"].clone();
                    geometry["study"]["algorithmVersion"] = json!("2");
                    geometry["study"]["algorithmParams"] = setups_domain::parameter_metadata::algorithm_description(id,"2").unwrap().defaults();
                    geometry["study"]["algorithmParams"]["minQuality"] = json!(65 + index);
                    geometry["study"]["algorithmSearch"] = json!({"minQuality":[60,70],"useWicks":[true,false]});
                    let pending = call(&app,"PUT",path,&geometry,200).await;
                    assert_eq!(pending["config"],result["config"]);
                    assert_eq!(pending["configRevision"],result["configRevision"]);
                    assert_eq!(pending["activeStudyId"],job.study_id);
                    assert_eq!(pending["pendingConfig"],geometry);
                    for version in ["1","3"] {
                        let mut invalid = geometry.clone();
                        invalid["study"]["algorithmVersion"] = json!(version);
                        assert_eq!(call(&app,"PUT",path,&invalid,400).await["error"],"invalid_config");
                    }
                    assert_eq!(call(&app,"GET",path,&Value::Null,200).await["pendingConfig"],geometry);
                    let retry = format!("{path}/recovery/retry");
                    let peer = &saved[1-index].0;
                    let prior = call(&app,"GET",peer,&Value::Null,200).await;
                    assert_eq!(call(&app,"POST",&retry,&Value::Null,409).await["error"],"research_recovery_not_eligible");
                    // Set up the third admitted attempt; exhaustion itself goes through the real failure handler.
                    sqlx::query("update continuous_processes set retry_count=3 where active_generation_id=$1")
                        .bind(job.generation_id).execute(&pool).await.unwrap();
                    let failure = json!({"code":"persistence_unconfirmed"});
                    assert!(recovery::defer(&pool,&job,&failure).await.unwrap());
                    assert_eq!(call(&app,"GET",path,&Value::Null,200).await["error"]["code"],"durable_resume_retry_exhausted");
                    let count = async || sqlx::query_scalar::<_,i32>("select retry_count from continuous_processes where active_generation_id=$1")
                        .bind(job.generation_id).fetch_one(&pool).await.unwrap();
                    let accepted = call(&app,"POST",&retry,&Value::Null,202).await;
                    assert_eq!(accepted["activeStudyId"],job.study_id);
                    assert_eq!(count().await,3);
                    assert_eq!(call(&app,"POST",&retry,&Value::Null,409).await["error"],"research_recovery_not_eligible");
                    assert!(!recovery::defer(&pool,&job,&failure).await.unwrap());
                    scheduler::release(&pool,&lease).await.unwrap();
                    let lease = scheduler::claim_owner(&pool,"config-retry").await.unwrap().unwrap();
                    assert!(lease.token > job.lease.token);
                    scheduler::recover_owner(&pool,&lease).await.unwrap();
                    let same = recovery::active_job(&pool,&lease).await.unwrap().unwrap();
                    assert_eq!(count().await,3);
                    assert_eq!((same.generation_id,same.study_id,same.execution_started_at,same.observation_cutoff,same.research_deadline),
                               (job.generation_id,job.study_id,job.execution_started_at,job.observation_cutoff,job.research_deadline));
                    assert_eq!(same.spec,job.spec);
                    assert_eq!(same.config,job.config);
                    assert_eq!(call(&app,"GET",peer,&Value::Null,200).await,prior);
                    let job = same;
                    super::runtime::run_chain_fixture(&pool,&job,&url,&runtime,&CancellationToken::new(),
                        &CancellationToken::new(),start).await.unwrap();
                    assert!(sqlx::query_scalar::<_,bool>("select exists(select from continuous_generations g
                        join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id
                        where g.id=$1 and s.id=$2 and g.slot_id=$3 and s.continuous_slot_id=g.slot_id
                        and g.algorithm_id=$4 and s.algorithm_id=g.algorithm_id and g.spec=$5 and s.spec=g.spec
                        and g.status='completed' and s.status='completed' and g.result->>'reason'='no_winner'
                        and (s.result->>'detectorPasses')::int>0)")
                        .bind(job.generation_id).bind(job.study_id).bind(job.slot_id).bind(id).bind(&job.spec)
                        .fetch_one(&pool).await.unwrap(), "{id}");
                    let applied = call(&app,"GET",path,&Value::Null,200).await;
                    assert_eq!(applied["config"],geometry);
                    assert_eq!(applied["configRevision"],job.config_revision+1);
                    assert!(applied["pendingConfig"].is_null());
                    let previous = async || sqlx::query_scalar::<_,Value>("select jsonb_build_array(g.spec,g.result,s.spec,s.result)
                        from continuous_generations g join optimization_studies s on s.id=g.study_id
                        where g.id=$1 and s.id=$2 and g.status='completed' and s.status='completed'")
                        .bind(job.generation_id).bind(job.study_id).fetch_one(&pool).await.unwrap();
                    let frozen = previous().await;
                    assert_eq!(frozen[0]["algorithmVersion"],"1");
                    // Respect the scheduler's one-second gap without restarting the process.
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    let next = scheduler::prepare_next(&pool,&lease).await.unwrap().unwrap();
                    assert_ne!(next.generation_id,job.generation_id);
                    assert_ne!(next.study_id,job.study_id);
                    assert_eq!(next.algorithm_id,id);
                    assert_eq!(next.config_revision,job.config_revision+1);
                    assert_eq!(next.config,geometry);
                    for (key,value) in geometry["study"].as_object().unwrap() {
                        assert_eq!(&next.spec[key],value,"{id} v2 {key}");
                    }
                    super::runtime::run_chain_fixture(&pool,&next,&url,&runtime,&CancellationToken::new(),
                        &CancellationToken::new(),next.execution_started_at).await.unwrap();
                    assert!(sqlx::query_scalar::<_,bool>("select exists(select from continuous_generations g
                        join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id
                        where g.id=$1 and s.id=$2 and g.spec=$3 and s.spec=g.spec
                        and g.status='completed' and s.status='completed' and g.result->>'reason'='no_winner'
                        and (s.result->>'detectorPasses')::int>0)")
                        .bind(next.generation_id).bind(next.study_id).bind(&next.spec).fetch_one(&pool).await.unwrap(),"{id} v2");
                    assert_eq!(previous().await,frozen);
                    let stopped = call(&app,"POST",&format!("{path}/stop"),&Value::Null,202).await;
                    assert_eq!(stopped["desiredRunning"],false);
                    scheduler::drain_stops(&pool,&lease).await.unwrap();
                    assert_eq!(call(&app,"GET",path,&Value::Null,200).await["status"],"stopped");
                    if index == 0 {
                        let paused = call(&app,"GET",&saved[1].0,&Value::Null,200).await;
                        assert_eq!(paused["pauseRequested"],true);
                        assert_eq!(paused["desiredRunning"],true);
                        assert!(scheduler::prepare_next(&pool,&lease).await.unwrap().is_none());
                    }
                    scheduler::release(&pool,&lease).await.unwrap();
                }
                assert_eq!(permissions().await,before);
            };
            tokio::select! {
                result = tokio::time::timeout(std::time::Duration::from_secs(30),verify) => result.unwrap(),
                result = axum::serve(listener,market) => panic!("fixture stopped: {result:?}"),
            }
        }).await;
    }

    #[tokio::test]
    async fn native_continuous_auth_and_invalid_config_precede_database() {
        use tower::ServiceExt;
        let app = test_router();
        for authenticated in [false,true] {
            let mut builder = axum::http::Request::builder().method("PUT").uri("/v1/continuous-studies/resistance_short");
            if authenticated {builder = builder.header("x-api-key", "fixture-key");}
            let mut config = native_config();
            config.study["direction"] = serde_json::json!("long");
            let result = app.clone().oneshot(builder.body(axum::body::Body::from(serde_json::to_string(&config).unwrap())).unwrap()).await.unwrap();
            assert_eq!(result.status(), if authenticated {axum::http::StatusCode::BAD_REQUEST} else {axum::http::StatusCode::UNAUTHORIZED});
            if authenticated {
                let bytes = axum::body::to_bytes(result.into_body(), 4096).await.unwrap();
                let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(body["error"], "invalid_config");
            }
        }
        for (method, path) in [("GET","/v1/continuous-studies/resistance_short"),("POST","/v1/continuous-studies/resistance_short/start"),("POST","/v1/continuous-studies/resistance_short/pause"),("POST","/v1/continuous-studies/resistance_short/stop"),("POST","/v1/continuous-studies/resistance_short/recovery/retry")] {
            let result = app.clone().oneshot(axum::http::Request::builder().method(method).uri(path).body(axum::body::Body::empty()).unwrap()).await.unwrap();
            assert_eq!(result.status(), axum::http::StatusCode::UNAUTHORIZED, "{method} {path}");
        }
    }

    #[tokio::test]
    async fn independent_profile_and_permission_routes_authenticate_before_database_access() {
        use std::sync::{Arc,atomic::AtomicBool};
        use tower::ServiceExt;
        let state=Arc::new(super::ContinuousState{pool:sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://invalid:invalid@127.0.0.1:1/never_connect_test").unwrap(),
            auth:Arc::new(crate::auth::SessionAuth::new(&["fixture-key".into()])),config:ContinuousRuntimeConfig::default(),
            notify:Arc::new(tokio::sync::Notify::new()),available:Arc::new(AtomicBool::new(true))});
        let app=super::continuous_router(state);
        for (method,path) in [("GET","/v1/adaptive-profiles"),("GET","/v1/adaptive-profiles/1"),("POST","/v1/adaptive-profiles/1/stop"),("POST","/v1/adaptive-profiles/1/play"),("GET","/v1/adaptive-live/price_volume_spike/permission"),("PUT","/v1/adaptive-live/price_volume_spike/permission"),("POST","/v1/continuous-studies/price_volume_spike/recovery/retry")] {
            let response=app.clone().oneshot(axum::http::Request::builder().method(method).uri(path).body(axum::body::Body::from("{}")).unwrap()).await.unwrap();
            assert_eq!(response.status(),axum::http::StatusCode::UNAUTHORIZED,"{method} {path}");
        }
        let response=app.oneshot(axum::http::Request::builder().method("POST").uri("/v1/adaptive-profiles/1/play").header("x-api-key","fixture-key").body(axum::body::Body::from(r#"{"expectedRevision":1,"expectedGenerationId":2,"requestId":"fixture-000000001","totalProfiles":999}"#)).unwrap()).await.unwrap();
        assert_eq!(response.status(),axum::http::StatusCode::BAD_REQUEST,"browser cannot raise quotas through profile commands");
    }

    #[test]
    fn trend_settings_are_additive_strict_and_preserve_legacy_mean_config() {
        use serde_json::json;
        let legacy = json!({"lookbackDays":30,"minSetupsPerDay":[0],"adaptiveEnabled":false,"study":{
            "algorithmId":"price_volume_spike","algorithmVersion":"1.1.1",
            "algorithmParams":setups_domain::SpikeParams::default(),
            "analyticsParams":setups_optimizer::AnalyticsParams::default(),
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],
            "direction":"short","seed":42
        }});
        let normalize = |value| super::normalize_config(serde_json::from_value(value).unwrap(), "price_volume_spike", &crate::config::OptimizationConfig::default());
        let old = normalize(legacy.clone()).unwrap();
        assert!(old.study.get("trendMode").is_none());
        assert!(old.study.get("trendBendDays").is_none());
        assert!(old.study.get("trendBlendLambda").is_none());
        assert!(old.study.get("minForecastExpectancy").is_none());
        let mut explicit = legacy.clone();
        explicit["study"]["trendMode"] = json!("mean");
        explicit["study"]["trendBendDays"] = json!("linear");
        assert_eq!(normalize(explicit).unwrap(), old);
        for bend in ["7","14","30","linear"] {
            let mut request=legacy.clone();
            request["study"]["trendMode"]=json!("forecast");
            request["study"]["trendBendDays"]=json!(bend);
            let normalized=normalize(request).unwrap();
            assert_eq!(normalized.study["trendMode"],"forecast");
            assert_eq!(normalized.study.get("trendBendDays").and_then(|v|v.as_str()).unwrap_or("linear"),bend);
        }
        for (field,value) in [("trendMode","median"),("trendBendDays","8")] {
            let mut request=legacy.clone();request["study"][field]=json!(value);
            assert!(normalize(request).is_err());
        }
        let mut blend=legacy.clone();blend["study"]["trendMode"]=json!("blend");
        blend["study"]["trendBlendLambda"]=json!(0.6);blend["study"]["minForecastExpectancy"]=json!(0.2);
        let normalized=normalize(blend).unwrap();
        assert_eq!(normalized.study["trendBlendLambda"],0.6);
        assert_eq!(normalized.study["minForecastExpectancy"],0.2);
        for (field,value) in [("trendBlendLambda",0.705),("trendBlendLambda",1.0),("minForecastExpectancy",-0.1),("minForecastExpectancy",100.1)] {
            let mut request=legacy.clone();request["study"][field]=json!(value);assert!(normalize(request).is_err());
        }
    }

    fn config(values: &[(&str, &str)]) -> Result<ContinuousRuntimeConfig, String> {
        ContinuousRuntimeConfig::from_lookup(&mut |key| {
            values
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| (*value).to_owned())
        })
    }

    #[test]
    fn continuous_snapshot_defaults_remain_small_and_independent_of_manual_settings() {
        let defaults = config(&[]).unwrap();
        let manual_override = config(&[("OPTIMIZATION_MAX_SNAPSHOT_BYTES", "8589934592")]).unwrap();
        for settings in [defaults, manual_override] {
            assert_eq!(settings.optimizer.max_snapshot_bytes, 256 * 1024 * 1024);
            assert_eq!(settings.optimizer.max_working_bytes, 64 * 1024 * 1024);
            assert_eq!(settings.optimizer.cpu_threads, 1);
            assert_eq!(settings.optimizer.batch_size, 1);
            assert_eq!(settings.workers, 1);
        }
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn continuous_snapshot_accepts_explicit_eight_gib_without_changing_other_budgets() {
        let settings = config(&[("CONTINUOUS_MAX_SNAPSHOT_BYTES", "8589934592")]).unwrap();
        assert_eq!(settings.optimizer.max_snapshot_bytes, 8_589_934_592);
        assert_eq!(settings.optimizer.max_working_bytes, 64 * 1024 * 1024);
        assert_eq!(settings.optimizer.max_setups_per_candidate, 10_000);
        assert_eq!(settings.optimizer.cpu_threads, 1);
        assert_eq!(settings.optimizer.batch_size, 1);
        assert_eq!(settings.workers, 1);
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn continuous_working_accepts_half_gib_within_enforced_resident_budget() {
        let mut settings = config(&[
            ("CONTINUOUS_MAX_SNAPSHOT_BYTES", "8589934592"),
            ("CONTINUOUS_MAX_WORKING_BYTES", "536870912"),
        ]).unwrap();
        assert_eq!(settings.optimizer.max_working_bytes, 512 * 1024 * 1024);
        assert_eq!(settings.optimizer.max_snapshot_bytes, 8 * 1024 * 1024 * 1024);
        assert_eq!(settings.optimizer.max_setups_per_candidate, 10_000);
        assert_eq!(settings.optimizer.cpu_threads, 1);
        assert_eq!(settings.optimizer.batch_size, 1);
        assert_eq!(settings.max_concurrent_chains, 1);
        let mut resources = crate::resources::RuntimeResources::from_lookup(&mut |_| None).unwrap();
        assert_eq!(resources.background_memory_bytes, 16 * 1024 * 1024 * 1024);
        resources.validate_continuous(&settings).unwrap();
        // A larger local working ceiling does not bypass aggregate admission.
        settings.workers = 2;
        settings.max_concurrent_chains = 2;
        resources.background_cpu_threads = 2;
        resources.continuous_db_connections = 8;
        assert!(resources.validate_continuous(&settings).unwrap_err().contains("resident"));
    }

    #[test]
    fn continuous_snapshot_rejects_invalid_and_above_eight_gib_values() {
        for value in [
            "",
            "0",
            "-1",
            "1.5",
            "NaN",
            "8589934593",
            "18446744073709551616",
        ] {
            let error = config(&[("CONTINUOUS_MAX_SNAPSHOT_BYTES", value)]).unwrap_err();
            assert!(
                error.contains("CONTINUOUS_MAX_SNAPSHOT_BYTES"),
                "{value}: {error}"
            );
        }
        assert_eq!(
            config(&[("CONTINUOUS_MAX_SNAPSHOT_BYTES", "1")])
                .unwrap()
                .optimizer
                .max_snapshot_bytes,
            1
        );
        for (key, value) in [
            ("CONTINUOUS_WORKERS", "5"),
            ("CONTINUOUS_MAX_WORKING_BYTES", "536870913"),
            ("CONTINUOUS_MAX_SETUPS_PER_CANDIDATE", "100001"),
        ] {
            assert!(config(&[(key, value)]).is_err(), "{key}={value}");
        }
    }

    #[test]
    #[cfg(target_pointer_width = "32")]
    fn continuous_snapshot_rejects_eight_gib_on_a_narrow_target() {
        assert!(config(&[("CONTINUOUS_MAX_SNAPSHOT_BYTES", "8589934592")]).is_err());
    }

    #[test]
    fn continuous_runtime_defaults_to_sixteen_gib() {
        assert_eq!(config(&[]).unwrap().max_runtime_bytes, 16 * 1024 * 1024 * 1024);
    }

    #[test]
    fn continuous_runtime_accepts_tight_positive_and_maximum_budgets() {
        for (value, expected) in [("1", 1_i64), ("68719476736", 68_719_476_736)] {
            let settings = config(&[("CONTINUOUS_MAX_RUNTIME_BYTES", value)]).unwrap();
            assert_eq!(settings.max_runtime_bytes, expected);
            assert_eq!(settings.optimizer.max_snapshot_bytes, 256 * 1024 * 1024);
            assert_eq!(settings.optimizer.max_working_bytes, 64 * 1024 * 1024);
        }
    }

    #[test]
    fn continuous_runtime_rejects_invalid_and_above_sixty_four_gib_values() {
        for value in [
            "",
            "0",
            "-1",
            "1.5",
            "NaN",
            "16GiB",
            "68719476737",
            "9223372036854775808",
            "18446744073709551616",
        ] {
            let error = config(&[("CONTINUOUS_MAX_RUNTIME_BYTES", value)]).unwrap_err();
            assert!(
                error.contains("CONTINUOUS_MAX_RUNTIME_BYTES"),
                "{value}: {error}"
            );
        }
    }

    #[test]
    fn production_compose_explicitly_passes_eight_gib_and_one_continuous_worker() {
        let compose = include_str!("../../../../../infra/prod/docker-compose.yml");
        let signals = compose
            .split("\n  signals-rust:\n")
            .nth(1)
            .unwrap()
            .split("\n  web:\n")
            .next()
            .unwrap();
        assert!(signals.contains("CONTINUOUS_WORKERS: \"1\""));
        assert!(signals.contains(
            "CONTINUOUS_MAX_SNAPSHOT_BYTES: ${CONTINUOUS_MAX_SNAPSHOT_BYTES:-8589934592}"
        ));
        assert!(signals.contains(
            "CONTINUOUS_MAX_RUNTIME_BYTES: ${CONTINUOUS_MAX_RUNTIME_BYTES:-17179869184}"
        ));
        assert!(signals.contains(
            "CONTINUOUS_MAX_WORKING_BYTES: ${CONTINUOUS_MAX_WORKING_BYTES:-67108864}"
        ));
    }
}
