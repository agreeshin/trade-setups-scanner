use crate::auth::SessionAuth;
use crate::replay::{guard_auth, merge_objects, validate_algorithm_params};
use axum::extract::{DefaultBodyLimit, OriginalUri, Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde_json::{Value, json};
use setups_db::controls::{
    instrument_list_by_kind, list_instrument_lists, replace_instrument_list,
};
use setups_db::fixed_profiles;
use setups_db::push::{
    count_push_subscriptions, delete_push_subscription, get_or_create_vapid_keys,
    save_push_subscription, valid_push_endpoint, valid_push_subscription,
};
use setups_db::{DbError, settings_get, settings_set};
use setups_domain::{ResistanceShortParams, parameter_metadata::{self, AdaptiveLivePath, AlgorithmIdentity, FixedLivePath, RESISTANCE_SHORT_IDENTITY, SPIKE_DROP_IDENTITY, SPIKE_IDENTITY, numeric_parameters}};
#[cfg(test)]
use setups_domain::{SPIKE_ALGORITHM_ID, SPIKE_ALGORITHM_VERSION, SPIKE_DROP_ALGORITHM_ID, SPIKE_DROP_ALGORITHM_VERSION, SpikeDropParams, SpikeParams, resistance::RESISTANCE_SHORT_ALGORITHM_VERSION};
use setups_domain::resistance::{
    RESISTANCE_SHORT_ALGORITHM_ID, resistance_short_fields,
};
use setups_optimizer::ManualNumericModule;
use setups_optimizer::manual_replay::ManualReplay;
use setups_detector::replay::ReplayModule;
use setups_mdclient::MarketDataClient;
use sqlx::postgres::PgPool;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ManualStudyFormat {
    Numeric,
    ResistanceV1,
}

#[derive(Clone, Copy)]
pub(crate) enum ContinuousAdapter {
    Legacy,
    Resistance,
}

struct AlgorithmRegistration {
    identity: AlgorithmIdentity,
    name: &'static str,
    description: &'static str,
    study_directions: &'static [setups_domain::RecommendationDirection],
    manual_study: ManualStudyFormat,
    numeric_module: Option<ManualNumericModule>,
    replay: Option<crate::replay::ReplayAdapter>,
    continuous: Option<ContinuousAdapter>,
    actual_refresh: bool,
    manual_executor: crate::optimization::manual_runtime::ManualExecutor,
}

const BOTH_STUDY_DIRECTIONS: &[setups_domain::RecommendationDirection] = &[
    setups_domain::RecommendationDirection::Short,
    setups_domain::RecommendationDirection::Long,
];

const ALGORITHMS: &[AlgorithmRegistration] = &[
    AlgorithmRegistration {
        identity: SPIKE_IDENTITY,
        name: "Всплеск цены и оборота",
        study_directions: BOTH_STUDY_DIRECTIONS,
        description: "Нейтральный WATCH: рост цены и оборот выше короткой или длинной базы. Общая конфигурация для истории и live.",
        manual_study: ManualStudyFormat::Numeric,
        numeric_module: Some(ManualNumericModule::SPIKE),
        replay: Some(crate::replay::ReplayAdapter::Numeric),
        continuous: Some(ContinuousAdapter::Legacy),
        actual_refresh: true,
        manual_executor: crate::optimization::manual_runtime::numeric,
    },
    AlgorithmRegistration {
        identity: SPIKE_DROP_IDENTITY,
        name: "Падение цены и всплеск оборота",
        study_directions: BOTH_STUDY_DIRECTIONS,
        description: "Нейтральный WATCH: падение цены и оборот выше короткой или длинной базы. Общая конфигурация для истории и live.",
        manual_study: ManualStudyFormat::Numeric,
        numeric_module: Some(ManualNumericModule::SPIKE_DROP),
        replay: Some(crate::replay::ReplayAdapter::Numeric),
        continuous: Some(ContinuousAdapter::Legacy),
        actual_refresh: true,
        manual_executor: crate::optimization::manual_runtime::numeric,
    },
    AlgorithmRegistration {
        identity: RESISTANCE_SHORT_IDENTITY,
        name: "Подход к сопротивлению",
        study_directions: &[setups_domain::RecommendationDirection::Short],
        description: "Причинный SHORT у сопротивления: канонические закрытые high/low/close, общий расчёт для истории и live.",
        manual_study: ManualStudyFormat::ResistanceV1,
        numeric_module: None,
        replay: Some(crate::replay::ReplayAdapter::Resistance),
        continuous: Some(ContinuousAdapter::Resistance),
        actual_refresh: false,
        manual_executor: crate::optimization::manual_runtime::resistance_executor,
    },
];

pub struct ModuleRegistration {
    pub replay: &'static ReplayModule,
    manual: Option<AlgorithmRegistration>,
}

impl ModuleRegistration {
    pub const fn manual_replay<M: ManualReplay>(name: &'static str, description: &'static str) -> Self {
        Self {
            replay: M::REPLAY,
            manual: Some(AlgorithmRegistration {
                identity: M::REPLAY.identity, name, description,
                study_directions: BOTH_STUDY_DIRECTIONS,
                manual_study: ManualStudyFormat::Numeric,
                numeric_module: Some(M::MODULE),
                manual_executor: crate::optimization::manual_runtime::numeric,
                replay: None, continuous: None, actual_refresh: false,
            }),
        }
    }

    pub const fn replay_only(replay: &'static ReplayModule) -> Self {
        Self { replay, manual: None }
    }

    pub fn numeric_module(&self) -> Option<&ManualNumericModule> {
        self.manual.as_ref()?.numeric_module.as_ref()
    }

    pub fn find(entries: &'static [Self], id: &str) -> Option<&'static Self> {
        entries.iter().find(|entry| entry.replay.identity.algorithm_id == id)
    }
}

#[cfg(any(test, feature = "replay-test-support"))]
pub(crate) static FIXTURE_MODULES: &[ModuleRegistration] = &[
    ModuleRegistration::manual_replay::<setups_optimizer::manual_replay::SecondFixture>(
        "Manual replay fixture", "Exercises the shared replay detector in manual search"),
    ModuleRegistration::replay_only(&setups_detector::replay_test_support::FIXTURE),
];

fn algorithm_registration(id: &str) -> Option<&'static AlgorithmRegistration> {
    #[cfg(test)]
    static FIXTURES: &[AlgorithmRegistration] = &[AlgorithmRegistration {
        identity: AlgorithmIdentity { algorithm_id: "manual-dispatch-fixture", version: SPIKE_ALGORITHM_VERSION },
        name: "Manual dispatch fixture",
        study_directions: BOTH_STUDY_DIRECTIONS,
        description: "Exercises both runtime operations without a database",
        manual_study: ManualStudyFormat::Numeric,
        numeric_module: Some(ManualNumericModule {
            parameters: setups_optimizer::ManualParameterContract {
                algorithm_id: "manual-dispatch-fixture",
                ..ManualNumericModule::SPIKE.parameters
            },
            prepare_detector: ManualNumericModule::SPIKE.prepare_detector,
        }),
        manual_executor: crate::optimization::manual_runtime::dispatch_fixture,
        replay: None,
        continuous: None,
        actual_refresh: false,
    }, AlgorithmRegistration {
        identity: AlgorithmIdentity { algorithm_id: "manual-numeric-fixture", version: "1" },
        name: "Manual numeric fixture",
        study_directions: BOTH_STUDY_DIRECTIONS,
        description: "Exercises the real numeric executor",
        replay: None,
        continuous: None,
        actual_refresh: false,
        manual_study: ManualStudyFormat::Numeric,
        numeric_module: Some(ManualNumericModule {
            parameters: setups_optimizer::ManualParameterContract {
                algorithm_id: "manual-numeric-fixture",
                algorithm_version: "1",
                fields: || json!([{ "key":"lookback", "type":"integer", "min":1, "max":10 }]),
                validate_candidate: |_| Ok(()),
                max_warmup_minutes: |spec| Ok(spec.algorithm_params["lookback"].as_i64().unwrap()),
            },
            prepare_detector: |spec, params, _| {
                let close = spec.from_unix;
                Ok(setups_optimizer::PreparedDetector {
                    warmup_minutes: params["lookback"].as_u64().unwrap() as usize,
                    working_bytes: 256,
                    create: Box::new(move || Ok(Box::new(move |bar: &setups_domain::DetectorBar| {
                        Ok((setups_domain::PushStatus::Evaluated, (bar.open_time_unix + 60 == close).then(|| setups_optimizer::DetectorEvent {
                            open_time_unix: bar.open_time_unix, close_time_unix: close, close_price: bar.close.clone(),
                        })))
                    }))),
                })
            },
        }),
        manual_executor: crate::optimization::manual_runtime::numeric,
    }];
    #[cfg(test)]
    if let Some(module) = ModuleRegistration::find(FIXTURE_MODULES, id) {
        return module.manual.as_ref();
    }
    #[cfg(not(test))]
    const FIXTURES: &[AlgorithmRegistration] = &[];
    ALGORITHMS.iter().chain(FIXTURES).find(|registration| registration.identity.algorithm_id == id)
}

pub(crate) fn algorithm_version(id: &str) -> Option<&'static str> {
    algorithm_registration(id).map(|registration| registration.identity.version)
}

pub(crate) enum ManualAdmission {
    Numeric(&'static ManualNumericModule),
    ResistanceV1(fn(&[u8], &crate::config::OptimizationConfig, setups_optimizer::ResistanceStudyLimits)
        -> Result<crate::optimization::manual_resistance_request::AdmittedManualResistanceRequest, setups_optimizer::StudyError>),
    Triangles(fn(&mut setups_optimizer::StudyRequest) -> Result<(), setups_optimizer::StudyError>),
    Unsupported,
}

pub(crate) fn resolve_manual(id: &str) -> Option<(AlgorithmIdentity, ManualAdmission)> {
    if let Some(identity) = setups_domain::triangles::manual_triangle_identity(id) {
        return Some((identity, ManualAdmission::Triangles(setups_optimizer::admit_manual_triangles)));
    }
    let entry = algorithm_registration(id)?;
    let handler = match entry.manual_study {
        ManualStudyFormat::Numeric => entry.numeric_module.as_ref()
            .map_or(ManualAdmission::Unsupported, ManualAdmission::Numeric),
        ManualStudyFormat::ResistanceV1 => ManualAdmission::ResistanceV1(
            crate::optimization::manual_resistance_request::decode_admitted_manual_request),
    };
    Some((entry.identity, handler))
}

pub(crate) fn manual_algorithm_version(id: &str) -> Option<&'static str> {
    resolve_manual(id).map(|(identity, _)| identity.version)
}

pub(crate) fn replay_adapter(id: &str) -> Option<(AlgorithmIdentity, crate::replay::ReplayAdapter)> {
    let registration = algorithm_registration(id)?;
    Some((registration.identity, registration.replay?))
}

pub(crate) fn manual_study_format(id: &str) -> Option<ManualStudyFormat> {
    algorithm_registration(id).map(|registration| registration.manual_study)
}

pub(crate) fn continuous_adapter(id: &str) -> Option<ContinuousAdapter> {
    algorithm_registration(id)?.continuous
}

pub(crate) fn actual_refresh_supported(id: &str) -> Option<bool> {
    algorithm_registration(id).map(|registration| registration.actual_refresh)
}

pub(crate) fn manual_executor(id: &str) -> Option<crate::optimization::manual_runtime::ManualExecutor> {
    algorithm_registration(id).map(|registration| registration.manual_executor)
}

pub(crate) fn manual_numeric_module(id: &str) -> Option<&'static ManualNumericModule> {
    algorithm_registration(id)?.numeric_module.as_ref()
}

pub(crate) fn algorithm_ids() -> impl Iterator<Item = &'static str> {
    ALGORITHMS.iter().map(|registration| registration.identity.algorithm_id)
}

pub struct ControlsState {
    pub pool: PgPool,
    pub auth: Arc<SessionAuth>,
    pub market_url: String,
    pub market_key: String,
}

fn error_response(status: StatusCode, code: &str) -> Response {
    (
        status,
        [("cache-control", "no-store")],
        Json(json!({ "error": code })),
    )
        .into_response()
}

fn internal_error() -> Response {
    error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
}

#[allow(clippy::result_large_err)]
fn guard(state: &ControlsState, headers: &HeaderMap, mutation: bool) -> Result<(), Response> {
    guard_auth(&state.auth, headers, mutation)
}

fn algorithm_fields(id: &str) -> Value {
    if id == RESISTANCE_SHORT_ALGORITHM_ID {
        resistance_short_fields()
    } else {
        setups_domain::algorithm_fields(id).expect("registered algorithm fields")
    }
}

/// Validation uses the exact module fields exposed to the UI, not a separate
/// optimizer parameter registry. Hints never widen these allowed boundaries.
pub fn optimization_descriptors(
    id: &str,
) -> Option<std::collections::BTreeMap<String, setups_optimizer::ParameterDescriptor>> {
    use setups_optimizer::{ParameterDescriptor, ParameterKind};
    // Native boolean/TF-set fields use typed admission, never numeric descriptors.
    if manual_study_format(id)? != ManualStudyFormat::Numeric {
        return None;
    }
    Some(
        (manual_numeric_module(id)?.parameters.fields)()
            .as_array()
            .expect("algorithm fields")
            .iter()
            .map(|field| {
                (
                    field["key"].as_str().expect("field key").to_string(),
                    ParameterDescriptor {
                        kind: if field["type"] == "integer" {
                            ParameterKind::Integer
                        } else {
                            ParameterKind::Decimal
                        },
                        min: field["min"].clone(),
                        max: field["max"].clone(),
                    },
                )
            })
            .collect(),
    )
}

fn algorithm_dto(id: &str, stored: Option<Value>) -> Value {
    let &AlgorithmRegistration { name, identity, description, study_directions, .. } =
        algorithm_registration(id).expect("registered algorithm identity");
    let mut params = if id == RESISTANCE_SHORT_ALGORITHM_ID {
        serde_json::to_value(ResistanceShortParams::default()).expect("typed native defaults")
    } else {
        let registration = numeric_parameters(id)
            .expect("registered numeric algorithm parameters");
        serde_json::to_value((registration.defaults)()).expect("typed numeric defaults")
    };
    if let Some(stored_params) = stored.as_ref().and_then(|value| value.get("params")) {
        if id == RESISTANCE_SHORT_ALGORITHM_ID {
            // Metadata pointers address nested params; a partial pivot update
            // must not remove defaults of its sibling coordinates.
            fn overlay(base: &mut Value, value: &Value) {
                if let (Some(base), Some(value)) = (base.as_object_mut(), value.as_object()) {
                    for (key, value) in value {
                        if let Some(current) = base.get_mut(key)
                            && current.is_object() && value.is_object()
                        {
                            overlay(current, value);
                        } else {
                            base.insert(key.clone(), value.clone());
                        }
                    }
                }
            }
            overlay(&mut params, stored_params);
        } else {
            merge_objects(&mut params, stored_params);
        }
    }
    let stored_enabled = stored.as_ref().and_then(|value| value.get("enabled"));
    let enabled = if id == RESISTANCE_SHORT_ALGORITHM_ID {
        stored_enabled == Some(&Value::Bool(true))
    } else {
        stored_enabled.is_none_or(|value| *value != Value::Bool(false))
    };
    let external_name = stored
        .as_ref()
        .and_then(|value| value.get("externalName"))
        .and_then(Value::as_str)
        .unwrap_or(name);
    json!({
        "id": id,
        "name": name,
        "externalName": external_name,
        "version": identity.version,
        "description": description,
        "studyDirections": study_directions,
        "fixedAnalytics": parameter_metadata::fixed_analytics(id, stored.as_ref().and_then(|v| v.get("fixedAnalytics"))).ok(),
        "continuousSupported": crate::continuous::research_control_algorithm(id),
        "actualRefreshSupported": parameter_metadata::automatic_actual_supported(id),
        "params": params,
        "enabled": enabled,
        "fields": algorithm_fields(id),
    })
}

use setups_domain::parameter_metadata::DIRECTIONAL_ALGORITHMS;

fn directional_identity(id: &str) -> Option<AlgorithmIdentity> {
    DIRECTIONAL_ALGORITHMS.into_iter().find(|identity| identity.algorithm_id == id)
}

async fn get_algorithm(pool: &PgPool, id: &str) -> Result<Option<Value>, DbError> {
    let mut stored = settings_get(pool, &format!("algorithm:{id}")).await?;
    // Constant live is a list of profiles now. The catalog's legacy `enabled`
    // flag means "some fixed profile of this algorithm is running".
    if stored.as_ref().and_then(|value| value.get("enabled")) != Some(&Value::Bool(true))
        && fixed_profile_running(pool, id).await?
    {
        stored.get_or_insert_with(|| json!({}))["enabled"] = Value::Bool(true);
    }
    if algorithm_registration(id).is_some() {
        return Ok(Some(algorithm_dto(id, stored)));
    }
    let Some(identity) = directional_identity(id) else {
        return Ok(None);
    };
    Ok(directional_card(identity, stored))
}

async fn fixed_profile_running(pool: &PgPool, id: &str) -> Result<bool, DbError> {
    sqlx::query_scalar(
        "select exists(select 1 from fixed_live_profiles
         where owner_id='admin' and algorithm_id=$1 and enabled and not delete_requested)",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .map_err(Into::into)
}

fn catalog_live_support(id: &str) -> Value {
    if parameter_metadata::algorithm_direction(id).is_some() {
        return json!({"fixed":true,"adaptive":true});
    }
    let registration = parameter_metadata::algorithm_registration(id);
    // The native adapter is not yet available to the fixed profile runtime.
    json!({
        "fixed": registration.is_some_and(|entry| matches!(entry.fixed, FixedLivePath::Numeric { .. })),
        "adaptive": registration.is_some_and(|entry| matches!(entry.adaptive, AdaptiveLivePath::Numeric | AdaptiveLivePath::Native)),
    })
}

#[derive(serde::Deserialize)]
struct CatalogQuery {
    scope: Option<String>,
}

fn directional_card(identity: AlgorithmIdentity, stored: Option<Value>) -> Option<Value> {
    let id = identity.algorithm_id;
    let schema = parameter_metadata::algorithm_description(id, identity.version)?;
    let (name, direction) = schema.directional_metadata()?;
    let fixed_version = match stored.as_ref().and_then(|v| v.get("algorithmVersion")) {
        None => identity.version,
        Some(v) => v.as_str()?,
    };
    let fixed = parameter_metadata::algorithm_description(id, fixed_version)?;
    let fixed_params = match stored.as_ref().and_then(|value| value.get("params")) {
        Some(params) => fixed.decode(params.clone()).ok()?,
        None if fixed_version == identity.version => schema.defaults(),
        None => return None,
    };
    // The shared catalog remains a v1 baseline for manual and historical clients.
    let params = if fixed_version == identity.version { fixed_params.clone() } else { schema.defaults() };
    let external_name = stored
        .as_ref()
        .and_then(|value| value.get("externalName"))
        .and_then(Value::as_str)
        .unwrap_or(name);
    let enabled = stored.as_ref().and_then(|value| value.get("enabled")) == Some(&Value::Bool(true));
    let geometry = parameter_metadata::algorithm_description(id, "2")?;
    Some(json!({
        "id": id, "version": identity.version, "name": name,
        "fixedVersion": fixed_version, "fixedParams": fixed_params,
        "fixedAnalytics": parameter_metadata::fixed_analytics(id, stored.as_ref().and_then(|v| v.get("fixedAnalytics"))).ok()?,
        "geometryDraft": {"version":"2", "params":geometry.defaults(), "fields":(geometry.fields)()},
        "description": "Поиск треугольников и вымпелов при распознавании, пробое или ретесте.",
        "studyDirections": [direction], "params": params, "fields": (schema.fields)(),
        "draftSupported": true, "manualSupported": true, "manualOnly": false,
        "continuousSupported": crate::continuous::research_control_algorithm(id),
        "actualRefreshSupported": parameter_metadata::automatic_actual_supported(id),
        "enabled": enabled, "liveSupport": catalog_live_support(id), "externalName": external_name,
    }))
}

fn catalog_ids() -> impl Iterator<Item = &'static str> {
    algorithm_ids().chain(DIRECTIONAL_ALGORITHMS.map(|identity| identity.algorithm_id))
}

async fn list_algorithms(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    query: Result<axum::extract::Query<CatalogQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let Ok(axum::extract::Query(query)) = query else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_query");
    };
    if !matches!(query.scope.as_deref(), None | Some("manual")) {
        return error_response(StatusCode::BAD_REQUEST, "invalid_query");
    }
    let mut algorithms: Vec<Value> = Vec::new();
    for id in catalog_ids() {
        match get_algorithm(&state.pool, id).await {
            Ok(Some(mut algorithm)) => {
                algorithm["liveSupport"] = catalog_live_support(id);
                algorithms.push(algorithm);
            }
            Ok(None) => return internal_error(),
            Err(_) => return internal_error(),
        }
    }
    Json(json!({ "algorithms": algorithms })).into_response()
}

async fn export_config(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let mut algorithms_entries: Vec<Value> = Vec::new();
    for id in catalog_ids() {
        match get_algorithm(&state.pool, id).await {
            Ok(Some(value)) => algorithms_entries.push(json!({
                "id": value["id"],
                "version": value["version"],
                "externalName": value["externalName"],
                "params": value["params"],
                "enabled": value["enabled"],
            })),
            Ok(None) => {}
            Err(_) => return internal_error(),
        }
    }
    let notifications = settings_get(&state.pool, "notifications")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    let live = settings_get(&state.pool, "live")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    let replay = settings_get(&state.pool, "replay")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    let lists = match list_instrument_lists(&state.pool, 2000).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let body = json!({
        "formatVersion": 1,
        "algorithms": algorithms_entries,
        "notifications": { "maxAgeSeconds": notifications.get("maxAgeSeconds").cloned().unwrap_or(json!(60)) },
        "live": { "enabled": live.get("enabled") == Some(&Value::Bool(true)) },
        "replay": { "paused": replay.get("paused") == Some(&Value::Bool(true)) },
        "instrumentLists": lists.iter().map(|row| json!({
            "list_type": row.list_type,
            "exchange_code": row.exchange_code,
            "category": row.category,
            "symbol": row.symbol,
        })).collect::<Vec<_>>(),
    });
    (
        [(
            "content-disposition",
            "attachment; filename=\"platform-config.json\"",
        )],
        Json(body),
    )
        .into_response()
}

async fn update_algorithm(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    if algorithm_registration(&id).is_none() && directional_identity(&id).is_none() {
        return error_response(StatusCode::NOT_FOUND, "unknown_algorithm");
    }
    let parsed: AlgorithmUpdateBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    let legacy_params = directional_identity(&id).is_some() && parsed.params.is_some() && parsed.algorithm_version.is_none();
    let value = match algorithm_update_value(&id, parsed) {
        Ok(value) => value,
        Err(error) => return error_response(StatusCode::BAD_REQUEST, error),
    };
    // A first toggle needs executable defaults, but never overwrite an existing parameter set.
    let defaults = directional_identity(&id)
        .and_then(|identity| parameter_metadata::algorithm_description(&id, identity.version))
        .map(|schema| json!({"params":schema.defaults()}))
        .unwrap_or_else(|| json!({}));
    let stored = sqlx::query_scalar::<_, Value>(
        "insert into settings (key, value, updated_at) values ($1, $3::jsonb || $2::jsonb, now()) \
         on conflict (key) do update set value = $3::jsonb || settings.value || $2::jsonb, \
         updated_at = now() where not $4 or coalesce(settings.value->'algorithmVersion','\"1\"'::jsonb)='\"1\"'::jsonb returning value",
    )
    .bind(format!("algorithm:{id}"))
    .bind(value)
    .bind(defaults)
    .bind(legacy_params)
    .fetch_optional(&state.pool)
    .await;
    match stored {
        Ok(None) => error_response(StatusCode::CONFLICT, "algorithm_version_required"),
        Ok(Some(value)) => match algorithm_registration(&id) {
            Some(_) => Json(algorithm_dto(&id, Some(value))).into_response(),
            None => match directional_identity(&id)
                .and_then(|identity| directional_card(identity, Some(value)))
            {
                Some(dto) => Json(dto).into_response(),
                None => internal_error(),
            },
        },
        Err(_) => internal_error(),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct AlgorithmUpdateBody {
    #[serde(default, deserialize_with = "deserialize_fixed_analytics")]
    fixed_analytics: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_version")]
    algorithm_version: Option<String>,
    params: Option<Value>,
    enabled: Option<bool>,
    external_name: Option<String>,
}

fn deserialize_fixed_analytics<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    <Value as serde::Deserialize>::deserialize(d).map(Some)
}

fn deserialize_version<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    <String as serde::Deserialize>::deserialize(d).map(Some)
}

fn algorithm_update_value(id: &str, body: AlgorithmUpdateBody) -> Result<Value, &'static str> {
    if id == RESISTANCE_SHORT_ALGORITHM_ID && body.enabled == Some(true) {
        return Err("native_live_unavailable");
    }
    let mut value = serde_json::Map::new();
    if let Some(raw) = body.fixed_analytics {
        value.insert("fixedAnalytics".into(), parameter_metadata::fixed_analytics(id, Some(&raw))?);
    }
    if let Some(version) = &body.algorithm_version {
        if directional_identity(id).is_none() || body.params.is_none() || !matches!(version.as_str(), "1" | "2") {
            return Err("invalid_body");
        }
        value.insert("algorithmVersion".into(), json!(version));
    }
    if let Some(raw) = body.params {
        let params = if let Some(identity) = directional_identity(id) {
            if !raw.is_object() {
                return Err("invalid_body");
            }
            parameter_metadata::algorithm_description(identity.algorithm_id, body.algorithm_version.as_deref().unwrap_or(identity.version))
                .ok_or("invalid_body")?
                .decode(raw)
                .map_err(|_| "invalid_body")?
        } else if id == RESISTANCE_SHORT_ALGORITHM_ID {
            // Serde default structs also accept sequences; the UI wire contract does not.
            if !raw.is_object()
                || ["pivot", "imbalance", "divergence"]
                    .iter()
                    .any(|key| raw.get(*key).is_some_and(|value| !value.is_object()))
            {
                return Err("invalid_body");
            }
            let params: ResistanceShortParams =
                serde_json::from_value(raw).map_err(|_| "invalid_body")?;
            serde_json::to_value(params).map_err(|_| "invalid_body")?
        } else {
            let registration =
                numeric_parameters(id).expect("registered numeric algorithm parameters");
            let params = (registration.decode)(raw).map_err(|_| "invalid_body")?;
            if let Some(error) = validate_algorithm_params(&params) {
                return Err(error);
            }
            serde_json::to_value(params).map_err(|_| "invalid_body")?
        };
        value.insert("params".into(), params);
    }
    if let Some(enabled) = body.enabled {
        value.insert("enabled".into(), json!(enabled));
    }
    if let Some(name) = body.external_name {
        let name = name.trim();
        if name.is_empty() || name.chars().count() > 120 || name.chars().any(char::is_control) {
            return Err("invalid_external_name");
        }
        value.insert("externalName".into(), json!(name));
    }
    if value.is_empty() {
        return Err("invalid_body");
    }
    Ok(Value::Object(value))
}

#[cfg(feature = "directional-analytics-test-support")]
pub(crate) async fn save_directional_fixed_settings(pool: &PgPool, id: &str, params: Value) {
    let identity = directional_identity(id).expect("directional id");
    let expected =
        parameter_metadata::algorithm_description(identity.algorithm_id, identity.version)
            .expect("directional description")
            .decode(params.clone())
            .expect("valid directional parameters");
    let key = "directional-fixed-test-key";
    let state = Arc::new(ControlsState {
        pool: pool.clone(),
        auth: Arc::new(SessionAuth::new(&[key.into()])),
        market_url: "http://127.0.0.1:1".into(),
        market_key: "unused".into(),
    });
    let mut headers = HeaderMap::new();
    headers.insert("x-api-key", key.parse().expect("test api key"));
    let response = update_algorithm(
        State(state.clone()),
        headers.clone(),
        Path(id.to_owned()),
        json!({"params":params,"enabled":true}).to_string(),
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "directional settings update failed"
    );
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("directional update response");
    let updated: Value = serde_json::from_slice(&body).expect("directional update json");
    assert_eq!(updated["id"], id);
    assert_eq!(updated["params"], expected);
    assert_eq!(updated["enabled"], true);
    assert_eq!(updated["manualOnly"], false);
    assert_eq!(
        updated["liveSupport"],
        json!({"fixed":true,"adaptive":true})
    );

    for scope in [None, Some("manual".to_owned())] {
        let response = list_algorithms(
            State(state.clone()),
            headers.clone(),
            Ok(axum::extract::Query(CatalogQuery { scope })),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "directional catalog readback failed"
        );
        let body = axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024)
            .await
            .expect("directional catalog response");
        let catalog: Value = serde_json::from_slice(&body).expect("directional catalog json");
        let matches: Vec<_> = catalog["algorithms"]
            .as_array()
            .expect("algorithm catalog")
            .iter()
            .filter(|entry| entry["id"] == id)
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "directional catalog must contain exactly one card"
        );
        let readback = matches[0];
        assert_eq!(readback["params"], expected);
        assert_eq!(readback["enabled"], true);
        assert_eq!(readback["manualOnly"], false);
        assert_eq!(
            readback["liveSupport"],
            json!({"fixed":true,"adaptive":true})
        );
    }
}

async fn get_ui_settings(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let value = settings_get(&state.pool, "ui")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    Json(json!({ "value": value })).into_response()
}

async fn put_ui_settings(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: UiSettingsBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    if settings_set(&state.pool, "ui", &parsed.value)
        .await
        .is_err()
    {
        return internal_error();
    }
    Json(json!({ "value": parsed.value })).into_response()
}

#[derive(serde::Deserialize)]
struct UiSettingsBody {
    value: Value,
}

async fn get_live_settings(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let stored = settings_get(&state.pool, "live")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    let enabled = stored.get("enabled") == Some(&Value::Bool(true));
    Json(json!({ "enabled": enabled })).into_response()
}

async fn put_live_settings(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: LiveSettingsBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    let value = json!({ "enabled": parsed.enabled });
    if settings_set(&state.pool, "live", &value).await.is_err() {
        return internal_error();
    }
    Json(value).into_response()
}

#[derive(serde::Deserialize)]
struct LiveSettingsBody {
    enabled: bool,
}

async fn live_status(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let live = settings_get(&state.pool, "live")
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    let enabled = live.get("enabled") == Some(&Value::Bool(true));
    let mut body = json!({
        "enabled": enabled,
        "running": false,
        "lastScanAt": Value::Null,
        "lastError": Value::Null,
    });
    if let Some(stored) = settings_get(&state.pool, "live-status")
        .await
        .unwrap_or(None)
        && let Some(stored_object) = stored.as_object()
        && let Some(target) = body.as_object_mut()
    {
        for (key, value) in stored_object {
            target.insert(key.clone(), value.clone());
        }
    }
    let mut directional = serde_json::Map::new();
    for identity in DIRECTIONAL_ALGORITHMS {
        if let Ok(Some(value)) = settings_get(
            &state.pool,
            &format!("live-directional-status:{}", identity.algorithm_id),
        )
        .await
        {
            directional.insert(identity.algorithm_id.to_owned(), value);
        }
    }
    if let Some(target) = body.as_object_mut() {
        target.insert("directional".into(), serde_json::Value::Object(directional));
    }
    Json(body).into_response()
}

async fn instruments(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    match MarketDataClient::new(&state.market_url, &state.market_key)
        .instruments()
        .await
    {
        Ok(catalog) => {
            let instruments: Vec<Value> = catalog
                .iter()
                .map(|item| {
                    json!({
                        "id": item.id,
                        "exchange": item.exchange,
                        "category": item.category,
                        "symbol": item.symbol,
                        "status": item.status,
                    })
                })
                .collect();
            Json(json!({ "instruments": instruments })).into_response()
        }
        Err(_) => internal_error(),
    }
}

fn instrument_list_invalid(
    catalog: &[(String, String, String, String)],
    kind: &str,
    instruments: &[(String, String, String)],
) -> bool {
    let eligible: HashSet<String> = catalog
        .iter()
        .filter(|(_, _, _, status)| kind == "history" || status == "active")
        .map(|(exchange, category, symbol, _)| format!("{exchange}/{category}/{symbol}"))
        .collect();
    let keys: Vec<String> = instruments
        .iter()
        .map(|(exchange, category, symbol)| format!("{exchange}/{category}/{symbol}"))
        .collect();
    let unique: HashSet<&String> = keys.iter().collect();
    keys.iter().any(|key| !eligible.contains(key)) || unique.len() != keys.len()
}

async fn get_instrument_list(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(kind): Path<String>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    if kind != "live" && kind != "history" {
        return error_response(StatusCode::BAD_REQUEST, "invalid_kind");
    }
    let stored = settings_get(&state.pool, &format!("instrument-list:{kind}"))
        .await
        .unwrap_or(None)
        .unwrap_or(json!({}));
    let configured = stored.get("configured") == Some(&Value::Bool(true));
    let rows = match instrument_list_by_kind(&state.pool, &kind).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let instruments: Vec<Value> = rows
        .iter()
        .map(|row| {
            json!({
                "exchange": row.exchange_code,
                "category": row.category,
                "symbol": row.symbol,
            })
        })
        .collect();
    Json(json!({ "configured": configured, "instruments": instruments })).into_response()
}

#[derive(serde::Deserialize)]
struct InstrumentListBody {
    instruments: Vec<InstrumentListItem>,
}

#[derive(serde::Deserialize)]
struct InstrumentListItem {
    exchange: String,
    category: String,
    symbol: String,
}

async fn put_instrument_list(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(kind): Path<String>,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    if kind != "live" && kind != "history" {
        return error_response(StatusCode::BAD_REQUEST, "invalid_kind");
    }
    let parsed: InstrumentListBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    if parsed.instruments.len() > 1000 {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    }
    let catalog = match MarketDataClient::new(&state.market_url, &state.market_key)
        .instruments()
        .await
    {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let catalog_tuples: Vec<(String, String, String, String)> = catalog
        .iter()
        .map(|item| {
            (
                item.exchange.clone(),
                item.category.clone(),
                item.symbol.clone(),
                item.status.clone(),
            )
        })
        .collect();
    let list_tuples: Vec<(String, String, String)> = parsed
        .instruments
        .iter()
        .map(|item| {
            (
                item.exchange.clone(),
                item.category.clone(),
                item.symbol.clone(),
            )
        })
        .collect();
    if instrument_list_invalid(&catalog_tuples, &kind, &list_tuples) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "unknown_inactive_or_duplicate_instruments",
        );
    }
    if replace_instrument_list(&state.pool, &kind, &list_tuples)
        .await
        .is_err()
    {
        return internal_error();
    }
    let value = json!({ "configured": true });
    if settings_set(&state.pool, &format!("instrument-list:{kind}"), &value)
        .await
        .is_err()
    {
        return internal_error();
    }
    let instruments: Vec<Value> = parsed
        .instruments
        .iter()
        .map(|item| {
            json!({
                "exchange": item.exchange,
                "category": item.category,
                "symbol": item.symbol,
            })
        })
        .collect();
    Json(json!({ "configured": true, "instruments": instruments })).into_response()
}

async fn platform_status(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let market_data = match MarketDataClient::new(&state.market_url, &state.market_key)
        .ready()
        .await
    {
        Ok(true) => "ready",
        Ok(false) => "not_ready",
        Err(_) => "unreachable",
    };
    Json(json!({ "platform": "ready", "marketData": market_data })).into_response()
}

async fn history_proxy(
    state: &ControlsState,
    headers: &HeaderMap,
    method: &str,
    template: &str,
    params: HashMap<String, String>,
    body: Option<Value>,
    collection: bool,
) -> Response {
    let mutation = method != "GET";
    if let Err(response) = guard(state, headers, mutation) {
        return response;
    }
    let mut path = template.to_string();
    for (name, value) in &params {
        if value.parse::<i64>().map(|id| id < 1).unwrap_or(true) {
            return error_response(StatusCode::BAD_REQUEST, "invalid_id");
        }
        path = path.replace(&format!("{{{name}}}"), value);
    }
    let client = MarketDataClient::new(&state.market_url, &state.market_key);
    match client.proxy(method, &path, body.as_ref()).await {
        Ok((status, payload)) if (200..300).contains(&status) => {
            if collection
                && let Some(instrument_id) = params.get("instrumentId")
                && let Some(payload) = &body
            {
                let _ = settings_set(&state.pool, &format!("collection:{instrument_id}"), payload)
                    .await;
            }
            Json(payload.unwrap_or(Value::Null)).into_response()
        }
        Ok((status, _)) => {
            let code = if status >= 500 { 502 } else { status };
            let status_code = StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY);
            error_response(status_code, "history_service_request_failed")
        }
        Err(_) => error_response(StatusCode::BAD_GATEWAY, "history_service_unavailable"),
    }
}

fn parse_body(value: &str) -> Option<Value> {
    serde_json::from_str(value).ok()
}

/// Saved market-data reads and aggregate commands are market-data-owned. Preserve query cursors, upstream
/// admission errors and asynchronous status codes; never touch raw collection.
async fn h_aggregates(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
    method: Method,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, method != Method::GET) {
        return response;
    }
    let Some(path) = uri.path().strip_prefix("/v1/history") else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_path");
    };
    let query = uri.query().unwrap_or("");
    if query.len() > 4096 {
        return error_response(StatusCode::BAD_REQUEST, "query_too_large");
    }
    let path = if query.is_empty() { path.to_owned() } else { format!("{path}?{query}") };
    let payload = if body.is_empty() {
        None
    } else {
        match parse_body(&body) {
            Some(value) => Some(value),
            None => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
        }
    };
    let client = MarketDataClient::new(&state.market_url, &state.market_key);
    match client.proxy(method.as_str(), &path, payload.as_ref()).await {
        Ok((status, Some(payload))) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
            [("cache-control", "no-store")],
            Json(payload),
        ).into_response(),
        Ok(_) => error_response(StatusCode::BAD_GATEWAY, "history_service_invalid_response"),
        Err(_) => error_response(StatusCode::BAD_GATEWAY, "history_service_unavailable"),
    }
}

async fn h_coverage(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(params): Path<HashMap<String, String>>,
) -> Response {
    history_proxy(
        &state,
        &headers,
        "GET",
        "/instruments/{instrumentId}/coverage",
        params,
        None,
        false,
    )
    .await
}

async fn h_coverage_summary(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
) -> Response {
    history_proxy(
        &state,
        &headers,
        "GET",
        "/instruments/coverage-summary",
        HashMap::new(),
        None,
        false,
    )
    .await
}

async fn h_listing(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    history_proxy(
        &state,
        &headers,
        "GET",
        "/instruments/listing",
        HashMap::new(),
        None,
        false,
    )
    .await
}

async fn h_backfill_jobs(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    history_proxy(
        &state,
        &headers,
        "GET",
        "/backfill-jobs",
        HashMap::new(),
        None,
        false,
    )
    .await
}

async fn h_backfill_jobs_post(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(payload) = parse_body(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    history_proxy(
        &state,
        &headers,
        "POST",
        "/backfill-jobs",
        HashMap::new(),
        Some(payload),
        false,
    )
    .await
}

async fn h_backfill_batch(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(payload) = parse_body(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    history_proxy(
        &state,
        &headers,
        "POST",
        "/backfill-jobs/batch",
        HashMap::new(),
        Some(payload),
        false,
    )
    .await
}

async fn h_backfill_plans(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    history_proxy(
        &state,
        &headers,
        "GET",
        "/backfill-plans",
        HashMap::new(),
        None,
        false,
    )
    .await
}

async fn h_backfill_plans_post(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(payload) = parse_body(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    history_proxy(
        &state,
        &headers,
        "POST",
        "/backfill-plans",
        HashMap::new(),
        Some(payload),
        false,
    )
    .await
}

async fn h_plan_cancel(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(params): Path<HashMap<String, String>>,
) -> Response {
    history_proxy(
        &state,
        &headers,
        "POST",
        "/backfill-plans/{id}/cancel",
        params,
        None,
        false,
    )
    .await
}

async fn h_job_cancel(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(params): Path<HashMap<String, String>>,
) -> Response {
    history_proxy(
        &state,
        &headers,
        "POST",
        "/backfill-jobs/{id}/cancel",
        params,
        None,
        false,
    )
    .await
}

async fn h_targets(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    history_proxy(
        &state,
        &headers,
        "GET",
        "/collection-targets",
        HashMap::new(),
        None,
        false,
    )
    .await
}

async fn h_target_put(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(params): Path<HashMap<String, String>>,
    body: String,
) -> Response {
    let Some(payload) = parse_body(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    history_proxy(
        &state,
        &headers,
        "PUT",
        "/collection-targets/{instrumentId}",
        params,
        Some(payload),
        true,
    )
    .await
}

async fn h_targets_put(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(payload) = parse_body(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    history_proxy(
        &state,
        &headers,
        "PUT",
        "/collection-targets",
        HashMap::new(),
        Some(payload),
        false,
    )
    .await
}

async fn h_gap_repairs(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    history_proxy(
        &state,
        &headers,
        "GET",
        "/gap-repairs",
        HashMap::new(),
        None,
        false,
    )
    .await
}

async fn h_gap_repairs_post(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(payload) = parse_body(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    history_proxy(
        &state,
        &headers,
        "POST",
        "/gap-repairs",
        HashMap::new(),
        Some(payload),
        false,
    )
    .await
}

#[derive(serde::Deserialize)]
struct PushSubscriptionBody {
    endpoint: String,
    keys: PushKeysBody,
}

#[derive(serde::Deserialize)]
struct PushKeysBody {
    p256dh: String,
    auth: String,
}

#[derive(serde::Deserialize)]
struct PushDeleteBody {
    endpoint: String,
}

async fn push_info(State(state): State<Arc<ControlsState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let (public_key, _) = match get_or_create_vapid_keys(&state.pool).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    let subscriptions = match count_push_subscriptions(&state.pool).await {
        Ok(value) => value,
        Err(_) => return internal_error(),
    };
    (
        [("cache-control", "no-store")],
        Json(json!({
            "publicKey": public_key,
            "subscriptions": subscriptions,
            "maxSubscriptions": 100,
        })),
    )
        .into_response()
}

async fn create_push_subscription(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: PushSubscriptionBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    if !valid_push_subscription(&parsed.endpoint, &parsed.keys.p256dh, &parsed.keys.auth) {
        return error_response(StatusCode::BAD_REQUEST, "invalid_push_subscription");
    }
    match save_push_subscription(
        &state.pool,
        &parsed.endpoint,
        &parsed.keys.p256dh,
        &parsed.keys.auth,
    )
    .await
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => error_response(StatusCode::CONFLICT, "subscription_limit"),
        Err(_) => internal_error(),
    }
}

async fn remove_push_subscription(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let parsed: PushDeleteBody = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_body"),
    };
    if !valid_push_endpoint(&parsed.endpoint) {
        return error_response(StatusCode::BAD_REQUEST, "invalid_push_endpoint");
    }
    if delete_push_subscription(&state.pool, &parsed.endpoint)
        .await
        .is_err()
    {
        return internal_error();
    }
    StatusCode::NO_CONTENT.into_response()
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FixedProfilesQuery {
    algorithm_id: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FixedProfileBody {
    algorithm_id: String,
    label: Option<String>,
    algorithm_version: String,
    params: Value,
    fixed_analytics: Option<Value>,
}

fn validate_fixed_profile(
    algorithm_id: &str,
    version: &str,
    params: &Value,
    analytics: Option<&Value>,
) -> Result<(Value, Value), String> {
    if parameter_metadata::algorithm_direction(algorithm_id).is_some() {
        let schema = parameter_metadata::algorithm_description(algorithm_id, version)
            .ok_or_else(|| "invalid_algorithm_version".to_owned())?;
        let decoded = schema
            .decode(params.clone())
            .map_err(|_| "invalid_params".to_owned())?;
        let normalized = serde_json::to_value(decoded).map_err(|_| "invalid_params".to_owned())?;
        let analytics = parameter_metadata::fixed_analytics(algorithm_id, analytics)
            .map_err(|_| "invalid_analytics".to_owned())?;
        return Ok((normalized, analytics));
    } else {
        match parameter_metadata::algorithm_registration(algorithm_id).map(|entry| &entry.fixed) {
            Some(FixedLivePath::Numeric { .. }) => {}
            Some(FixedLivePath::Native) => return Err("native_live_unavailable".into()),
            _ => return Err("unknown_algorithm".into()),
        }
        let registration = numeric_parameters(algorithm_id).ok_or_else(|| "unknown_algorithm".to_owned())?;
        if registration.version != version {
            return Err("invalid_algorithm_version".into());
        }
        let decoded = (registration.decode)(params.clone())
            .map_err(|_| "invalid_params".to_owned())?;
        if let Some(error) = validate_algorithm_params(&decoded) {
            return Err(error.to_string());
        }
        setups_detector::shared::SharedProfile::validate_fixed(&decoded)
            .map_err(|_| "invalid_params".to_owned())?;
        let normalized = serde_json::to_value(decoded).map_err(|_| "invalid_params".to_owned())?;
        let analytics = parameter_metadata::fixed_analytics(algorithm_id, analytics)
            .map_err(|_| "invalid_analytics".to_owned())?;
        return Ok((normalized, analytics));
    }
}

async fn list_fixed_profiles(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    query: Result<Query<FixedProfilesQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(response) = guard(&state, &headers, false) {
        return response;
    }
    let Ok(Query(query)) = query else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_query");
    };
    if query.algorithm_id.as_deref().is_some_and(|id| {
        parameter_metadata::algorithm_direction(id).is_none() && algorithm_registration(id).is_none()
    }) {
        return error_response(StatusCode::BAD_REQUEST, "invalid_algorithm_id");
    }
    // Rows deleted while no runtime polled them disappear from disk once any
    // in-flight pass is certainly over; the list itself already hides them.
    if let Err(error) = fixed_profiles::purge_stale_deleted(&state.pool, "admin").await {
        eprintln!("fixed profile stale purge failed: {error}");
    }
    match fixed_profiles::list(&state.pool, "admin", query.algorithm_id.as_deref()).await {
        Ok(value) => Json(value).into_response(),
        Err(_) => internal_error(),
    }
}

async fn create_fixed_profile(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Ok(body) = serde_json::from_str::<FixedProfileBody>(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    let (params, analytics) = match validate_fixed_profile(
        &body.algorithm_id,
        &body.algorithm_version,
        &body.params,
        body.fixed_analytics.as_ref(),
    ) {
        Ok(value) => value,
        Err(code) => return error_response(StatusCode::BAD_REQUEST, &code),
    };
    match fixed_profiles::create(
        &state.pool,
        "admin",
        &body.algorithm_id,
        body.label.as_deref(),
        &body.algorithm_version,
        &params,
        Some(&analytics),
    )
    .await
    {
        Ok(fixed_profiles::FixedProfileOutcome::Applied(value)) => {
            (StatusCode::CREATED, Json(value)).into_response()
        }
        Ok(fixed_profiles::FixedProfileOutcome::NotFound) => {
            error_response(StatusCode::NOT_FOUND, "profile_not_found")
        }
        Ok(fixed_profiles::FixedProfileOutcome::Conflict(code)) => {
            error_response(StatusCode::CONFLICT, code)
        }
        Ok(fixed_profiles::FixedProfileOutcome::Invalid(code)) => {
            error_response(StatusCode::BAD_REQUEST, code)
        }
        Err(_) => internal_error(),
    }
}

async fn update_fixed_profile(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    body: String,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    let Ok(body) = serde_json::from_str::<FixedProfileBody>(&body) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_body");
    };
    let (params, analytics) = match validate_fixed_profile(
        &body.algorithm_id,
        &body.algorithm_version,
        &body.params,
        body.fixed_analytics.as_ref(),
    ) {
        Ok(value) => value,
        Err(code) => return error_response(StatusCode::BAD_REQUEST, &code),
    };
    match fixed_profiles::update(
        &state.pool,
        "admin",
        id,
        &body.algorithm_id,
        body.label.as_deref(),
        &body.algorithm_version,
        &params,
        Some(&analytics),
    )
    .await
    {
        Ok(fixed_profiles::FixedProfileOutcome::Applied(value)) => Json(value).into_response(),
        Ok(fixed_profiles::FixedProfileOutcome::NotFound) => {
            error_response(StatusCode::NOT_FOUND, "profile_not_found")
        }
        Ok(fixed_profiles::FixedProfileOutcome::Conflict(code)) => {
            error_response(StatusCode::CONFLICT, code)
        }
        Ok(fixed_profiles::FixedProfileOutcome::Invalid(code)) => {
            error_response(StatusCode::BAD_REQUEST, code)
        }
        Err(_) => internal_error(),
    }
}

async fn start_fixed_profile(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    match fixed_profiles::set_enabled(&state.pool, "admin", id, true).await {
        Ok(fixed_profiles::FixedProfileOutcome::Applied(value)) => Json(value).into_response(),
        Ok(fixed_profiles::FixedProfileOutcome::Invalid(code)) => error_response(StatusCode::BAD_REQUEST, code),
        Ok(_) => error_response(StatusCode::NOT_FOUND, "profile_not_found"),
        Err(_) => internal_error(),
    }
}

async fn stop_fixed_profile(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    match fixed_profiles::set_enabled(&state.pool, "admin", id, false).await {
        Ok(fixed_profiles::FixedProfileOutcome::Applied(value)) => Json(value).into_response(),
        Ok(_) => error_response(StatusCode::NOT_FOUND, "profile_not_found"),
        Err(_) => internal_error(),
    }
}

async fn delete_fixed_profile(
    State(state): State<Arc<ControlsState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    if let Err(response) = guard(&state, &headers, true) {
        return response;
    }
    match fixed_profiles::delete(&state.pool, "admin", id).await {
        Ok(fixed_profiles::FixedProfileOutcome::Applied(value)) => Json(value).into_response(),
        Ok(_) => error_response(StatusCode::NOT_FOUND, "profile_not_found"),
        Err(_) => internal_error(),
    }
}

pub fn controls_router(state: Arc<ControlsState>) -> Router {
    Router::new()
        .route("/v1/algorithms", get(list_algorithms))
        .route("/v1/algorithms/{id}", put(update_algorithm))
        .route("/v1/fixed-profiles", get(list_fixed_profiles).post(create_fixed_profile))
        .route("/v1/fixed-profiles/{id}", put(update_fixed_profile).delete(delete_fixed_profile))
        .route("/v1/fixed-profiles/{id}/start", post(start_fixed_profile))
        .route("/v1/fixed-profiles/{id}/stop", post(stop_fixed_profile))
        .route("/v1/export/config.json", get(export_config))
        .route("/v1/settings/ui", get(get_ui_settings))
        .route(
            "/v1/settings/ui",
            put(put_ui_settings).layer(DefaultBodyLimit::max(16384)),
        )
        .route(
            "/v1/settings/live",
            get(get_live_settings).put(put_live_settings),
        )
        .route("/v1/live/status", get(live_status))
        .route("/v1/instruments", get(instruments))
        .route(
            "/v1/instrument-lists/{kind}",
            get(get_instrument_list).put(put_instrument_list),
        )
        .route("/v1/status", get(platform_status))
        .route("/v1/push", get(push_info))
        .route(
            "/v1/push/subscriptions",
            axum::routing::post(create_push_subscription)
                .delete(remove_push_subscription)
                .layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/v1/history/instruments/{instrumentId}/coverage",
            get(h_coverage),
        )
        .route(
            "/v1/history/instruments/coverage-summary",
            get(h_coverage_summary),
        )
        .route("/v1/history/instruments/listing", get(h_listing))
        .route(
            "/v1/history/backfill-jobs",
            get(h_backfill_jobs).post(h_backfill_jobs_post),
        )
        .route("/v1/history/backfill-jobs/batch", post(h_backfill_batch))
        .route(
            "/v1/history/backfill-plans",
            get(h_backfill_plans).post(h_backfill_plans_post),
        )
        .route("/v1/history/backfill-plans/{id}", get(h_aggregates))
        .route("/v1/history/backfill-plans/{id}/items", get(h_aggregates))
        .route("/v1/history/backfill-plans/{id}/retry-failed", post(h_aggregates))
        .route(
            "/v1/history/backfill-plans/{id}/cancel",
            post(h_plan_cancel),
        )
        .route("/v1/history/backfill-jobs/{id}/cancel", post(h_job_cancel))
        .route(
            "/v1/history/collection-targets",
            get(h_targets).put(h_targets_put),
        )
        .route(
            "/v1/history/collection-targets/{instrumentId}",
            put(h_target_put),
        )
        .route(
            "/v1/history/gap-repairs",
            get(h_gap_repairs).post(h_gap_repairs_post),
        )
        .route("/v1/history/aggregates/candles", get(h_aggregates))
        .route("/v1/history/aggregates/heads", get(h_aggregates))
        .route("/v1/history/aggregates/status", get(h_aggregates))
        .route("/v1/history/aggregates/live", get(h_aggregates))
        .route("/v1/history/aggregates/coverage", get(h_aggregates))
        .route(
            "/v1/history/aggregates/jobs",
            get(h_aggregates).post(h_aggregates).layer(DefaultBodyLimit::max(16384)),
        )
        .route("/v1/history/aggregates/jobs/{id}", get(h_aggregates))
        .route(
            "/v1/history/aggregates/jobs/{id}/cancel",
            post(h_aggregates).layer(DefaultBodyLimit::max(1024)),
        )
        .route("/v1/history/aggregates/targets", get(h_aggregates))
        .route(
            "/v1/history/aggregates/targets/{instrumentId}",
            put(h_aggregates).layer(DefaultBodyLimit::max(4096)),
        )
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn live_overview_proxy_preserves_queries_read_auth_and_error_bodies() {
        use axum::{body::Body, http::Request, routing::any};
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        let fixture = Router::new().fallback(any(|method: Method, uri: axum::http::Uri, headers: HeaderMap| async move {
            assert_eq!(method, Method::GET);
            assert_eq!(uri.path(), "/v1/aggregates/live");
            assert_eq!(headers.get("x-api-key").unwrap(), "market-fixture-key");
            match uri.query().unwrap() {
                "limit=100&afterInstrumentId=100&instrumentId=101" => (StatusCode::OK, Json(json!({"version":1,"control":"collection_targets",
                    "catchupCapacity":{"configured":4,"cpuCeiling":3,"limit":1,"busy":2,"lastClaimMs":325,"limitedBy":"database"},
                    "items":[{"instrumentId":101,"rawEnabled":false,"timeframes":[{"timeframe":"1M","state":"disabled","head":{"stale":true,"realMinutes":1}}]}],"nextAfterInstrumentId":101}))),
                "limit=101" => (StatusCode::BAD_REQUEST, Json(json!({"error":"invalid_aggregation_request","message":"limit must be <=100"}))),
                "limit=100" => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error":"live_overview_unavailable","message":"Readiness unknown"}))),
                query => panic!("unexpected query: {query}"),
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture_task = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap(); });
        let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgresql://unused@127.0.0.1/unused_test").unwrap();
        let auth = Arc::new(SessionAuth::new(&["test-key".into()]));
        let app = controls_router(Arc::new(ControlsState { pool: pool.clone(), auth: auth.clone(), market_url: format!("http://{address}"), market_key: "market-fixture-key".into() }));
        let uri = "/v1/history/aggregates/live?limit=100&afterInstrumentId=100&instrumentId=101";
        let denied = app.clone().oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        let (token, _) = auth.issue_session(crate::auth::now_ms());
        let response = app.clone().oneshot(Request::builder().uri(uri).header("cookie", format!("platform_session={token}")).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["control"], "collection_targets");
        assert_eq!(body["catchupCapacity"], json!({"configured":4,"cpuCeiling":3,"limit":1,"busy":2,"lastClaimMs":325,"limitedBy":"database"}));
        assert_eq!(body["items"][0]["timeframes"][0]["head"]["stale"], true);
        assert_eq!(body["nextAfterInstrumentId"], 101);
        for (query, status, error) in [("limit=101", StatusCode::BAD_REQUEST, "invalid_aggregation_request"), ("limit=100", StatusCode::SERVICE_UNAVAILABLE, "live_overview_unavailable")] {
            let response = app.clone().oneshot(Request::builder().uri(format!("/v1/history/aggregates/live?{query}")).header("x-api-key", "test-key").body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), status); assert_eq!(response.headers()["cache-control"], "no-store");
            let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
            assert_eq!(body["error"], error); assert!(body["message"].is_string());
        }
        let denied = app.oneshot(Request::builder().method("POST").uri(uri).header("x-api-key", "test-key").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(denied.status(), StatusCode::METHOD_NOT_ALLOWED, "overview has no command route");
        fixture_task.abort(); pool.close().await;
    }

    #[tokio::test]
    async fn history_retry_proxy_preserves_accepted_links_errors_and_write_auth() {
        use axum::{body::Body, http::Request, routing::any};
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        let fixture = Router::new().fallback(any(|method: Method, uri: axum::http::Uri, headers: HeaderMap, body: String| async move {
            assert_eq!(headers.get("x-api-key").unwrap(), "market-fixture-key");
            assert_eq!(method, Method::POST);
            assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), json!({}));
            match uri.path() {
                "/v1/backfill-plans/5/retry-failed" => (StatusCode::ACCEPTED, Json(json!({"created":true,"plan":{"id":9,"retryOfPlanId":5,"retryPlanId":null,"retryEligible":false,"failedInstruments":0,"pipeline":{"status":"running"}}}))),
                "/v1/backfill-plans/6/retry-failed" => (StatusCode::CONFLICT, Json(json!({"error":"retry_not_available"}))),
                "/v1/backfill-plans/7/retry-failed" => (StatusCode::FORBIDDEN, Json(json!({"error":"plan_forbidden"}))),
                _ => panic!("unexpected retry proxy request"),
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture_task = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap(); });
        let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgresql://unused@127.0.0.1/unused_test").unwrap();
        let auth = Arc::new(SessionAuth::new(&["test-key".into()]));
        let app = controls_router(Arc::new(ControlsState { pool: pool.clone(), auth: auth.clone(), market_url: format!("http://{address}"), market_key: "market-fixture-key".into() }));
        let uri = "/v1/history/backfill-plans/5/retry-failed";
        let denied = app.clone().oneshot(Request::builder().method("POST").uri(uri).body(Body::from("{}")).unwrap()).await.unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        let (token, _) = auth.issue_session(crate::auth::now_ms());
        let csrf = app.clone().oneshot(Request::builder().method("POST").uri(uri).header("cookie", format!("platform_session={token}")).body(Body::from("{}")).unwrap()).await.unwrap();
        assert_eq!(csrf.status(), StatusCode::FORBIDDEN);
        let accepted = app.clone().oneshot(Request::builder().method("POST").uri(uri).header("x-api-key", "test-key").body(Body::from("{}")).unwrap()).await.unwrap();
        assert_eq!(accepted.status(), StatusCode::ACCEPTED);
        assert_eq!(accepted.headers()["cache-control"], "no-store");
        let body: Value = serde_json::from_slice(&accepted.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["plan"]["retryOfPlanId"], 5);
        assert_eq!(body["plan"]["id"], 9);
        for (id, expected) in [(6, StatusCode::CONFLICT), (7, StatusCode::FORBIDDEN)] {
            let response = app.clone().oneshot(Request::builder().method("POST").uri(format!("/v1/history/backfill-plans/{id}/retry-failed")).header("x-api-key", "test-key").body(Body::from("{}")).unwrap()).await.unwrap();
            assert_eq!(response.status(), expected);
            let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
            assert!(body["error"].is_string());
        }
        fixture_task.abort(); pool.close().await;
    }

    #[tokio::test]
    async fn history_plan_reads_preserve_pipeline_pagination_auth_and_upstream_errors() {
        use axum::{body::Body, http::Request, routing::any};
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        let fixture = Router::new().fallback(any(|method: Method, uri: axum::http::Uri, headers: HeaderMap, body: String| async move {
            assert_eq!(headers.get("x-api-key").unwrap(), "market-fixture-key");
            match (method, uri.path()) {
                (Method::GET, "/v1/backfill-plans/5") => (StatusCode::OK, Json(json!({"plan":{"id":5,"status":"completed","pipeline":{"version":1,"status":"running","totalInstruments":850,"completedInstruments":834,"htf":{"throttled":16}}}}))),
                (Method::GET, "/v1/backfill-plans/5/items") => {
                    assert_eq!(uri.query().unwrap(), "limit=100&afterInstrumentId=834");
                    (StatusCode::OK, Json(json!({"items":[{"instrumentId":835,"rawStatus":"done","htfStatus":"throttled","htfError":"database_bytes_exceeded","aggregationCursorUnix":null}],"nextAfterInstrumentId":835})))
                }
                (Method::GET, "/v1/backfill-plans/6/items") => (StatusCode::NOT_FOUND, Json(json!({"error":"plan_not_found"}))),
                (Method::GET, "/v1/backfill-plans/7/items") => (StatusCode::BAD_REQUEST, Json(json!({"error":"invalid_query","message":"limit must be <=200"}))),
                (Method::GET, "/v1/backfill-plans/8/items") => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error":"progress_unavailable"}))),
                (Method::POST, "/v1/backfill-plans") => {
                    let value: Value = serde_json::from_str(&body).unwrap();
                    assert_eq!(value["idempotencyKey"], "same-history-command");
                    assert_eq!(value["instrumentIds"], json!([1,2]));
                    (StatusCode::ACCEPTED, Json(json!({"plan":{"id":5}})))
                }
                other => panic!("unexpected upstream request: {other:?}"),
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture_task = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap(); });
        let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgresql://unused@127.0.0.1/unused_test").unwrap();
        let auth = Arc::new(SessionAuth::new(&["test-key".into()]));
        let app = controls_router(Arc::new(ControlsState { pool: pool.clone(), auth: auth.clone(), market_url: format!("http://{address}"), market_key: "market-fixture-key".into() }));
        let uri = "/v1/history/backfill-plans/5/items?limit=100&afterInstrumentId=834";
        let denied = app.clone().oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        let (token, _) = auth.issue_session(crate::auth::now_ms());
        let response = app.clone().oneshot(Request::builder().uri(uri).header("cookie", format!("platform_session={token}")).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["items"][0]["htfError"], "database_bytes_exceeded");
        assert_eq!(body["nextAfterInstrumentId"], 835);
        let response = app.clone().oneshot(Request::builder().uri("/v1/history/backfill-plans/5").header("x-api-key", "test-key").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["plan"]["status"], "completed");
        assert_eq!(body["plan"]["pipeline"]["htf"]["throttled"], 16);
        for (id, status, error) in [(6, StatusCode::NOT_FOUND, "plan_not_found"), (7, StatusCode::BAD_REQUEST, "invalid_query"), (8, StatusCode::SERVICE_UNAVAILABLE, "progress_unavailable")] {
            let response = app.clone().oneshot(Request::builder().uri(format!("/v1/history/backfill-plans/{id}/items?limit=201")).header("x-api-key", "test-key").body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()["cache-control"], "no-store");
            let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
            assert_eq!(body["error"], error);
            if id == 7 { assert_eq!(body["message"], "limit must be <=200"); }
        }
        let oversized = format!("/v1/history/backfill-plans/5/items?q={}", "x".repeat(4097));
        let response = app.clone().oneshot(Request::builder().uri(oversized).header("x-api-key", "test-key").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let denied = app.clone().oneshot(Request::builder().method("POST").uri("/v1/history/backfill-plans").header("cookie", format!("platform_session={token}")).body(Body::from("{}")).unwrap()).await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN, "ordinary POST retains Origin/CSRF guard");
        let response = app.oneshot(Request::builder().method("POST").uri("/v1/history/backfill-plans").header("x-api-key", "test-key").body(Body::from("{\"instrumentIds\":[1,2],\"fromUnix\":0,\"toUnix\":600,\"idempotencyKey\":\"same-history-command\"}")).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "existing ordinary POST proxy status is unchanged");
        fixture_task.abort();
        pool.close().await;
    }

    #[tokio::test]
    async fn aggregates_proxy_preserves_query_async_status_and_upstream_errors() {
        use axum::{body::Body, http::Request, routing::any};
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        let fixture = Router::new().fallback(any(|method: Method, uri: axum::http::Uri, headers: HeaderMap, body: String| async move {
            assert_eq!(headers.get("x-api-key").unwrap(), "market-fixture-key");
            if method == Method::GET {
                assert_eq!(uri.path(), "/v1/aggregates/candles");
                assert_eq!(uri.query().unwrap(), "instrumentId=3&timeframe=1M&afterUnix=120&snapshotEpoch=e&snapshotRevision=2");
                (StatusCode::CONFLICT, Json(json!({"error":"aggregate_snapshot_changed","message":"Restart pagination"})))
            } else {
                assert_eq!(uri.path(), "/v1/aggregates/jobs");
                assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["idempotencyKey"], "same-command");
                (StatusCode::ACCEPTED, Json(json!({"job":{"id":"saved-job","status":"queued"}})))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture_task = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap(); });
        let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgresql://unused@127.0.0.1/unused_test").unwrap();
        let auth = Arc::new(SessionAuth::new(&["test-key".into()]));
        let app = controls_router(Arc::new(ControlsState { pool: pool.clone(), auth: auth.clone(), market_url: format!("http://{address}"), market_key: "market-fixture-key".into() }));
        let uri = "/v1/history/aggregates/candles?instrumentId=3&timeframe=1M&afterUnix=120&snapshotEpoch=e&snapshotRevision=2";
        let denied = app.clone().oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        let (token, _) = auth.issue_session(crate::auth::now_ms());
        let denied = app.clone().oneshot(Request::builder().method("PUT").uri("/v1/history/aggregates/targets/3")
            .header("cookie", format!("platform_session={token}")).body(Body::from("{\"enabled\":true}")).unwrap()).await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN, "cookie mutations retain Origin/CSRF guard");
        let response = app.clone().oneshot(Request::builder().uri(uri).header("x-api-key", "test-key").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["error"], "aggregate_snapshot_changed");
        let response = app.oneshot(Request::builder().method("POST").uri("/v1/history/aggregates/jobs")
            .header("x-api-key", "test-key").body(Body::from("{\"idempotencyKey\":\"same-command\"}")).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["job"]["id"], "saved-job");
        fixture_task.abort();
        pool.close().await;
    }

    #[test]
    fn current_algorithm_registry_is_complete_and_versioned() {
        use setups_domain::RecommendationDirection::{Long, Short};
        let expected = [
            ("price_volume_spike", "1.1.1", &[Short, Long][..]),
            ("price_drop_volume_spike", "1.1.1", &[Short, Long][..]),
            ("resistance_short", "1.0.0", &[Short][..]),
            ("triangles_bullish", "1", &[Long][..]),
            ("triangles_bearish", "1", &[Short][..]),
        ];
        let mut seen = HashSet::new();
        for identity in parameter_metadata::actual_algorithms() {
            let id = identity.algorithm_id;
            assert!(seen.insert(id), "duplicate {id}");
            let &(_, version, directions) = expected.iter().find(|entry| entry.0 == id).unwrap();
            assert_eq!(identity.version, version);
            assert_eq!(manual_algorithm_version(id), Some(version));
            let (resolved, handler) = resolve_manual(id).unwrap();
            assert_eq!(resolved, identity);
            match handler {
                ManualAdmission::Numeric(module) => {
                    assert_eq!(module.parameters.algorithm_id, id);
                    assert_eq!(module.parameters.algorithm_version, version);
                    assert!(manual_executor(id).is_some());
                }
                ManualAdmission::ResistanceV1(_) => {
                    assert_eq!(identity, RESISTANCE_SHORT_IDENTITY);
                    assert!(manual_executor(id).is_some());
                }
                ManualAdmission::Triangles(_) => assert_eq!(parameter_metadata::algorithm_direction(id), Some(directions[0])),
                ManualAdmission::Unsupported => panic!("missing manual admission for {id}"),
            }
            let schema = parameter_metadata::algorithm_description(id, version).unwrap();
            assert_eq!(schema.identity, identity);
            assert!(parameter_metadata::algorithm_description(id, "unknown").is_none());
            let defaults = schema.defaults();
            assert_eq!(schema.decode(defaults.clone()).unwrap(), defaults);
            let fields = (schema.fields)();
            assert!(!fields.as_array().unwrap().is_empty());
            let card = if let Some(entry) = algorithm_registration(id) {
                assert_eq!(entry.identity, identity);
                assert_eq!(entry.study_directions, directions);
                assert!(schema.directional_metadata().is_none());
                algorithm_dto(id, None)
            } else {
                let card = directional_card(identity, None).unwrap();
                assert_eq!(card["params"], defaults);
                assert_eq!(card["fields"], fields);
                assert_eq!(parameter_metadata::algorithm_direction(id), Some(directions[0]));
                card
            };
            assert_eq!(card["version"], version);
            assert_eq!(card["studyDirections"], json!(directions));
            assert_eq!(card["continuousSupported"], true, "{id}");
            assert_eq!(card["actualRefreshSupported"], identity != RESISTANCE_SHORT_IDENTITY, "{id}");
        }
        assert_eq!(seen.len(), expected.len());
        assert!(resolve_manual("unknown-algorithm").is_none());
    }

    #[test]
    fn directional_cards_support_both_modes_without_starting_live() {
        for (id, name, direction) in [
            ("triangles_bullish", "Бычьи треугольники", "long"),
            ("triangles_bearish", "Медвежьи треугольники", "short"),
        ] {
            let card = directional_card(directional_identity(id).unwrap(), None).unwrap();
            let geometry = parameter_metadata::algorithm_description(id, "2").unwrap();
            assert_eq!(card["geometryDraft"]["params"], geometry.defaults());
            assert_eq!(card["geometryDraft"]["fields"], (geometry.fields)());
            assert_eq!(card["geometryDraft"]["version"], "2");
            assert!(card["params"].get("minQuality").is_none());
            let fixed_update = |params| algorithm_update_value(id, AlgorithmUpdateBody {
                fixed_analytics: None,
                params: Some(params), enabled: None, external_name: None, algorithm_version: None,
            });
            assert_eq!(fixed_update(card["params"].clone()).unwrap()["params"], card["params"]);
            assert_eq!(fixed_update(geometry.defaults()), Err("invalid_body"));
            assert_eq!(card["id"], id);
            assert_eq!(card["name"], name);
            assert_eq!(card["externalName"], name);
            assert_eq!(card["studyDirections"], json!([direction]));
            assert_eq!(card["manualOnly"], false);
            assert_eq!(card["continuousSupported"], true);
            assert_eq!(card["actualRefreshSupported"], true);
            assert_eq!(card["manualSupported"], true);
            assert_eq!(card["draftSupported"], true);
            assert_eq!(card["enabled"], false);
            assert_eq!(card["liveSupport"], json!({"fixed":true,"adaptive":true}));
            assert!(!algorithm_ids().any(|entry| entry == id));
            assert!(algorithm_registration(id).is_none());
            assert_eq!(manual_algorithm_version(id), Some("1"));
            assert!(manual_executor(id).is_none());
            assert!(replay_adapter(id).is_none());
            assert!(continuous_adapter(id).is_none());
            assert!(actual_refresh_supported(id).is_none());
        }
    }

    #[test]
    fn directional_cards_require_explicit_boolean_permission() {
        for identity in DIRECTIONAL_ALGORITHMS {
            for value in [json!({}),json!({"enabled":"true"}),json!({"enabled":false}),json!({"enabled":true})] {
                let card = directional_card(identity, Some(value.clone())).unwrap();
                assert_eq!(card["enabled"], value["enabled"] == true);
                assert_eq!(card["liveSupport"], json!({"fixed":true,"adaptive":true}));
            }
        }
    }

    #[test]
    fn triangle_description_does_not_admit_api_operations() {
        let identity = setups_domain::triangles::TRIANGLES_IDENTITY;
        let id = identity.algorithm_id;
        assert!(matches!(resolve_manual(id), Some((legacy, ManualAdmission::Triangles(_))) if legacy == identity));
        assert!(parameter_metadata::algorithm_description(id, identity.version).is_some());
        assert!(!algorithm_ids().any(|entry| entry == id));
        assert!(algorithm_registration(id).is_none());
        assert!(algorithm_version(id).is_none());
        assert!(replay_adapter(id).is_none());
        assert!(manual_study_format(id).is_none());
        assert!(manual_numeric_module(id).is_none());
        assert!(manual_executor(id).is_none());
        assert!(continuous_adapter(id).is_none());
        assert!(actual_refresh_supported(id).is_none());
        assert_eq!(catalog_live_support(id), json!({"fixed":false,"adaptive":false}));
    }

    #[test]
    fn shared_module_registration_is_not_a_default_replay_or_catalog_entry() {
        use setups_detector::replay_test_support::{FIXTURE, SECOND_FIXTURE};
        for module in [&FIXTURE, &SECOND_FIXTURE] {
            let id = module.identity.algorithm_id;
            let entry = ModuleRegistration::find(FIXTURE_MODULES, id).unwrap();
            assert!(std::ptr::eq(entry.replay, module));
            assert!(replay_adapter(id).is_none());
            assert!(!algorithm_ids().any(|listed| listed == id));
        }
        assert!(resolve_manual(FIXTURE.identity.algorithm_id).is_none());
        let id = SECOND_FIXTURE.identity.algorithm_id;
        let Some((identity, ManualAdmission::Numeric(manual))) = resolve_manual(id) else { panic!("missing manual module") };
        assert_eq!(identity, SECOND_FIXTURE.identity);
        assert!(std::ptr::eq(manual, ModuleRegistration::find(FIXTURE_MODULES, id).unwrap().numeric_module().unwrap()));
    }

    #[test]
    fn catalog_and_replay_use_domain_identities_in_existing_order() {
        let expected = [SPIKE_IDENTITY, SPIKE_DROP_IDENTITY, RESISTANCE_SHORT_IDENTITY];
        assert!(algorithm_ids().eq(expected.map(|identity| identity.algorithm_id)));
        for identity in expected {
            let id = identity.algorithm_id;
            assert_eq!(algorithm_dto(id, None)["version"], identity.version);
            assert_eq!(replay_adapter(id).map(|(identity, _)| identity), Some(identity));
        }
        assert!(replay_adapter("unknown-algorithm").is_none());
        assert!(replay_adapter("manual-numeric-fixture").is_none());
        assert_eq!(algorithm_version("manual-numeric-fixture"), Some("1"));
    }

    #[test]
    fn catalog_declares_live_executor_support_independently_of_settings() {
        for (id, default_enabled) in [
            (SPIKE_ALGORITHM_ID, true),
            (SPIKE_DROP_ALGORITHM_ID, true),
            (RESISTANCE_SHORT_ALGORITHM_ID, false),
        ] {
            assert_eq!(catalog_live_support(id), json!({"fixed":id != RESISTANCE_SHORT_ALGORITHM_ID,"adaptive":true}));
            assert_eq!(algorithm_dto(id, None)["enabled"], default_enabled);
            assert_eq!(algorithm_dto(id, Some(json!({"enabled":false})))["enabled"], false);
        }
        assert_eq!(catalog_live_support("unknown"), json!({"fixed":false,"adaptive":false}));
    }

    #[test]
    fn algorithm_dto_merges_stored_params_and_respects_enabled() {
        for (id, defaults) in [
            (SPIKE_ALGORITHM_ID, json!(SpikeParams::default())),
            (SPIKE_DROP_ALGORITHM_ID, json!(SpikeDropParams::default())),
        ] {
            let dto = algorithm_dto(id, None);
            assert_eq!(dto["studyDirections"], json!(["short", "long"]));
            assert_eq!(dto["params"], defaults);
        }
        let stored = json!({ "params": { "priceGrowthPct": "20" }, "enabled": false });
        let dto = algorithm_dto(SPIKE_ALGORITHM_ID, Some(stored));
        assert_eq!(dto["params"]["priceGrowthPct"], json!("20"));
        let defaults = serde_json::to_value(SpikeParams::default()).unwrap();
        assert_eq!(dto["params"]["windowMinutes"], defaults["windowMinutes"]);
        assert_eq!(dto["enabled"], json!(false));
    }

    #[test]
    fn native_controls_dto_uses_all_domain_fields_and_defaults() {
        let dto = algorithm_dto(RESISTANCE_SHORT_ALGORITHM_ID, None);
        assert_eq!(dto["studyDirections"], json!(["short"]));
        assert_eq!(dto["id"], RESISTANCE_SHORT_ALGORITHM_ID);
        assert_eq!(dto["version"], RESISTANCE_SHORT_ALGORITHM_VERSION);
        assert_eq!(dto["params"], json!(ResistanceShortParams::default()));
        assert_eq!(dto["fields"], resistance_short_fields());
        assert_eq!(dto["enabled"], false);
        assert_eq!(dto["externalName"], dto["name"]);
        for legacy_key in ["priceGrowthPct", "priceDropPct", "volumeMultiplier", "baselineLongDays"] {
            assert!(dto["params"].get(legacy_key).is_none());
        }
        let expected = [
            ("approachDistancePct", "/approachDistancePct"),
            ("minScore", "/minScore"),
            ("cooldownMinutes", "/cooldownMinutes"),
            ("requireDivergence", "/requireDivergence"),
            ("pivot.leftMinutes", "/pivot/leftMinutes"),
            ("pivot.rightMinutes", "/pivot/rightMinutes"),
            ("pivot.confirmationMinutes", "/pivot/confirmationMinutes"),
            ("imbalance.timeframes", "/imbalance/timeframes"),
            ("imbalance.minWidthPercent", "/imbalance/minWidthPercent"),
            ("divergenceTimeframes", "/divergenceTimeframes"),
            ("divergence.length", "/divergence/length"),
            ("divergence.leftBars", "/divergence/leftBars"),
            ("divergence.rightBars", "/divergence/rightBars"),
            ("divergence.maxLag", "/divergence/maxLag"),
            ("divergence.maxDistance", "/divergence/maxDistance"),
            ("divergence.minMultiplicity", "/divergence/minMultiplicity"),
        ];
        let fields = dto["fields"].as_array().unwrap();
        assert_eq!(fields.len(), expected.len());
        let mut keys = HashSet::new();
        for (field, (key, pointer)) in fields.iter().zip(expected) {
            assert_eq!(field["key"], key);
            assert_eq!(field["pointer"], pointer);
            assert!(keys.insert(key));
            assert_eq!(dto["params"].pointer(pointer), Some(&field["default"]));
            assert!(field["optimization"]["values"].is_array());
        }
    }

    #[test]
    fn native_controls_partial_dto_preserves_nested_defaults_and_alias() {
        let defaults = json!(ResistanceShortParams::default());
        let dto = algorithm_dto(RESISTANCE_SHORT_ALGORITHM_ID, Some(json!({
            "externalName":"Native alias", "enabled":true,
            "params":{"pivot":{"leftMinutes":30},"requireDivergence":false},
        })));
        assert_eq!(dto["params"]["pivot"]["leftMinutes"], 30);
        assert_eq!(dto["params"]["pivot"]["rightMinutes"], defaults["pivot"]["rightMinutes"]);
        assert_eq!(dto["params"]["pivot"]["confirmationMinutes"], defaults["pivot"]["confirmationMinutes"]);
        assert_eq!(dto["params"]["requireDivergence"], false);
        assert_eq!(dto["enabled"], true);
        assert_eq!(dto["externalName"], "Native alias");
        assert_ne!(dto["name"], dto["externalName"]);
        serde_json::from_value::<ResistanceShortParams>(dto["params"].clone()).unwrap();
    }

    #[test]
    fn native_controls_updates_preserve_boolean_and_tf_set_wire_types() {
        for require in [false, true] {
            let body = serde_json::from_value(json!({"enabled":false,"params":{
                "requireDivergence":require,
                "pivot":{"leftMinutes":30},
                "imbalance":{"timeframes":["2h","15m"],"minWidthPercent":0.5},
                "divergenceTimeframes":["1M","2m"],
            }})).unwrap();
            let saved = algorithm_update_value(RESISTANCE_SHORT_ALGORITHM_ID, body).unwrap();
            assert_eq!(saved["params"]["requireDivergence"], json!(require));
            assert!(saved["params"]["approachDistancePct"].is_number());
            assert_eq!(saved["params"]["imbalance"]["timeframes"], json!(["15m","2h"]));
            assert_eq!(saved["params"]["divergenceTimeframes"], json!(["2m","1M"]));
            let typed: ResistanceShortParams = serde_json::from_value(saved["params"].clone()).unwrap();
            assert_eq!(saved["params"], json!(typed));
            assert!(saved.get("externalName").is_none());
            assert_eq!(algorithm_dto(RESISTANCE_SHORT_ALGORITHM_ID, Some(saved))["params"], json!(typed));
        }
        let renamed = serde_json::from_value(json!({"externalName":"  Native alias  "})).unwrap();
        assert_eq!(algorithm_update_value(RESISTANCE_SHORT_ALGORITHM_ID, renamed), Ok(json!({"externalName":"Native alias"})));
    }

    #[test]
    fn native_controls_metadata_boolean_and_tf_subsets_match_typed_validation() {
        let metadata = algorithm_fields(RESISTANCE_SHORT_ALGORITHM_ID);
        let fields = metadata.as_array().unwrap();
        let boolean = fields.iter().find(|f| f["key"] == "requireDivergence").unwrap();
        assert_eq!(boolean["type"], "boolean");
        assert_eq!(boolean["wireType"], "boolean");
        assert_eq!(boolean["options"], json!([false,true]));
        for (key, pointer) in [
            ("imbalance.timeframes", "/imbalance/timeframes"),
            ("divergenceTimeframes", "/divergenceTimeframes"),
        ] {
            let field = fields.iter().find(|f| f["key"] == key).unwrap();
            assert_eq!(field["type"], "timeframe_set");
            assert_eq!(field["wireType"], "array");
            assert_eq!(field["minItems"], 1);
            assert_eq!(field["uniqueItems"], true);
            let options = field["options"].as_array().unwrap();
            assert!(!options.is_empty());
            assert_eq!(field["maxItems"], json!(options.len()));
            for timeframe in setups_domain::resistance::ResistanceTimeframe::ALL {
                let option = json!(timeframe);
                let mut params = json!(ResistanceShortParams::default());
                *params.pointer_mut(pointer).unwrap() = json!([option]);
                let body = serde_json::from_value(json!({"params":params})).unwrap();
                assert_eq!(algorithm_update_value(RESISTANCE_SHORT_ALGORITHM_ID, body).is_ok(), options.contains(&option), "metadata/typed validation differ for {key} {option}");
            }
        }
    }

    #[test]
    fn native_controls_reject_invalid_typed_updates_atomically() {
        for params in [
            json!(false), json!([]), json!({"unknown":1}),
            json!({"pivot":[]}), json!({"pivot":[1,1,1]}),
            json!({"imbalance":[]}), json!({"divergence":[]}),
            json!({"approachDistancePct":0}), json!({"approachDistancePct":"1"}),
            json!({"minScore":0}), json!({"minScore":1.5}),
            json!({"cooldownMinutes":10081}),
            json!({"requireDivergence":0}), json!({"requireDivergence":"false"}),
            json!({"pivot":{"leftMinutes":0}}), json!({"pivot":{"confirmationMinutes":1441}}),
            json!({"pivot.leftMinutes":30}),
            json!({"imbalance":{"timeframes":[]}}), json!({"imbalance":{"timeframes":["1m"]}}),
            json!({"imbalance":{"timeframes":["15m","15m"]}}),
            json!({"divergenceTimeframes":[]}), json!({"divergenceTimeframes":["3m"]}),
            json!({"divergence":{"leftBars":0}}), json!({"divergence":{"maxLag":9}}),
            json!({"divergence":{"minMultiplicity":33}}),
        ] {
            let body = serde_json::from_value(json!({"params":params,"enabled":false,"externalName":"Do not partially save"})).unwrap();
            assert_eq!(algorithm_update_value(RESISTANCE_SHORT_ALGORITHM_ID, body), Err("invalid_body"), "accepted {params}");
        }
    }

    #[test]
    fn native_controls_do_not_enter_legacy_numeric_descriptors() {
        assert!(algorithm_ids().any(|id| id == RESISTANCE_SHORT_ALGORITHM_ID));
        assert!(optimization_descriptors(RESISTANCE_SHORT_ALGORITHM_ID).is_none());
        assert!(optimization_descriptors("unknown").is_none());
        let enable = serde_json::from_value(json!({"enabled":true})).unwrap();
        assert_eq!(algorithm_update_value(RESISTANCE_SHORT_ALGORITHM_ID, enable), Err("native_live_unavailable"));
        for id in [SPIKE_ALGORITHM_ID, SPIKE_DROP_ALGORITHM_ID] {
            let descriptors = optimization_descriptors(id).unwrap();
            let fields = algorithm_fields(id);
            assert_eq!(descriptors.len(), fields.as_array().unwrap().len());
            for field in fields.as_array().unwrap() {
                let descriptor = &descriptors[field["key"].as_str().unwrap()];
                assert_eq!(descriptor.min, field["min"]);
                assert_eq!(descriptor.max, field["max"]);
            }
            assert_eq!(algorithm_dto(id, None)["enabled"], true);
        }
    }

    #[tokio::test]
    async fn native_controls_auth_and_invalid_updates_precede_database() {
        use axum::{body::Body, http::Request};
        use sqlx::postgres::PgPoolOptions;
        use tower::ServiceExt;

        let pool = PgPoolOptions::new().max_connections(1).connect_lazy("postgresql://fixture@127.0.0.1:1/unused_test").unwrap();
        let app = controls_router(Arc::new(ControlsState {
            pool:pool.clone(), auth:Arc::new(SessionAuth::new(&["native-controls-test".into()])),
            market_url:"http://127.0.0.1:1".into(), market_key:"unused".into(),
        }));
        let response = app.clone().oneshot(Request::builder().method("PUT")
            .uri(format!("/v1/algorithms/{RESISTANCE_SHORT_ALGORITHM_ID}"))
            .body(Body::from("{}")).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let response = app.clone().oneshot(Request::builder().method("PUT")
            .uri(format!("/v1/algorithms/{RESISTANCE_SHORT_ALGORITHM_ID}"))
            .header("x-api-key","native-controls-test").header("content-type","application/json")
            .body(Body::from(json!({"enabled":true}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap()["error"], "native_live_unavailable");
        let response = app.oneshot(Request::builder().method("PUT")
            .uri(format!("/v1/algorithms/{RESISTANCE_SHORT_ALGORITHM_ID}"))
            .header("x-api-key","native-controls-test").header("content-type","application/json")
            .body(Body::from(json!({"params":{"requireDivergence":"false"}}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        pool.close().await;
    }

    #[test]
    fn algorithm_dto_enabled_defaults_to_true() {
        let dto = algorithm_dto(SPIKE_ALGORITHM_ID, Some(json!({ "params": {} })));
        assert_eq!(dto["enabled"], json!(true));
        let dto = algorithm_dto(SPIKE_ALGORITHM_ID, None);
        assert_eq!(dto["enabled"], json!(true));
    }

    #[test]
    fn fixed_analytics_settings_contract() {
        let update = |id: &str, raw: Value| algorithm_update_value(id,
            serde_json::from_value(json!({"fixedAnalytics":raw})).unwrap());
        for (id, side) in [(SPIKE_ALGORITHM_ID,"short"),(SPIKE_DROP_ALGORITHM_ID,"long"),
            (RESISTANCE_SHORT_ALGORITHM_ID,"short"),("triangles_bullish","long"),("triangles_bearish","short")] {
            let defaults = parameter_metadata::fixed_analytics(id, None).unwrap();
            assert_eq!(defaults, json!({"direction":side,"tpPct":null,"slPct":null,"timeShiftMinutes":0,"priceChangePct":null}));
            let other = if side == "short" { "long" } else { "short" };
            assert_eq!(update(id,json!({"direction":other})).is_ok(), matches!(id,SPIKE_ALGORITHM_ID|SPIKE_DROP_ALGORITHM_ID));
            let patch = update(id,json!({"direction":side,"tpPct":100,"slPct":0.01,"timeShiftMinutes":43200,"priceChangePct":0})).unwrap();
            assert_eq!(patch.as_object().unwrap().len(), 1);
            assert_eq!(patch["fixedAnalytics"]["priceChangePct"], json!(0.0));
            if let Some(identity) = directional_identity(id) {
                for version in ["1", "2"] {
                    let mut saved = patch.clone();
                    saved["algorithmVersion"] = json!(version);
                    saved["params"] = parameter_metadata::algorithm_description(id, version).unwrap().defaults();
                    let card = directional_card(identity, Some(saved.clone())).unwrap();
                    assert_eq!(card["fixedParams"], saved["params"]);
                    assert_eq!(card["fixedAnalytics"], patch["fixedAnalytics"]);
                }
            } else {
                assert_eq!(algorithm_dto(id, Some(patch.clone()))["fixedAnalytics"], patch["fixedAnalytics"]);
            }
        }
        for raw in [Value::Null, json!([]), json!({"tpPct":1}),json!({"slPct":1}),
            json!({"tpPct":0,"slPct":1}),json!({"slPct":101,"tpPct":1}),json!({"timeShiftMinutes":-1}),
            json!({"timeShiftMinutes":43201}),json!({"timeShiftMinutes":0.5}),json!({"priceChangePct":-101}),json!({"priceChangePct":1001})] {
            assert!(update(RESISTANCE_SHORT_ALGORITHM_ID, raw).is_err());
        }
        for gate in [-100,1000] {
            assert!(update(RESISTANCE_SHORT_ALGORITHM_ID, json!({"priceChangePct":gate})).is_ok());
        }
        let legacy = serde_json::from_value(json!({"enabled":false})).unwrap();
        assert_eq!(algorithm_update_value(SPIKE_ALGORITHM_ID,legacy).unwrap(), json!({"enabled":false}));
    }

    #[test]
    fn external_name_is_additive_and_does_not_change_algorithm_identity() {
        let original = algorithm_dto(SPIKE_ALGORITHM_ID, None);
        assert_eq!(original["externalName"], original["name"]);
        let renamed = algorithm_dto(
            SPIKE_ALGORITHM_ID,
            Some(json!({"externalName": "My <strategy>", "enabled": false})),
        );
        assert_eq!(renamed["externalName"], json!("My <strategy>"));
        for key in ["id", "name", "version", "params", "fields"] {
            assert_eq!(renamed[key], original[key], "changed {key}");
        }
        assert_eq!(renamed["enabled"], json!(false));
    }

    #[test]
    fn rename_update_contains_only_the_name() {
        let body = serde_json::from_value(json!({"externalName": "  Strategy  "})).unwrap();
        assert_eq!(
            algorithm_update_value(SPIKE_ALGORITHM_ID, body),
            Ok(json!({"externalName": "Strategy"})),
        );
    }

    #[test]
    fn external_name_validation_is_bounded_plain_text() {
        for name in [String::new(), "   ".into(), "a\nb".into(), "x".repeat(121)] {
            let body = serde_json::from_value(json!({"externalName": name})).unwrap();
            assert_eq!(
                algorithm_update_value(SPIKE_ALGORITHM_ID, body),
                Err("invalid_external_name"),
            );
        }
        let name = "Ж".repeat(120);
        let body = serde_json::from_value(json!({"externalName": name})).unwrap();
        assert_eq!(
            algorithm_update_value(SPIKE_ALGORITHM_ID, body).unwrap()["externalName"],
            json!(name),
        );
    }

    #[test]
    fn parameter_save_does_not_overwrite_external_name() {
        for (id, defaults) in [
            (SPIKE_ALGORITHM_ID, json!(SpikeParams::default())),
            (SPIKE_DROP_ALGORITHM_ID, json!(SpikeDropParams::default())),
        ] {
            let body = serde_json::from_value(json!({"params": defaults, "enabled": false})).unwrap();
            let value = algorithm_update_value(id, body).unwrap();
            assert_eq!(value, json!({"params": defaults, "enabled": false}));

            let mut raw = defaults;
            raw["windowMinutes"] = json!("invalid");
            let body = serde_json::from_value(json!({"params": raw})).unwrap();
            assert_eq!(algorithm_update_value(id, body), Err("invalid_body"));

            raw["windowMinutes"] = json!(5);
            raw["volumeMultiplier"] = json!("0");
            let body = serde_json::from_value(json!({"params": raw})).unwrap();
            assert_eq!(algorithm_update_value(id, body), Err("Порог вне допустимого диапазона"));
        }
        let empty = serde_json::from_value(json!({})).unwrap();
        assert_eq!(
            algorithm_update_value(SPIKE_ALGORITHM_ID, empty),
            Err("invalid_body")
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL ending in _test with CREATEDB"]
    async fn name_and_fixed_settings_updates_are_independent() {
        use axum::{body::Body, http::Request};
        use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
        use tower::ServiceExt;

        let options: PgConnectOptions = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL required")
            .parse()
            .unwrap();
        assert!(
            options
                .get_database()
                .is_some_and(|name| name.ends_with("_test"))
        );
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options.clone())
            .await
            .unwrap();
        let name = format!(
            "algorithm_name_test_{}_{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        );
        sqlx::query(&format!("create database {name}"))
            .execute(&admin)
            .await
            .unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.database(&name))
            .await
            .unwrap();
        sqlx::query("create table settings (key text primary key, value jsonb not null, updated_at timestamptz not null default now())")
            .execute(&pool).await.unwrap();
        let app = controls_router(Arc::new(ControlsState {
            pool: pool.clone(),
            auth: Arc::new(SessionAuth::new(&["test-key".into()])),
            market_url: "http://127.0.0.1:1".into(),
            market_key: "unused".into(),
        }));
        let send = |body: Value| {
            let app = app.clone();
            async move {
                app.oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(format!("/v1/algorithms/{SPIKE_ALGORITHM_ID}"))
                        .header("x-api-key", "test-key")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };
        let (renamed, configured) = tokio::join!(
            send(json!({"externalName": "Independent alias"})),
            send(json!({"params": SpikeParams::default(), "enabled": false})),
        );
        assert_eq!(renamed.status(), StatusCode::OK);
        assert_eq!(configured.status(), StatusCode::OK);
        let key = format!("algorithm:{SPIKE_ALGORITHM_ID}");
        let saved = settings_get(&pool, &key).await.unwrap().unwrap();
        assert_eq!(saved["externalName"], json!("Independent alias"));
        assert_eq!(saved["params"], json!(SpikeParams::default()));
        assert_eq!(saved["enabled"], json!(false));
        assert_eq!(
            send(json!({"externalName": "a\nb"})).await.status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(settings_get(&pool, &key).await.unwrap().unwrap(), saved);
        let dto = get_algorithm(&pool, SPIKE_ALGORITHM_ID)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dto["externalName"], saved["externalName"]);
        assert_ne!(dto["name"], dto["externalName"]);
        drop(app);
        pool.close().await;
        sqlx::query(&format!("drop database {name}"))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }

    #[test]
    fn algorithm_dto_drop_merges_stored_params_and_field_labels() {
        let stored = json!({ "params": { "priceDropPct": "20" }, "enabled": false });
        let dto = algorithm_dto(SPIKE_DROP_ALGORITHM_ID, Some(stored));
        assert_eq!(dto["params"]["priceDropPct"], json!("20"));
        let defaults = serde_json::to_value(SpikeDropParams::default()).unwrap();
        assert_eq!(dto["params"]["windowMinutes"], defaults["windowMinutes"]);
        assert_eq!(dto["name"], json!("Падение цены и всплеск оборота"));
        assert_eq!(dto["version"], json!(SPIKE_DROP_ALGORITHM_VERSION));
        assert_eq!(dto["enabled"], json!(false));
        let fields = dto["fields"].as_array().expect("fields array");
        let price_field = fields
            .iter()
            .find(|field| field["key"] == "priceDropPct")
            .expect("price drop field");
        assert_eq!(price_field["label"], json!("Падение цены"));
        assert_eq!(price_field["max"], json!(100));
        let window_field = fields
            .iter()
            .find(|field| field["key"] == "windowMinutes")
            .expect("window field");
        assert_eq!(window_field["label"], json!("Окно падения цены и оборота"));
    }

    #[test]
    fn instrument_list_rejects_inactive_and_duplicates() {
        let catalog = vec![
            ("e".into(), "c".into(), "s1".into(), "active".into()),
            ("e".into(), "c".into(), "s2".into(), "inactive".into()),
        ];
        let good = vec![("e".into(), "c".into(), "s1".into())];
        assert!(!instrument_list_invalid(&catalog, "history", &good));
        assert!(!instrument_list_invalid(&catalog, "live", &good));
        assert!(instrument_list_invalid(
            &catalog,
            "live",
            &[("e".into(), "c".into(), "s2".into())]
        ));
        assert!(instrument_list_invalid(
            &catalog,
            "history",
            &[
                ("e".into(), "c".into(), "s1".into()),
                ("e".into(), "c".into(), "s1".into()),
            ]
        ));
    }
}
