use super::{TelegramState, db, error, guard_auth, internal};
use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use setups_domain::telegram_chart::TelegramImageSettings;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_db::{DbError, continuous::ADMIN_OWNER, telegram::routes};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, sync::Arc, time::Duration};

const MAX_CHANNELS: usize = 128;

pub struct RelayError {
    pub status: Option<u16>,
    pub uncertain: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ChannelBody {
    name: String,
    chat_id: Option<String>,
    topic_id: Option<i32>,
    request_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CommandBody {
    request_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RouteBody {
    mode: String,
    channel_ids: Vec<String>,
    image: setups_domain::telegram_chart::TelegramImageSettings,
}

/// Decision 77: the complete per-profile route. `enabled=false` is the explicit
/// "feed only" switch; channels and image settings are still validated so a
/// later re-enable never restores an invalid route.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProfileRouteBody {
    mode: String,
    channel_ids: Vec<String>,
    image: TelegramImageSettings,
    enabled: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RelayChannel {
    id: String,
    name: String,
    telegram_title: String,
    masked_chat_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    topic_id: Option<i32>,
    status: ChannelStatus,
    is_default: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ChannelStatus {
    Ready,
    Unknown,
    Error,
}

fn valid_channel_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.' | b':'))
        && !id
            .strip_prefix('-')
            .is_some_and(|value| value.bytes().all(|c| c.is_ascii_digit()))
}

fn valid_chat_id(id: &str) -> bool {
    id.parse::<i64>()
        .is_ok_and(|value| value < 0 && value.to_string() == id)
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.chars().count() <= 128 && !name.chars().any(char::is_control)
}

fn request_uuid(mut bytes: [u8; 16]) -> String {
    bytes[6] = (bytes[6] & 15) | 0x40;
    bytes[8] = (bytes[8] & 63) | 0x80;
    let hex = u128::from_be_bytes(bytes);
    let hex = format!("{hex:032x}");
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

fn delete_request_id(channel_id: &str) -> String {
    let hash = Sha256::digest(format!("telegram-registry-delete:{channel_id}").as_bytes());
    request_uuid(hash[..16].try_into().expect("SHA-256 contains 16 bytes"))
}

fn validated_snapshot(value: Value) -> Option<Value> {
    let items = value.as_array()?;
    if items.len() > MAX_CHANNELS {
        return None;
    }
    let channels: Vec<RelayChannel> = serde_json::from_value(value).ok()?;
    let mut ids = HashSet::new();
    if channels.iter().any(|channel| {
        !valid_channel_id(&channel.id)
            || channel.topic_id.is_some_and(|id| id <= 1 || channel.is_default)
            || !ids.insert(&channel.id)
            || !valid_name(&channel.name)
            || channel.telegram_title.chars().count() > 256
            || channel.telegram_title.chars().any(char::is_control)
            || !(3..=32).contains(&channel.masked_chat_id.len())
            || !channel.masked_chat_id.contains('*')
            || !channel
                .masked_chat_id
                .bytes()
                .all(|byte| matches!(byte, b'-' | b'*' | b'0'..=b'9'))
    }) || channels.iter().filter(|channel| channel.is_default).count() > 1
    {
        return None;
    }
    serde_json::to_value(channels).ok()
}

fn json_response(value: Value) -> Response {
    ([("cache-control", "no-store")], Json(value)).into_response()
}

pub(super) async fn saved_registry(state: &TelegramState) -> Result<Value, DbError> {
    routes::settings(&state.pool, ADMIN_OWNER).await
}

async fn get_registry(State(state): State<Arc<TelegramState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, false) {
        return response;
    }
    match saved_registry(&state).await {
        Ok(registry) => json_response(registry),
        Err(value) => internal(value),
    }
}

async fn reconcile(state: &TelegramState, command: Option<Value>) -> Response {
    let Ok(_guard) = state.registry.try_lock() else {
        return error(StatusCode::CONFLICT, "telegram_registry_busy");
    };
    let config = match db::get_config(&state.pool).await {
        Ok(config) if !config.endpoint_url.is_empty() => config,
        Ok(_) => return error(StatusCode::CONFLICT, "telegram_relay_not_configured"),
        Err(value) => return internal(value),
    };
    let mutating = command.is_some();
    let snapshot = match tokio::time::timeout(
        Duration::from_secs(13),
        state.transport.channels(&config, command),
    )
    .await
    {
        Ok(Ok(value)) => value,
        Err(_)
        | Ok(Err(RelayError {
            uncertain: true, ..
        })) => {
            return error(StatusCode::BAD_GATEWAY, "telegram_registry_sync_required");
        }
        Ok(Err(failure)) => {
            let status = match failure.status {
                Some(400 | 403 | 422) => StatusCode::UNPROCESSABLE_ENTITY,
                Some(404 | 409) => StatusCode::CONFLICT,
                Some(429) => StatusCode::TOO_MANY_REQUESTS,
                _ => StatusCode::BAD_GATEWAY,
            };
            return error(status, "telegram_relay_registry_unavailable");
        }
    };
    let Some(snapshot) = validated_snapshot(snapshot) else {
        return error(StatusCode::BAD_GATEWAY, "telegram_registry_sync_required");
    };
    match db::get_config(&state.pool).await {
        Ok(current) if current.revision == config.revision => {}
        Ok(_) => return error(StatusCode::CONFLICT, "telegram_relay_settings_stale"),
        Err(value) => return internal(value),
    }
    match routes::sync_channels(&state.pool, ADMIN_OWNER, &snapshot).await {
        Ok(registry) => json_response(registry),
        Err(value) if mutating => {
            let _ = internal(value);
            error(StatusCode::BAD_GATEWAY, "telegram_registry_sync_required")
        }
        Err(value) => internal(value),
    }
}

async fn sync(State(state): State<Arc<TelegramState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    reconcile(&state, None).await
}

async fn save(
    state: &TelegramState,
    id: Option<String>,
    body: Result<Json<ChannelBody>, JsonRejection>,
) -> Response {
    let Ok(Json(body)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_channel");
    };
    let name = body.name.trim();
    if !valid_name(name)
        || !db::valid_test_request_id(&body.request_id)
        || id.as_deref().is_some_and(|id| !valid_channel_id(id))
        || (id.is_none() && body.chat_id.is_none())
        || body.topic_id.is_some_and(|topic| topic <= 1 || body.chat_id.is_none())
        || body.chat_id.as_deref().is_some_and(|id| !valid_chat_id(id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_channel");
    }
    let mut command = json!({"action": if id.is_some() { "update" } else { "create" }, "requestId": body.request_id, "name": name});
    if let Some(id) = id {
        command["channelId"] = json!(id);
    }
    if let Some(chat_id) = body.chat_id {
        command["chatId"] = json!(chat_id);
    }
    if let Some(topic_id) = body.topic_id {
        command["topicId"] = json!(topic_id);
    }
    reconcile(state, Some(command)).await
}

async fn create(
    State(state): State<Arc<TelegramState>>,
    headers: HeaderMap,
    body: Result<Json<ChannelBody>, JsonRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    save(&state, None, body).await
}

async fn update(
    State(state): State<Arc<TelegramState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Result<Json<ChannelBody>, JsonRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    save(&state, Some(id), body).await
}

async fn delete(
    State(state): State<Arc<TelegramState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    if !valid_channel_id(&id) {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_channel_id");
    }
    // DELETE has no web request body. Stable binding IDs are never reused.
    reconcile(
        &state,
        Some(json!({"action": "delete", "requestId": delete_request_id(&id), "channelId": id})),
    )
    .await
}

async fn probe(
    State(state): State<Arc<TelegramState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Result<Json<CommandBody>, JsonRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    let Ok(Json(body)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_channel_probe");
    };
    if !valid_channel_id(&id) || !db::valid_test_request_id(&body.request_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_channel_probe");
    }
    reconcile(
        &state,
        Some(json!({"action": "probe", "requestId": body.request_id, "channelId": id})),
    )
    .await
}

async fn test(
    State(state): State<Arc<TelegramState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Result<Json<CommandBody>, JsonRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    let Ok(Json(body)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_channel_test");
    };
    if !valid_channel_id(&id) || !db::valid_test_request_id(&body.request_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_channel_test");
    }
    let Ok(_guard) = state.registry.try_lock() else {
        return error(StatusCode::CONFLICT, "telegram_registry_busy");
    };
    match saved_registry(&state).await {
        Ok(registry)
            if registry["channels"].as_array().is_some_and(|channels| {
                channels
                    .iter()
                    .any(|channel| channel["id"].as_str() == Some(&id))
            }) => {}
        Ok(_) => return error(StatusCode::CONFLICT, "telegram_channel_not_registered"),
        Err(value) => return internal(value),
    }
    if !state.transport.secret_configured() {
        return error(StatusCode::BAD_GATEWAY, "telegram_relay_key_not_configured");
    }
    let config = match db::get_config(&state.pool).await {
        Ok(config) => config,
        Err(value) => return internal(value),
    };
    let attempt = match db::begin_test(&state.pool, config.revision, &body.request_id).await {
        Ok(db::TestAdmission::Admitted(value)) => value,
        Ok(db::TestAdmission::Capacity | db::TestAdmission::RateLimited) => {
            return error(
                StatusCode::TOO_MANY_REQUESTS,
                "telegram_relay_test_rate_limited",
            );
        }
        // The legacy receipt does not know the channel. Never claim a replay
        // succeeded for a possibly different channel, nor send it again.
        Ok(_) => return error(StatusCode::CONFLICT, "telegram_relay_test_not_admitted"),
        Err(value) => return internal(value),
    };
    let result = tokio::time::timeout(
        Duration::from_secs(13),
        state.transport.test_channel(&attempt, &id),
    )
    .await
    .unwrap_or_else(|_| db::TelegramTestResult {
        request_id: attempt.request_id.clone(),
        state: "unknown".into(),
        reason: Some(db::TelegramReason::new(
            "delivery_unconfirmed",
            "Delivery could not be confirmed; it will not be retried automatically.",
        )),
    });
    match db::record_test(&state.pool, &attempt, &result).await {
        Ok(true) if result.state == "sent" => json_response(json!(result)),
        Ok(true) if result.state == "error" => error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "telegram_channel_test_failed",
        ),
        Ok(true) => error(StatusCode::BAD_GATEWAY, "telegram_channel_test_unconfirmed"),
        Ok(false) => error(StatusCode::CONFLICT, "telegram_relay_settings_stale"),
        Err(value) => internal(value),
    }
}

async fn route(
    State(state): State<Arc<TelegramState>>,
    Path(algorithm): Path<String>,
    headers: HeaderMap,
    body: Result<Json<RouteBody>, JsonRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    let Ok(Json(body)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_route");
    };
    if !valid_channel_id(&algorithm)
        || !matches!(body.mode.as_str(), "immediate" | "confirmed")
        || body.channel_ids.len() > MAX_CHANNELS
        || body.channel_ids.iter().any(|id| !valid_channel_id(id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_route");
    }
    let Ok(_guard) = state.registry.try_lock() else {
        return error(StatusCode::CONFLICT, "telegram_registry_busy");
    };
    let mut seen = HashSet::new();
    let ids = body
        .channel_ids
        .into_iter()
        .filter(|id| seen.insert(id.clone()))
        .collect::<Vec<_>>();
    match routes::set_route(&state.pool, ADMIN_OWNER, &algorithm, &ids, &body.mode, &body.image).await {
        Ok(value) => json_response(value),
        Err(DbError::Json(_)) => error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_telegram_route"),
        Err(value) => internal(value),
    }
}

fn profile_target(kind: &str, id: &str) -> Option<(&'static str, i64)> {
    let kind = match kind {
        "adaptive" => "adaptive",
        "manual" => "manual",
        "fixed" => "fixed",
        _ => return None,
    };
    let id = id.parse::<i64>().ok().filter(|id| *id > 0)?;
    Some((kind, id))
}

async fn profile_route(
    State(state): State<Arc<TelegramState>>,
    Path((kind, id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Result<Json<ProfileRouteBody>, JsonRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    let Ok(Json(body)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_route");
    };
    let Some((kind, id)) = profile_target(&kind, &id) else {
        return error(StatusCode::BAD_REQUEST, "invalid_profile_route_target");
    };
    if !matches!(body.mode.as_str(), "immediate" | "confirmed")
        || body.channel_ids.len() > MAX_CHANNELS
        || body.channel_ids.iter().any(|id| !valid_channel_id(id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_telegram_route");
    }
    let Ok(_guard) = state.registry.try_lock() else {
        return error(StatusCode::CONFLICT, "telegram_registry_busy");
    };
    let mut seen = HashSet::new();
    let ids = body
        .channel_ids
        .into_iter()
        .filter(|id| seen.insert(id.clone()))
        .collect::<Vec<_>>();
    match routes::set_profile_route(
        &state.pool,
        ADMIN_OWNER,
        kind,
        id,
        &ids,
        &body.mode,
        &body.image,
        body.enabled,
    )
    .await
    {
        Ok(routes::ProfileRouteOutcome::Saved(value)) => json_response(value),
        Ok(routes::ProfileRouteOutcome::NotFound) => {
            error(StatusCode::NOT_FOUND, "profile_not_found")
        }
        Ok(routes::ProfileRouteOutcome::Invalid(_)) | Err(DbError::Json(_)) => {
            error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_telegram_route")
        }
        Err(value) => internal(value),
    }
}

async fn profile_route_delete(
    State(state): State<Arc<TelegramState>>,
    Path((kind, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    let Some((kind, id)) = profile_target(&kind, &id) else {
        return error(StatusCode::BAD_REQUEST, "invalid_profile_route_target");
    };
    let Ok(_guard) = state.registry.try_lock() else {
        return error(StatusCode::CONFLICT, "telegram_registry_busy");
    };
    match routes::delete_profile_route(&state.pool, ADMIN_OWNER, kind, id).await {
        Ok(routes::ProfileRouteOutcome::Saved(value)) => json_response(value),
        Ok(routes::ProfileRouteOutcome::NotFound) => {
            error(StatusCode::NOT_FOUND, "profile_not_found")
        }
        Ok(routes::ProfileRouteOutcome::Invalid(_)) | Err(DbError::Json(_)) => {
            error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_telegram_route")
        }
        Err(value) => internal(value),
    }
}

async fn deliveries(
    State(state): State<Arc<TelegramState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, false) {
        return response;
    }
    let Ok(id) = id.parse::<i64>() else {
        return error(StatusCode::BAD_REQUEST, "invalid_setup_id");
    };
    if id <= 0 {
        return error(StatusCode::BAD_REQUEST, "invalid_setup_id");
    }
    match routes::deliveries(&state.pool, ADMIN_OWNER, id).await {
        Ok(value) => json_response(value),
        Err(value) => internal(value),
    }
}

pub(super) fn router() -> Router<Arc<TelegramState>> {
    Router::new()
        .route("/v1/telegram/channels", get(get_registry).post(create))
        .route("/v1/telegram/channels/sync", post(sync))
        .route("/v1/telegram/channels/{id}", put(update).delete(delete))
        .route("/v1/telegram/channels/{id}/probe", post(probe))
        .route("/v1/telegram/channels/{id}/test", post(test))
        .route("/v1/telegram/routes/{algorithm}", put(route))
        .route(
            "/v1/telegram/profile-routes/{kind}/{id}",
            put(profile_route).delete(profile_route_delete),
        )
        .route("/v1/telegram/setups/{id}", get(deliveries))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_rejects_raw_fields_wrong_types_and_ambiguous_bindings() {
        let channel = json!({"id":"channel-1", "name":"Main", "telegramTitle":"Example", "maskedChatId":"-100*****6789", "status":"ready", "isDefault":true});
        let snapshot = json!([channel]);
        assert_eq!(validated_snapshot(snapshot.clone()), Some(snapshot));
        let mut topic = channel.clone();
        topic["topicId"] = json!(42);
        assert!(validated_snapshot(json!([topic])).is_none());
        topic["isDefault"] = json!(false);
        assert_eq!(validated_snapshot(json!([topic])), Some(json!([topic])));
        topic["topicId"] = json!(1);
        assert!(validated_snapshot(json!([topic])).is_none());
        assert_eq!(validated_snapshot(json!([])), Some(json!([])));
        let mut raw = channel.clone();
        raw["chatId"] = json!("-100123456789");
        let mut second_default = channel.clone();
        second_default["id"] = json!("channel-2");
        let mut unmasked = channel.clone();
        unmasked["maskedChatId"] = raw["chatId"].clone();
        for invalid in [
            json!([raw]),
            json!([unmasked]),
            json!([channel, channel]),
            json!([channel, second_default]),
            json!(null),
        ] {
            assert!(validated_snapshot(invalid).is_none());
        }
    }

    #[test]
    fn delete_without_browser_request_id_has_stable_channel_scoped_uuid() {
        assert!(db::valid_test_request_id(&delete_request_id("channel-1")));
        assert_eq!(
            delete_request_id("channel-1"),
            delete_request_id("channel-1")
        );
        assert_ne!(
            delete_request_id("channel-1"),
            delete_request_id("channel-2")
        );
    }
}
