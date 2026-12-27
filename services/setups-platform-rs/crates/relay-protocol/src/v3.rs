//! Addressed relay. Authenticate the exact bytes before parsing. The HTTP owner
//! rejects duplicate headers and records nonces; command receipts use requestId,
//! not the transport nonce (which changes on every attempt).
use crate::{ProtocolError, v2};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, fmt};

pub use v2::{
    Attachment, EntityKind, Error, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP,
    HEADER_VERSION, MAX_BODY_BYTES, MAX_CLOCK_SKEW_SECONDS, MAX_REQUEST_BODY_BYTES,
    MAX_RESPONSE_BODY_BYTES, RelayOutcome, RequestAuth, ResponseAuth, SecretKey, TextEntity,
    body_sha256,
};

pub const VERSION: u8 = 3;
pub const VERSION_HEADER_VALUE: &str = "3";
pub const STATUS_PATH: &str = "/v3/status";
pub const MESSAGES_PATH: &str = "/v3/messages";
pub const CHANNELS_PATH: &str = "/v3/channels";
pub const MAX_CHANNELS: usize = 128;
pub const MAX_COMMAND_BYTES: usize = 4096;
pub const LEGACY_CAPABILITIES: [&str; 4] = [v2::CAPABILITY_TEXT, v2::CAPABILITY_TEXT_ENTITIES, v2::CAPABILITY_PHOTO_PNG, "channels"];
pub const CAPABILITIES: [&str; 6] = [
    v2::CAPABILITY_TEXT,
    v2::CAPABILITY_TEXT_ENTITIES,
    v2::CAPABILITY_PHOTO_PNG,
    v2::CAPABILITY_PHOTO_PNG_TALL,
    "channels",
    CAPABILITY_MESSAGE_EDIT,
];
/// The relay can replace a previously sent photo message's media while keeping
/// its caption. Telegram cannot turn a text-only message into a photo; the
/// sender first publishes a photo placeholder with the full caption and then
/// edits that photo to the real chart.
pub const CAPABILITY_MESSAGE_EDIT: &str = "message_edit";
pub const EDIT_MESSAGES_PATH: &str = "/v3/messages/edit";

fn check_version(version: u8) -> Result<(), Error> {
    if version != VERSION {
        return Err(ProtocolError::UnsupportedVersion.into());
    }
    Ok(())
}

pub fn canonical_request(
    version: &str,
    method: &str,
    path: &str,
    timestamp: &str,
    nonce: &str,
    body: &[u8],
) -> Result<Vec<u8>, Error> {
    if version != VERSION_HEADER_VALUE {
        return Err(ProtocolError::UnsupportedVersion.into());
    }
    match (method, path) {
        ("GET", STATUS_PATH) if body.is_empty() => (),
        ("POST", MESSAGES_PATH) => v2::check_body(body, MAX_REQUEST_BODY_BYTES)?,
        ("POST", EDIT_MESSAGES_PATH) => v2::check_body(body, MAX_REQUEST_BODY_BYTES)?,
        ("POST", CHANNELS_PATH) => v2::check_body(body, MAX_COMMAND_BYTES)?,
        _ => return Err(ProtocolError::InvalidRoute.into()),
    }
    crate::parse_timestamp(timestamp)?;
    crate::validate_nonce(nonce)?;
    Ok(format!(
        "{}\n{version}\n{method}\n{path}\n{timestamp}\n{nonce}\n{}",
        crate::REQUEST_DOMAIN,
        body_sha256(body)
    )
    .into_bytes())
}

pub fn sign_request(
    key: &SecretKey,
    method: &str,
    path: &str,
    timestamp: i64,
    nonce: &str,
    body: &[u8],
) -> Result<RequestAuth, Error> {
    let timestamp = timestamp.to_string();
    let bytes = canonical_request(VERSION_HEADER_VALUE, method, path, &timestamp, nonce, body)?;
    Ok(RequestAuth {
        version: VERSION_HEADER_VALUE.into(),
        timestamp,
        nonce: nonce.into(),
        signature: crate::sign(key, &bytes),
    })
}

pub fn verify_request(
    key: &SecretKey,
    method: &str,
    path: &str,
    auth: &RequestAuth,
    body: &[u8],
    now: i64,
) -> Result<(), Error> {
    let bytes = canonical_request(
        &auth.version,
        method,
        path,
        &auth.timestamp,
        &auth.nonce,
        body,
    )?;
    if now < 0 || crate::parse_timestamp(&auth.timestamp)?.abs_diff(now) > MAX_CLOCK_SKEW_SECONDS {
        return Err(ProtocolError::ClockSkew.into());
    }
    Ok(crate::verify(key, &bytes, &auth.signature)?)
}

pub fn canonical_response(
    version: &str,
    request_nonce: &str,
    status: u16,
    body: &[u8],
) -> Result<Vec<u8>, Error> {
    if version != VERSION_HEADER_VALUE {
        return Err(ProtocolError::UnsupportedVersion.into());
    }
    crate::validate_nonce(request_nonce)?;
    if !(100..=599).contains(&status) {
        return Err(ProtocolError::InvalidStatus.into());
    }
    v2::check_body(body, MAX_RESPONSE_BODY_BYTES)?;
    Ok(format!(
        "{}\n{version}\n{request_nonce}\n{status}\n{}",
        crate::RESPONSE_DOMAIN,
        body_sha256(body)
    )
    .into_bytes())
}

pub fn sign_response(
    key: &SecretKey,
    request_nonce: &str,
    status: u16,
    body: &[u8],
) -> Result<ResponseAuth, Error> {
    let bytes = canonical_response(VERSION_HEADER_VALUE, request_nonce, status, body)?;
    Ok(ResponseAuth {
        version: VERSION_HEADER_VALUE.into(),
        nonce: request_nonce.into(),
        signature: crate::sign(key, &bytes),
    })
}

pub fn verify_response(
    key: &SecretKey,
    request_nonce: &str,
    status: u16,
    auth: &ResponseAuth,
    body: &[u8],
) -> Result<(), Error> {
    if auth.nonce != request_nonce {
        return Err(ProtocolError::InvalidNonce.into());
    }
    let bytes = canonical_response(&auth.version, request_nonce, status, body)?;
    Ok(crate::verify(key, &bytes, &auth.signature)?)
}

fn check_channel_id(id: &str) -> Result<(), Error> {
    crate::check_id(id)?;
    if !id
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.' | b':'))
        || id
            .strip_prefix('-')
            .is_some_and(|s| s.bytes().all(|c| c.is_ascii_digit()))
    {
        return Err(ProtocolError::InvalidId.into());
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelayMessage {
    pub version: u8,
    pub id: String,
    pub channel_id: String,
    pub text: String,
    pub entities: Vec<TextEntity>,
    pub expires_at: i64,
    #[serde(deserialize_with = "v2::required_attachment")]
    pub attachment: Option<Attachment>,
}
impl fmt::Debug for RelayMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelayMessage")
            .field("version", &self.version)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}
impl RelayMessage {
    pub fn parse(body: &[u8], now: i64) -> Result<Self, Error> {
        v2::check_body(body, MAX_REQUEST_BODY_BYTES)?;
        let value: Self = serde_json::from_slice(body).map_err(|_| ProtocolError::InvalidJson)?;
        value.validate(now)?;
        Ok(value)
    }
    pub fn validate(&self, now: i64) -> Result<(), Error> {
        check_version(self.version)?;
        check_channel_id(&self.channel_id)?;
        v2::validate_content(
            &self.id,
            &self.text,
            &self.entities,
            self.expires_at,
            self.attachment.as_ref(),
            now,
        )
    }
    pub fn validate_expiry(&self, now: i64) -> Result<(), Error> {
        v2::validate_expiry(self.expires_at, now)
    }
    pub fn encode(&self, now: i64) -> Result<Vec<u8>, Error> {
        self.validate(now)?;
        let bytes = serde_json::to_vec(self).map_err(|_| ProtocolError::InvalidJson)?;
        v2::check_body(&bytes, MAX_REQUEST_BODY_BYTES)?;
        Ok(bytes)
    }
}

/// Replace the media of an already sent Telegram message. The original delivery
/// must be a successfully sent photo (normally the immediate placeholder) and
/// `original_hash` must equal the authenticated body hash of that send. The edit
/// keeps the same caption text/entities and the original TTL; it never creates a
/// second message or extends the deadline.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelayEditMessage {
    pub version: u8,
    pub id: String,
    pub original_id: String,
    pub channel_id: String,
    pub original_hash: String,
    pub text: String,
    pub entities: Vec<TextEntity>,
    pub attachment: Attachment,
    pub expires_at: i64,
}
impl fmt::Debug for RelayEditMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelayEditMessage")
            .field("version", &self.version)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}
impl RelayEditMessage {
    pub fn parse(body: &[u8], now: i64) -> Result<Self, Error> {
        v2::check_body(body, MAX_REQUEST_BODY_BYTES)?;
        let value: Self = serde_json::from_slice(body).map_err(|_| ProtocolError::InvalidJson)?;
        value.validate(now)?;
        Ok(value)
    }
    pub fn validate(&self, now: i64) -> Result<(), Error> {
        check_version(self.version)?;
        crate::check_id(&self.id)?;
        crate::check_id(&self.original_id)?;
        check_channel_id(&self.channel_id)?;
        check_hash(&self.original_hash)?;
        v2::validate_content(
            &self.id,
            &self.text,
            &self.entities,
            self.expires_at,
            Some(&self.attachment),
            now,
        )
    }
    pub fn validate_expiry(&self, now: i64) -> Result<(), Error> {
        v2::validate_expiry(self.expires_at, now)
    }
    pub fn encode(&self, now: i64) -> Result<Vec<u8>, Error> {
        self.validate(now)?;
        let bytes = serde_json::to_vec(self).map_err(|_| ProtocolError::InvalidJson)?;
        v2::check_body(&bytes, MAX_REQUEST_BODY_BYTES)?;
        Ok(bytes)
    }
}

fn check_hash(value: &str) -> Result<(), Error> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err(ProtocolError::InvalidId.into());
    }
    Ok(())
}

fn check_request_id(id: &str) -> Result<(), Error> {
    if id.len() != 36
        || !id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => crate::is_lower_hex(b),
        })
    {
        return Err(ProtocolError::InvalidId.into());
    }
    Ok(())
}
fn valid_name(name: &str) -> bool {
    !name.trim().is_empty() && name.chars().count() <= 128 && !name.chars().any(char::is_control)
}

/// No Debug output of submitted names, addresses or other user-supplied values.
#[derive(Serialize, Deserialize)]
#[serde(
    tag = "action",
    rename_all = "lowercase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum ChannelCommand {
    List {
        request_id: String,
    },
    Create {
        request_id: String,
        name: String,
        chat_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        topic_id: Option<i32>,
    },
    Update {
        request_id: String,
        channel_id: String,
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        chat_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        topic_id: Option<i32>,
    },
    Delete {
        request_id: String,
        channel_id: String,
    },
    Probe {
        request_id: String,
        channel_id: String,
    },
}
impl fmt::Debug for ChannelCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ChannelCommand([redacted])")
    }
}
impl ChannelCommand {
    pub fn request_id(&self) -> &str {
        match self {
            Self::List { request_id }
            | Self::Create { request_id, .. }
            | Self::Update { request_id, .. }
            | Self::Delete { request_id, .. }
            | Self::Probe { request_id, .. } => request_id,
        }
    }
    pub fn parse(body: &[u8]) -> Result<Self, Error> {
        v2::check_body(body, MAX_COMMAND_BYTES)?;
        let value: Self = serde_json::from_slice(body).map_err(|_| ProtocolError::InvalidJson)?;
        value.validate()?;
        Ok(value)
    }
    pub fn validate(&self) -> Result<(), Error> {
        check_request_id(self.request_id())?;
        match self {
            Self::Update { channel_id, .. }
            | Self::Delete { channel_id, .. }
            | Self::Probe { channel_id, .. } => check_channel_id(channel_id)?,
            _ => (),
        }
        let (name, chat_id, topic_id) = match self {
            Self::Create { name, chat_id, topic_id, .. } => (name, Some(chat_id), topic_id),
            Self::Update { name, chat_id, topic_id, .. } => (name, chat_id.as_ref(), topic_id),
            _ => return Ok(()),
        };
        if !valid_name(name) {
            return Err(ProtocolError::InvalidText.into());
        }
        if topic_id.is_some_and(|id| id <= 1 || chat_id.is_none()) || chat_id.is_some_and(|id| {
            !id.parse::<i64>()
                .is_ok_and(|n| n < 0 && n.to_string() == *id)
        }) {
            return Err(ProtocolError::InvalidId.into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelStatus {
    Ready,
    Unknown,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Channel {
    pub id: String,
    pub name: String,
    pub telegram_title: String,
    pub masked_chat_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic_id: Option<i32>,
    pub status: ChannelStatus,
    pub is_default: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChannelsResponse {
    pub version: u8,
    pub request_id: String,
    pub channels: Vec<Channel>,
}
impl ChannelsResponse {
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        check_version(self.version)?;
        check_request_id(&self.request_id)?;
        if self.channels.len() > MAX_CHANNELS
            || self.channels.iter().filter(|c| c.is_default).count() > 1
        {
            return Err(ProtocolError::InvalidStatus.into());
        }
        let mut ids = HashSet::new();
        for channel in &self.channels {
            check_channel_id(&channel.id)?;
            let mask = &channel.masked_chat_id;
            if !ids.insert(&channel.id)
                || channel.topic_id.is_some_and(|id| id <= 1 || channel.is_default)
                || !valid_name(&channel.name)
                || channel.telegram_title.chars().count() > 256
                || channel.telegram_title.chars().any(char::is_control)
                || !(3..=32).contains(&mask.len())
                || !mask.contains('*')
                || !mask.bytes().all(|b| matches!(b, b'-' | b'*' | b'0'..=b'9'))
            {
                return Err(ProtocolError::InvalidStatus.into());
            }
        }
        let bytes = serde_json::to_vec(self).map_err(|_| ProtocolError::InvalidJson)?;
        v2::check_body(&bytes, MAX_RESPONSE_BODY_BYTES)?;
        Ok(bytes)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelayStatus {
    pub version: u8,
    pub capabilities: Vec<String>,
    pub telegram_ready: bool,
    pub checked_at: i64,
    pub error: Option<String>,
}
impl RelayStatus {
    pub fn validate(&self) -> Result<(), Error> {
        check_version(self.version)?;
        if (self.capabilities != CAPABILITIES && self.capabilities != LEGACY_CAPABILITIES) || self.checked_at < 0 {
            return Err(ProtocolError::InvalidStatus.into());
        }
        if let Some(error) = &self.error {
            crate::check_error_code(error)?;
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelayMessageResponse {
    pub version: u8,
    pub id: String,
    pub channel_id: String,
    pub outcome: RelayOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub telegram_message_id: Option<i64>,
}
impl RelayMessageResponse {
    pub fn validate(&self) -> Result<(), Error> {
        check_version(self.version)?;
        crate::check_id(&self.id)?;
        check_channel_id(&self.channel_id)?;
        if self.telegram_message_id.is_some_and(|id| id <= 0) {
            return Err(ProtocolError::InvalidStatus.into());
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelayErrorResponse {
    pub version: u8,
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<u32>,
}
impl RelayErrorResponse {
    pub fn validate(&self) -> Result<(), Error> {
        check_version(self.version)?;
        crate::check_error_code(&self.code)?;
        if self
            .retry_after
            .is_some_and(|retry| retry > v2::MAX_RETRY_AFTER_SECONDS)
        {
            return Err(ProtocolError::InvalidRetryAfter.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NONCE: &str = "000102030405060708090a0b0c0d0e0f";
    const UUID: &str = "d380c45e-89aa-49c8-b6d4-7e4d1c0ead15";

    #[test]
    fn authenticated_routes_bind_exact_address_bytes_and_skew() {
        let key = SecretKey::from_bytes([7; 32]);
        let body = br#"{"channelId":"ch1"}"#;
        for (method, path, payload) in [
            ("GET", STATUS_PATH, &[][..]),
            ("POST", MESSAGES_PATH, body),
            ("POST", CHANNELS_PATH, body),
        ] {
            let auth = sign_request(&key, method, path, 100, NONCE, payload).unwrap();
            assert_eq!(auth.version, "3");
            verify_request(&key, method, path, &auth, payload, 160).unwrap();
            assert!(verify_request(&key, method, path, &auth, payload, 161).is_err());
            assert!(
                verify_request(&key, method, path, &auth, br#"{"channelId":"ch2"}"#, 100).is_err()
            );
            assert!(
                verify_request(&key, method, path, &auth, &[payload, b" "].concat(), 100).is_err()
            );
        }
        let auth = sign_request(&key, "POST", MESSAGES_PATH, 100, NONCE, body).unwrap();
        assert!(verify_request(&key, "POST", CHANNELS_PATH, &auth, body, 100).is_err());
        assert!(v2::verify_request(&key, "POST", v2::MESSAGES_PATH, &auth, body, 100).is_err());
        for (method, path) in [
            ("GET", STATUS_PATH),
            ("POST", STATUS_PATH),
            ("GET", CHANNELS_PATH),
            ("POST", "/v3/messages?x"),
            ("POST", v2::MESSAGES_PATH),
        ] {
            assert!(sign_request(&key, method, path, 100, NONCE, body).is_err());
        }
        assert!(
            sign_request(
                &key,
                "POST",
                MESSAGES_PATH,
                100,
                NONCE,
                &vec![0; MAX_BODY_BYTES + 1]
            )
            .is_err()
        );
    }

    #[test]
    fn response_cannot_change_version_nonce_status_or_receipt() {
        let key = SecretKey::from_bytes([7; 32]);
        let body = br#"{"version":3,"id":"test:1","channelId":"ch1","outcome":"duplicate"}"#;
        let receipt: RelayMessageResponse = serde_json::from_slice(body).unwrap();
        receipt.validate().unwrap();
        assert_eq!(receipt.outcome, RelayOutcome::Duplicate);
        let auth = sign_response(&key, NONCE, 200, body).unwrap();
        verify_response(&key, NONCE, 200, &auth, body).unwrap();
        assert!(verify_response(&key, NONCE, 409, &auth, body).is_err());
        assert!(verify_response(&key, NONCE, 200, &auth, b"{}").is_err());
        assert!(verify_response(&key, &"0".repeat(32), 200, &auth, body).is_err());
        assert!(verify_response(&SecretKey::from_bytes([8; 32]), NONCE, 200, &auth, body).is_err());
        let old = v2::sign_response(&key, NONCE, 200, body).unwrap();
        assert!(verify_response(&key, NONCE, 200, &old, body).is_err());
        assert!(
            verify_response(
                &key,
                NONCE,
                200,
                &ResponseAuth {
                    version: "3".into(),
                    ..old
                },
                body
            )
            .is_err()
        );
        assert!(sign_response(&key, NONCE, 200, &vec![0; MAX_RESPONSE_BODY_BYTES + 1]).is_err());
    }

    #[test]
    fn worker_message_requires_registered_address_shape_and_v2_media_rules() {
        let message = json!({"version":3,"id":"test:1","text":"Telegram relay delivery test.","channelId":"ch1","expiresAt":100,"entities":[],"attachment":null});
        let parse = |value: &serde_json::Value| {
            RelayMessage::parse(&serde_json::to_vec(value).unwrap(), 100)
        };
        let parsed = parse(&message).unwrap();
        assert_eq!(
            RelayMessage::parse(&parsed.encode(100).unwrap(), 100).unwrap(),
            parsed
        );
        assert_eq!(
            parsed.validate_expiry(101),
            Err(ProtocolError::Expired.into())
        );
        assert!(!format!("{parsed:?}").contains("delivery test"));
        for key in ["channelId", "attachment", "entities"] {
            let mut bad = message.clone();
            bad.as_object_mut().unwrap().remove(key);
            assert!(parse(&bad).is_err());
        }
        for (key, value) in [
            ("chatId", json!("-100123")),
            ("channelId", json!("-100123")),
            ("channelId", json!("bad/path")),
            ("version", json!(2)),
            ("expiresAt", json!(86401 + 100)),
            ("attachment", json!({"kind":"png","dataBase64":"AAAA"})),
            ("entities", json!([{"type":"bold","offset":0,"length":99}])),
        ] {
            let mut bad = message.clone();
            bad[key] = value;
            assert!(parse(&bad).is_err());
        }
    }

    #[test]
    fn registry_commands_match_platform_and_hide_private_input() {
        for command in [
            json!({"action":"list"}),
            json!({"action":"create","name":"Alerts","chatId":"-100123"}),
            json!({"action":"update","channelId":"ch1","name":"Alerts"}),
            json!({"action":"update","channelId":"ch1","name":"Alerts","chatId":"-100123"}),
            json!({"action":"probe","channelId":"ch1"}),
            json!({"action":"delete","channelId":"ch1"}),
        ] {
            let mut value = command;
            value["requestId"] = json!(UUID);
            let parsed = ChannelCommand::parse(&serde_json::to_vec(&value).unwrap()).unwrap();
            assert_eq!(parsed.request_id(), UUID);
            assert!(!format!("{parsed:?}").contains("-100123"));
            assert_eq!(serde_json::to_value(parsed).unwrap(), value);
        }
        for bad in [
            json!({"action":"list","requestId":"bad"}),
            json!({"action":"list","requestId":UUID,"chatId":"-100123"}),
            json!({"action":"probe","requestId":UUID}),
            json!({"action":"create","requestId":UUID,"name":"Alerts","chatId":"-00100"}),
            json!({"action":"create","requestId":UUID,"name":"Alerts","chatId":"123"}),
            json!({"action":"create","requestId":UUID,"name":"Alerts","chatId":"-100123","token":"secret"}),
        ] {
            assert!(ChannelCommand::parse(&serde_json::to_vec(&bad).unwrap()).is_err());
        }
        assert!(ChannelCommand::parse(&[0; MAX_COMMAND_BYTES + 1]).is_err());
    }

    #[test]
    fn edit_message_requires_exact_original_media_and_ttl() {
        let png = crate::v2::Attachment::from_png(&{
            let mut bytes = Vec::new();
            {
                let mut encoder = png::Encoder::new(&mut bytes, crate::v2::PNG_WIDTH, crate::v2::PNG_STITCHED_HEIGHT);
                encoder.set_color(png::ColorType::Rgb);
                encoder.set_depth(png::BitDepth::Eight);
                let mut writer = encoder.write_header().unwrap();
                writer.write_image_data(&vec![7; 900 * 840 * 3]).unwrap();
            }
            bytes
        })
        .unwrap();
        let edit = RelayEditMessage {
            version: VERSION,
            id: "edit:1".into(),
            original_id: "live:1".into(),
            channel_id: "ch1".into(),
            original_hash: "0".repeat(64),
            text: "caption".into(),
            entities: Vec::new(),
            attachment: png.clone(),
            expires_at: 100,
        };
        assert_eq!(edit.validate(100), Ok(()));
        let parsed = RelayEditMessage::parse(&edit.encode(100).unwrap(), 100).unwrap();
        assert_eq!(parsed.id, edit.id);
        assert_eq!(parsed.original_id, edit.original_id);
        assert!(CAPABILITIES.contains(&CAPABILITY_MESSAGE_EDIT));
        let mut bad = edit.clone();
        bad.original_hash = "short".into();
        assert!(bad.validate(100).is_err());
        let mut bad = edit.clone();
        bad.text = String::new();
        assert!(bad.validate(100).is_err());
        let mut bad = edit.clone();
        bad.expires_at = 99;
        assert!(bad.validate(100).is_err());
        let mut bad = edit.clone();
        bad.attachment = crate::v2::Attachment::Png {
            data_base64: "AAAA".into(),
        };
        assert!(bad.validate(100).is_err());
    }

    #[test]
    fn list_is_masked_unique_and_bounded() {
        let channel = Channel {
            id: "ch1".into(),
            name: "Alerts".into(),
            telegram_title: "News".into(),
            masked_chat_id: "-100*****7890".into(),
            topic_id: None,
            status: ChannelStatus::Ready,
            is_default: true,
        };
        let mut response = ChannelsResponse {
            version: 3,
            request_id: UUID.into(),
            channels: vec![channel.clone()],
        };
        let wire: serde_json::Value = serde_json::from_slice(&response.encode().unwrap()).unwrap();
        assert_eq!(
            wire["channels"][0],
            json!({"id":"ch1","name":"Alerts","telegramTitle":"News","maskedChatId":"-100*****7890","status":"ready","isDefault":true})
        );
        response.channels.push(channel);
        assert!(response.encode().is_err());
        response.channels[1].is_default = false;
        assert!(response.encode().is_err());
        response.channels[1].id = "ch2".into();
        response.channels[1].masked_chat_id = "-1001234567890".into();
        assert!(response.encode().is_err());
    }
}
