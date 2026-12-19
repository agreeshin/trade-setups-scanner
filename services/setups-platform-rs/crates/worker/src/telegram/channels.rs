//! Addressed relay operations reuse the pinned HTTPS session and never fall
//! back to the legacy default recipient.
use super::{
    ClientFailure, Method, RelaySession, SecretKey, SignedReply, bounded_body, nonce,
    response_auth, signing_key,
};
use serde_json::Value;
use setups_db::telegram::{
    TelegramConfig, TelegramReason, TelegramTestAttempt, TelegramTestResult,
};
use setups_relay_protocol::v3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelayFailure {
    pub code: &'static str,
    pub status: Option<u16>,
    pub uncertain: bool,
}

impl From<ClientFailure> for RelayFailure {
    fn from(error: ClientFailure) -> Self {
        Self {
            code: error.code,
            status: None,
            uncertain: error.uncertain,
        }
    }
}

pub struct RelayV3<'key> {
    session: RelaySession<'key>,
    status: v3::RelayStatus,
}

pub fn relay_key() -> Result<SecretKey, RelayFailure> {
    signing_key().map_err(Into::into)
}

impl<'key> RelayV3<'key> {
    pub async fn connect(
        config: &TelegramConfig,
        key: &'key SecretKey,
    ) -> Result<Self, RelayFailure> {
        let session = RelaySession::connect(&config.endpoint_url, key).await?;
        let reply = request(&session, Method::GET, v3::STATUS_PATH, &[], None)
            .await
            .map_err(|error| ClientFailure::before(error.code))?;
        if reply.status != 200 {
            return Err(ClientFailure::before("relay_v3_unavailable").into());
        }
        let status: v3::RelayStatus = serde_json::from_slice(&reply.body)
            .map_err(|_| ClientFailure::before("invalid_relay_v3_status"))?;
        status
            .validate()
            .map_err(|_| ClientFailure::before("invalid_relay_v3_status"))?;
        Ok(Self { session, status })
    }

    async fn channels(
        &self,
        command: &v3::ChannelCommand,
    ) -> Result<Vec<v3::Channel>, RelayFailure> {
        command
            .validate()
            .map_err(|_| ClientFailure::before("invalid_relay_channel_request"))?;
        let body = serde_json::to_vec(command)
            .map_err(|_| ClientFailure::before("invalid_relay_channel_request"))?;
        let reply = request(&self.session, Method::POST, v3::CHANNELS_PATH, &body, None).await?;
        if reply.status != 200 {
            return Err(RelayFailure {
                code: "relay_channel_rejected",
                status: Some(reply.status),
                uncertain: reply.status >= 500,
            });
        }
        channel_response(&reply.body, command.request_id()).map_err(Into::into)
    }

    pub async fn registry(&self, command: Option<Value>) -> Result<Value, RelayFailure> {
        if let Some(command) = command {
            let command = serde_json::from_value(command)
                .map_err(|_| ClientFailure::before("invalid_relay_channel_request"))?;
            self.channels(&command).await?;
        }
        // A replayed mutation may return a historical receipt, not the current
        // registry. Apply only a fresh signed List, never that receipt as state.
        let mut bytes = rand::random::<[u8; 16]>();
        bytes[6] = (bytes[6] & 15) | 0x40;
        bytes[8] = (bytes[8] & 63) | 0x80;
        let hex = format!("{:032x}", u128::from_be_bytes(bytes));
        let id = format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        );
        let channels = self
            .channels(&v3::ChannelCommand::List { request_id: id })
            .await
            .map_err(|mut error| {
                error.uncertain = true;
                error
            })?;
        serde_json::to_value(channels)
            .map_err(|_| ClientFailure::after("invalid_relay_channel_response").into())
    }

    /// `body` is the frozen v3 wire body; retries keep it byte-identical.
    pub async fn send(&self, body: &[u8], expires_at: i64) -> Result<(u16, Vec<u8>), RelayFailure> {
        if !self.status.telegram_ready {
            return Err(ClientFailure::before("telegram_not_ready").into());
        }
        let reply = request(
            &self.session,
            Method::POST,
            v3::MESSAGES_PATH,
            body,
            Some(expires_at),
        )
        .await?;
        Ok((reply.status, reply.body))
    }
}

fn channel_response(body: &[u8], request_id: &str) -> Result<Vec<v3::Channel>, ClientFailure> {
    let response: v3::ChannelsResponse = serde_json::from_slice(body)
        .map_err(|_| ClientFailure::after("invalid_relay_channel_response"))?;
    if response.request_id != request_id || response.encode().is_err() {
        return Err(ClientFailure::after("invalid_relay_channel_response"));
    }
    Ok(response.channels)
}

fn test_response(body: &[u8], delivery_id: &str, channel_id: &str) -> Result<(), ClientFailure> {
    let response: v3::RelayMessageResponse = serde_json::from_slice(body)
        .map_err(|_| ClientFailure::after("invalid_relay_test_response"))?;
    if response.id != delivery_id
        || response.channel_id != channel_id
        || response.validate().is_err()
    {
        return Err(ClientFailure::after("invalid_relay_test_response"));
    }
    Ok(())
}

async fn request(
    session: &RelaySession<'_>,
    method: Method,
    path: &'static str,
    body: &[u8],
    expires_at: Option<i64>,
) -> Result<SignedReply, ClientFailure> {
    if body.len() > v3::MAX_REQUEST_BODY_BYTES {
        return Err(ClientFailure::before("relay_body_too_large"));
    }
    let now = chrono::Utc::now().timestamp();
    if expires_at.is_some_and(|expiry| now > expiry) {
        return Err(ClientFailure::before("expired"));
    }
    let request_nonce = nonce();
    let auth = v3::sign_request(
        session.key,
        method.as_str(),
        path,
        now,
        &request_nonce,
        body,
    )
    .map_err(|_| ClientFailure::before("invalid_relay_request"))?;
    let mut url = session.origin.clone();
    url.set_path(path);
    let is_post = method == Method::POST;
    let mut request = session.client.request(method, url);
    for (name, value) in auth.headers() {
        request = request.header(name, value);
    }
    if is_post {
        request = request
            .header("content-type", "application/json")
            .body(body.to_vec());
    }
    let response = request
        .send()
        .await
        .map_err(|_| ClientFailure::after("relay_transport"))?;
    let status = response.status().as_u16();
    let auth = response_auth(response.headers())?;
    if response
        .content_length()
        .is_some_and(|size| size > v3::MAX_RESPONSE_BODY_BYTES as u64)
    {
        return Err(ClientFailure::after("relay_response_too_large"));
    }
    let body = bounded_body(response.bytes_stream()).await?;
    v3::verify_response(session.key, &request_nonce, status, &auth, &body)
        .map_err(|_| ClientFailure::after("relay_response_auth"))?;
    Ok(SignedReply { status, body })
}

pub async fn test_channel(attempt: &TelegramTestAttempt, channel_id: &str) -> TelegramTestResult {
    let result = async {
        let body = v3::RelayMessage {
            version: v3::VERSION,
            id: attempt.delivery_id.clone(),
            channel_id: channel_id.into(),
            text: "Telegram relay delivery test.".into(),
            entities: Vec::new(),
            expires_at: attempt.expires_at_unix,
            attachment: None,
        }
        .encode(chrono::Utc::now().timestamp())
        .map_err(|_| ClientFailure::before("invalid_relay_test"))?;
        let key = relay_key()?;
        let relay = RelayV3::connect(&attempt.config, &key).await?;
        let (status, reply) = relay.send(&body, attempt.expires_at_unix).await?;
        if status != 200 {
            return Err(RelayFailure {
                code: "relay_channel_test_rejected",
                status: Some(status),
                uncertain: status == 409 || status >= 500,
            });
        }
        test_response(&reply, &attempt.delivery_id, channel_id)?;
        Ok(())
    }
    .await;
    let (state, reason) = match result {
        Ok(()) => ("sent", None),
        Err(RelayFailure {
            uncertain: true, ..
        }) => (
            "unknown",
            Some(TelegramReason::new(
                "delivery_unconfirmed",
                "Delivery could not be confirmed; it will not be retried automatically.",
            )),
        ),
        Err(_) => (
            "error",
            Some(TelegramReason::new(
                "channel_test_failed",
                "The relay did not accept the channel test.",
            )),
        ),
    };
    TelegramTestResult {
        request_id: attempt.request_id.clone(),
        state: state.into(),
        reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_reply_requires_the_request_id_and_only_safe_metadata() {
        let id = "33333333-3333-4333-8333-333333333333";
        let mut reply = serde_json::json!({"version":3,"requestId":id,"channels":[{
            "id":"channel-1","name":"Main","telegramTitle":"Example",
            "maskedChatId":"-100*****6789","status":"ready","isDefault":true
        }]});
        assert_eq!(
            channel_response(&serde_json::to_vec(&reply).unwrap(), id)
                .unwrap()
                .len(),
            1
        );
        assert!(channel_response(&serde_json::to_vec(&reply).unwrap(), "wrong").is_err());
        reply["channels"][0]["chatId"] = serde_json::json!("-100123456789");
        assert!(channel_response(&serde_json::to_vec(&reply).unwrap(), id).is_err());
    }

    #[test]
    fn addressed_test_accepts_only_the_expected_binding_and_delivery_receipt() {
        let receipt = br#"{"version":3,"id":"delivery-1","channelId":"channel-1","outcome":"sent","telegramMessageId":1}"#;
        assert!(test_response(receipt, "delivery-1", "channel-1").is_ok());
        assert!(
            test_response(receipt, "delivery-1", "channel-2")
                .unwrap_err()
                .uncertain
        );
        assert!(
            test_response(receipt, "delivery-2", "channel-1")
                .unwrap_err()
                .uncertain
        );
        let missing = br#"{"version":3,"id":"delivery-1","outcome":"sent"}"#;
        assert!(
            test_response(missing, "delivery-1", "channel-1")
                .unwrap_err()
                .uncertain
        );
    }
}
