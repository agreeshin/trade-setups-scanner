//! Independent, bounded Telegram relay sender. No bot credentials belong here.
use crate::WorkerError;
use futures::{Stream, StreamExt};
use reqwest::{Client, Method, Url, header::HeaderMap};
use setups_db::telegram::{
    self as db, TelegramConfig, TelegramJob, TelegramOutcome, TelegramReason, TelegramStatusUpdate,
    TelegramTestAttempt, TelegramTestResult,
};
use setups_relay_protocol::{v2,v3};
mod addressed;
mod candle;
use setups_relay_protocol::{
    self as protocol, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP, HEADER_VERSION,
    MAX_BODY_BYTES, MESSAGES_PATH, ResponseAuth, SecretKey,
};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use sha2::{Digest, Sha256};
use std::{
    io::Write,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

pub const TELEGRAM_RELAY_KEY_FILE: &str = "TELEGRAM_RELAY_KEY_FILE";
const DNS_TIMEOUT: Duration = Duration::from_secs(2);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_DNS_ADDRESSES: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClientFailure {
    code: &'static str,
    // A failed POST after starting transport is not evidence of no delivery.
    uncertain: bool,
}
impl ClientFailure {
    fn before(code: &'static str) -> Self {
        Self {
            code,
            uncertain: false,
        }
    }
    fn after(code: &'static str) -> Self {
        Self {
            code,
            uncertain: true,
        }
    }
}

fn signing_key() -> Result<SecretKey, ClientFailure> {
    let path = std::env::var_os(TELEGRAM_RELAY_KEY_FILE)
        .ok_or_else(|| ClientFailure::before("key_not_configured"))?;
    SecretKey::from_private_file(path).map_err(|error| ClientFailure::before(error.code()))
}

/// A relay is an HTTPS origin, never an arbitrary URL or a forward proxy.
fn relay_origin(value: &str) -> Result<Url, ClientFailure> {
    if value.len() > 2048 {
        return Err(ClientFailure::before("invalid_relay_origin"));
    }
    let url = Url::parse(value).map_err(|_| ClientFailure::before("invalid_relay_origin"))?;
    let authority = value
        .split_once("://")
        .map(|(_, tail)| tail.split('/').next().unwrap_or(""));
    if url.scheme() != "https"
        || authority.is_none_or(|authority| authority.contains('@'))
        || url.port() == Some(0)
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
        || url.port_or_known_default().is_none()
    {
        return Err(ClientFailure::before("invalid_relay_origin"));
    }
    Ok(url)
}

fn in_v4(address: Ipv4Addr, network: [u8; 4], bits: u32) -> bool {
    u32::from(address) >> (32 - bits) == u32::from(Ipv4Addr::from(network)) >> (32 - bits)
}
fn in_v6(address: Ipv6Addr, network: Ipv6Addr, bits: u32) -> bool {
    u128::from(address) >> (128 - bits) == u128::from(network) >> (128 - bits)
}

/// Conservative public-unicast policy, including mapped IPv6 and cloud metadata.
/// Special-purpose/transition ranges are not supported relay deployment targets.
fn public_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => {
            let forbidden = [
                ([0, 0, 0, 0], 8),
                ([10, 0, 0, 0], 8),
                ([100, 64, 0, 0], 10),
                ([127, 0, 0, 0], 8),
                ([169, 254, 0, 0], 16),
                ([172, 16, 0, 0], 12),
                ([192, 0, 0, 0], 24),
                ([192, 0, 2, 0], 24),
                ([192, 31, 196, 0], 24),
                ([192, 52, 193, 0], 24),
                ([192, 88, 99, 0], 24),
                ([192, 168, 0, 0], 16),
                ([192, 175, 48, 0], 24),
                ([198, 18, 0, 0], 15),
                ([198, 51, 100, 0], 24),
                ([203, 0, 113, 0], 24),
                ([224, 0, 0, 0], 4),
                ([240, 0, 0, 0], 4),
                ([168, 63, 129, 16], 32),
            ];
            !forbidden
                .into_iter()
                .any(|(network, bits)| in_v4(ip, network, bits))
        }
        IpAddr::V6(ip) => {
            // Excludes unspecified, loopback, ULA, link/site-local, multicast,
            // mapped/compatible IPv4, NAT64, and unallocated address space.
            in_v6(ip, Ipv6Addr::new(0x2000, 0, 0, 0, 0, 0, 0, 0), 3)
                && !in_v6(ip, Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 23)
                && !in_v6(ip, Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0), 32)
                && !in_v6(ip, Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16)
                && !in_v6(ip, Ipv6Addr::new(0x2620, 0x4f, 0x8000, 0, 0, 0, 0, 0), 48)
                && !in_v6(ip, Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20)
        }
    }
}

fn checked_addresses(
    addresses: impl IntoIterator<Item = SocketAddr>,
) -> Result<Vec<SocketAddr>, ClientFailure> {
    let mut checked = Vec::new();
    let mut seen = 0;
    for address in addresses {
        seen += 1;
        if seen > MAX_DNS_ADDRESSES {
            return Err(ClientFailure::before("dns_address_limit"));
        }
        if !public_address(address.ip()) {
            return Err(ClientFailure::before("relay_address_forbidden"));
        }
        if !checked.contains(&address) {
            checked.push(address);
        }
    }
    if checked.is_empty() {
        return Err(ClientFailure::before("dns_empty"));
    }
    Ok(checked)
}

struct PinnedRelay {
    origin: Url,
    addresses: Vec<SocketAddr>,
}
impl PinnedRelay {
    async fn resolve(value: &str) -> Result<Self, ClientFailure> {
        let origin = relay_origin(value)?;
        let host = origin
            .host_str()
            .ok_or_else(|| ClientFailure::before("invalid_relay_origin"))?;
        let port = origin
            .port_or_known_default()
            .ok_or_else(|| ClientFailure::before("invalid_relay_origin"))?;
        let addresses = if let Ok(ip) = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
        {
            checked_addresses([SocketAddr::new(ip, port)])?
        } else {
            let resolved = tokio::time::timeout(DNS_TIMEOUT, tokio::net::lookup_host((host, port)))
                .await
                .map_err(|_| ClientFailure::before("dns_timeout"))?
                .map_err(|_| ClientFailure::before("dns_failed"))?;
            checked_addresses(resolved)?
        };
        Ok(Self { origin, addresses })
    }
    fn client(&self) -> Result<Client, ClientFailure> {
        let host = self
            .origin
            .host_str()
            .ok_or_else(|| ClientFailure::before("invalid_relay_origin"))?;
        Client::builder()
            .https_only(true)
            .http1_only()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(HTTP_TIMEOUT)
            .pool_max_idle_per_host(1)
            .pool_idle_timeout(Duration::from_secs(5))
            // Validate ALL answers, but pin ONE IP for the authenticated empty
            // challenge and subsequent text POST. No fallback to an unproved
            // address, even if several public DNS answers were returned.
            .resolve_to_addrs(host, &self.addresses[..1])
            .build()
            .map_err(|_| ClientFailure::before("relay_client_unavailable"))
    }
}

fn nonce() -> String {
    rand::random::<[u8; 16]>()
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn single_header(headers: &HeaderMap, name: &'static str) -> Result<String, ClientFailure> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .ok_or_else(|| ClientFailure::after("relay_response_auth"))?;
    if values.next().is_some() {
        return Err(ClientFailure::after("relay_response_auth"));
    }
    value
        .to_str()
        .map(str::to_owned)
        .map_err(|_| ClientFailure::after("relay_response_auth"))
}
fn response_auth(headers: &HeaderMap) -> Result<ResponseAuth, ClientFailure> {
    if headers.get_all(HEADER_TIMESTAMP).iter().count() > 1 {
        return Err(ClientFailure::after("relay_response_auth"));
    }
    Ok(ResponseAuth {
        version: single_header(headers, HEADER_VERSION)?,
        nonce: single_header(headers, HEADER_NONCE)?,
        signature: single_header(headers, HEADER_SIGNATURE)?,
    })
}
async fn bounded_body<S, B, E>(stream: S) -> Result<Vec<u8>, ClientFailure>
where
    S: Stream<Item = Result<B, E>>,
    B: AsRef<[u8]>,
{
    futures::pin_mut!(stream);
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| ClientFailure::after("relay_response_transport"))?;
        if body
            .len()
            .checked_add(chunk.as_ref().len())
            .is_none_or(|size| size > MAX_BODY_BYTES)
        {
            return Err(ClientFailure::after("relay_response_too_large"));
        }
        body.extend_from_slice(chunk.as_ref());
    }
    Ok(body)
}

struct SignedReply {
    status: u16,
    body: Vec<u8>,
}

/// One short-lived client/IP per attempt, shared by the empty challenge and POST.
struct RelaySession<'key> {
    origin: Url,
    client: Client,
    key: &'key SecretKey,
}
struct AuthenticatedRelay<'a, 'key> {
    session: &'a RelaySession<'key>,
    status: protocol::RelayStatus,
}
impl<'key> RelaySession<'key> {
    async fn connect(origin: &str, key: &'key SecretKey) -> Result<Self, ClientFailure> {
        let relay = PinnedRelay::resolve(origin).await?;
        let client = relay.client()?;
        Ok(Self {
            origin: relay.origin,
            client,
            key,
        })
    }
    async fn authenticate(&self) -> Result<AuthenticatedRelay<'_, 'key>, ClientFailure> {
        let reply = self
            .request(Method::GET, protocol::STATUS_PATH, &[], None)
            .await
            .map_err(|error| ClientFailure::before(error.code))?;
        if reply.status != 200 {
            return Err(ClientFailure::before("relay_status_unavailable"));
        }
        let status: protocol::RelayStatus = serde_json::from_slice(&reply.body)
            .map_err(|_| ClientFailure::before("invalid_relay_status"))?;
        status
            .validate()
            .map_err(|_| ClientFailure::before("invalid_relay_status"))?;
        Ok(AuthenticatedRelay {
            session: self,
            status,
        })
    }
    async fn authenticate_v2(&self) -> Result<AuthenticatedRelayV2<'_, 'key>, ClientFailure> {
        let reply = self
            .request(Method::GET, v2::STATUS_PATH, &[], None)
            .await
            .map_err(|error| ClientFailure::before(error.code))?;
        if reply.status != 200 {
            return Err(ClientFailure::before("relay_v2_unsupported"));
        }
        let status: v2::RelayStatus = serde_json::from_slice(&reply.body)
            .map_err(|_| ClientFailure::before("invalid_relay_v2_status"))?;
        status
            .validate()
            .map_err(|_| ClientFailure::before("invalid_relay_v2_status"))?;
        if !status.capabilities.iter().any(|value| value == "text")
            || !status
                .capabilities
                .iter()
                .any(|value| value == "text_entities")
        {
            return Err(ClientFailure::before("relay_v2_unsupported"));
        }
        Ok(AuthenticatedRelayV2 {
            session: self,
            status,
        })
    }
    async fn request(
        &self,
        method: Method,
        path: &'static str,
        body: &[u8],
        expires_at: Option<i64>,
    ) -> Result<SignedReply, ClientFailure> {
        let is_v2 = matches!(path, v2::STATUS_PATH | v2::MESSAGES_PATH);
        let is_v3 = matches!(path, v3::STATUS_PATH | v3::MESSAGES_PATH | v3::EDIT_MESSAGES_PATH);
        let body_limit = if is_v3 { v3::MAX_REQUEST_BODY_BYTES } else if is_v2 {
            v2::MAX_BODY_BYTES
        } else {
            MAX_BODY_BYTES
        };
        if body.len() > body_limit {
            return Err(ClientFailure::before("relay_body_too_large"));
        }
        let mut url = self.origin.clone();
        url.set_path(path);
        let now = chrono::Utc::now().timestamp();
        // Inclusive Telegram TTL; existing Web Push semantics stay unchanged.
        if expires_at.is_some_and(|expiry| now > expiry) {
            return Err(ClientFailure::before("expired"));
        }
        let nonce = nonce();
        let auth = if is_v3 {
            v3::sign_request(self.key, method.as_str(), path, now, &nonce, body)
                .map_err(|_| ClientFailure::before("invalid_relay_request"))
        } else if is_v2 {
            v2::sign_request(self.key, method.as_str(), path, now, &nonce, body)
                .map_err(|_| ClientFailure::before("invalid_relay_request"))
        } else {
            protocol::sign_request(self.key, method.as_str(), path, now, &nonce, body)
                .map_err(|_| ClientFailure::before("invalid_relay_request"))
        }?;
        let mut request = self.client.request(method, url);
        for (name, value) in auth.headers() {
            request = request.header(name, value);
        }
        if matches!(path, v2::STATUS_PATH | v3::STATUS_PATH) {
            request = request.header(v2::IMAGE_PROBE, "1");
        }
        if matches!(path, MESSAGES_PATH | v2::MESSAGES_PATH | v3::MESSAGES_PATH | v3::EDIT_MESSAGES_PATH) {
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
            .is_some_and(|size| size > MAX_BODY_BYTES as u64)
        {
            return Err(ClientFailure::after("relay_response_too_large"));
        }
        let body = bounded_body(response.bytes_stream()).await?;
        let verified = if is_v3 {
            v3::verify_response(self.key, &nonce, status, &auth, &body)
                .map_err(|_| ClientFailure::after("relay_response_auth"))
        } else if is_v2 {
            v2::verify_response(self.key, &nonce, status, &auth, &body)
                .map_err(|_| ClientFailure::after("relay_response_auth"))
        } else {
            protocol::verify_response(self.key, &nonce, status, &auth, &body)
                .map_err(|_| ClientFailure::after("relay_response_auth"))
        };
        verified?;
        Ok(SignedReply { status, body })
    }
}
struct AuthenticatedRelayV2<'a, 'key> {
    session: &'a RelaySession<'key>,
    status: v2::RelayStatus,
}
impl AuthenticatedRelayV2<'_, '_> {
    async fn post(&self, body: &[u8], expires_at: i64) -> Result<SignedReply, ClientFailure> {
        if !self.status.telegram_ready {
            return Err(ClientFailure::before("telegram_not_ready"));
        }
        // Reached only through a signed empty v2 GET on this same pinned client.
        self.session
            .request(Method::POST, v2::MESSAGES_PATH, body, Some(expires_at))
            .await
    }
}

/// Presentation-only seam: immutable saved metrics belong to the formatter and
/// study artifact owner, never to the relay sender. Owned buffers live for one
/// attempt and are dropped after freeze/send; no global image or payload cache.
#[derive(Clone)]
pub struct TelegramV2Presentation {
    edit_settings: Option<setups_domain::telegram_chart::TelegramImageSettings>,
    pub text: String,
    pub entities: Vec<v2::TextEntity>,
    pub png: Option<Vec<u8>>,
    pub unavailable_reason: Option<&'static str>,
}

struct RenderedV2 {
    body: Vec<u8>,
    diagnostic: Option<TelegramReason>,
}

fn render_v2_message(
    job: &TelegramJob,
    now: i64,
    presentation: TelegramV2Presentation,
    photo_supported: bool,
) -> Result<RenderedV2, ClientFailure> {
    render_v2_message_with_tall(job, now, presentation, photo_supported, true)
}

fn render_v2_message_with_tall(
    job: &TelegramJob,
    now: i64,
    presentation: TelegramV2Presentation,
    photo_supported: bool,
    tall_supported: bool,
) -> Result<RenderedV2, ClientFailure> {
    // Validate full text/entities first. A bad PNG must not turn invalid text
    // into a successful fallback or silently remove required trading terms.
    let mut message = v2::RelayMessage {
        version: v2::VERSION,
        id: job.delivery_id.clone(),
        text: presentation.text,
        entities: presentation.entities,
        expires_at: job.expires_at_unix,
        attachment: None,
    };
    let text_body = message
        .encode(now)
        .map_err(|_| ClientFailure::before("invalid_v2_text"))?;
    // Fixed WATCH is ordinary text, not a missing expected adaptive chart.
    // Only an explicit unavailable reason (or a rejected supplied image) marks
    // a text-only publication as a chart fallback.
    if presentation.png.is_none() && presentation.unavailable_reason.is_none() {
        return Ok(RenderedV2 {
            body: text_body,
            diagnostic: None,
        });
    }
    let mut unavailable = presentation.unavailable_reason.unwrap_or("png_unavailable");
    if let Some(png) = presentation.png {
        if !photo_supported {
            unavailable = "relay_photo_unsupported";
        } else if v2::png_height(&png).is_some_and(|height| height != v2::PNG_HEIGHT)
            && !tall_supported
        {
            unavailable = "relay_photo_unsupported";
        } else if v2::utf16_len(&message.text) > v2::MAX_CAPTION_UTF16_UNITS {
            unavailable = "caption_overflow";
        } else {
            // The shared protocol validates canonical base64, static RGB/RGBA
            // PNG structure, the decoded byte cap and exact 900x320 dimensions.
            // Artifact bytes are not fetched from a URL or re-rendered here.
            match v2::Attachment::from_png(&png) {
                Ok(attachment) => {
                    message.attachment = Some(attachment);
                    if let Ok(body) = message.encode(now) {
                        return Ok(RenderedV2 {
                            body,
                            diagnostic: None,
                        });
                    }
                    unavailable = "png_invalid";
                }
                Err(_) => unavailable = "png_invalid",
            }
        }
    }
    let code = match unavailable {
        "caption_overflow" => "caption_overflow",
        "relay_photo_unsupported" => "relay_photo_unsupported",
        "png_invalid" => "png_invalid",
        "png_identity_mismatch" => "png_identity_mismatch",
        "png_hash_mismatch" => "png_hash_mismatch",
        "png_lookup_unavailable" => "png_lookup_unavailable",
        "png_objective_unavailable" => "png_objective_unavailable",
        "png_native_contract_unavailable" => "png_native_contract_unavailable",
        _ => "png_unavailable",
    };
    Ok(RenderedV2 {
        body: text_body,
        diagnostic: Some(TelegramReason::new(
            code,
            "Chart unavailable; delivery contains one complete formatted text message.",
        )),
    })
}

impl AuthenticatedRelay<'_, '_> {
    async fn post(&self, body: &[u8], expires_at: i64) -> Result<SignedReply, ClientFailure> {
        if !self.status.telegram_ready {
            return Err(ClientFailure::before("telegram_not_ready"));
        }
        // This capability only exists after a valid MAC to an empty GET: a
        // merely valid HTTPS host cannot receive confidential setup/test text.
        self.session
            .request(Method::POST, MESSAGES_PATH, body, Some(expires_at))
            .await
    }
}

trait RelayAccess {
    fn key(&self) -> Result<SecretKey, ClientFailure>;
    async fn connect<'key>(
        &self,
        origin: &str,
        key: &'key SecretKey,
    ) -> Result<RelaySession<'key>, ClientFailure>;
    async fn presentation(
        &self,
        pool: &PgPool,
        job: &TelegramJob,
    ) -> Result<TelegramV2Presentation, ClientFailure> {
        saved_presentation(pool, job).await
    }
}

async fn saved_presentation(
    pool: &PgPool,
    job: &TelegramJob,
) -> Result<TelegramV2Presentation, ClientFailure> {
    saved_presentation_with_lane(pool, job, None, None, None).await
}

async fn saved_presentation_with_lane(
    pool: &PgPool,
    job: &TelegramJob,
    charts: Option<&ChartRenderLane>,
    market: Option<&setups_mdclient::MarketDataClient>,
    catalog: Option<&candle::CatalogCache>,
) -> Result<TelegramV2Presentation, ClientFailure> {
    let settings = if job.wire_version == 3 {
        // Decision 77: the producing profile's override wins over the algorithm.
        db::routes::image_settings_for(pool, &job.owner_id, &job.algorithm_id, job.slot_id, job.fixed_profile_id)
            .await.map_err(|_| ClientFailure::before("image_settings_unavailable"))?
    } else {
        // Legacy deliveries predate channel routes and carry their own presentation.
        setups_domain::telegram_chart::TelegramImageSettings::default()
    };
    let mut presentation = if setups_domain::triangles::manual_triangle_identity(&job.algorithm_id).is_some() {
        addressed::triangle_text(job)?
    } else if job.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID
        || job.payload.get("rawKind").is_some()
    {
        let body = render_message(job, chrono::Utc::now().timestamp())?;
        let message = protocol::RelayMessage::parse(&body, chrono::Utc::now().timestamp())
            .map_err(|_| ClientFailure::before("invalid_saved_payload"))?;
        TelegramV2Presentation {
            edit_settings: None,
            text: message.text,
            entities: Vec::new(),
            png: None,
            unavailable_reason: None,
        }
    } else {
        let body = render_message(job, chrono::Utc::now().timestamp())?;
        let legacy = protocol::RelayMessage::parse(&body, chrono::Utc::now().timestamp())
            .map_err(|_| ClientFailure::before("invalid_saved_payload"))?;
        if job.slot_id.is_some() {
            let instrument = serde_json::from_value(job.payload["instrument"].clone())
                .map_err(|_| ClientFailure::before("invalid_saved_payload"))?;
            let raw = serde_json::from_value(job.payload["raw"].clone())
                .map_err(|_| ClientFailure::before("invalid_saved_payload"))?;
            let current = job.payload["chartPresentation"] == setups_db::study_presentation::PRESENTATION;
            let caption = if current {
                crate::adaptive::recommendation_current_telegram_caption(&instrument,&raw,&job.payload["recommendation"],&job.payload["studyPresentation"])
            } else {
                crate::adaptive::recommendation_telegram_caption(&instrument,&raw,&job.payload["recommendation"])
            }
            .map_err(|_| ClientFailure::before("invalid_saved_payload"))?;
            TelegramV2Presentation {
                edit_settings: None,
                text: caption.text,
                entities: caption.entities,
                png: None,
                unavailable_reason: None,
            }
        } else {
            TelegramV2Presentation {
                edit_settings: None,
                text: legacy.text,
                entities: Vec::new(),
                png: None,
                unavailable_reason: None,
            }
        }
    };
    let remaining = job.expires_at_unix.saturating_sub(chrono::Utc::now().timestamp());
    let budget = Duration::from_secs(remaining.saturating_sub(4).clamp(0, 12) as u64);
    let started = std::time::Instant::now();
    let (png, reason) = match tokio::time::timeout(budget, build_images(pool, job, charts, market, catalog, &settings)).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => (None, Some(error.code)),
        Err(_) => (None, Some("chart_timeout")),
    };
    if settings.candles || reason == Some("chart_timeout") {
        eprintln!("[telegram-chart] job={} remaining_s={} preparation_ms={} result={}", job.id, remaining, started.elapsed().as_millis(), reason.unwrap_or("ready"));
    }
    presentation.png = png;
    presentation.unavailable_reason = reason;
    presentation.edit_settings = is_edit_placeholder(&presentation).then_some(settings);
    Ok(presentation)
}

async fn enqueue_chart_edit(
    pool: &PgPool,
    job: &TelegramJob,
    message_id: i64,
    body: &[u8],
    text: &str,
    entities: &[v2::TextEntity],
    settings: &setups_domain::telegram_chart::TelegramImageSettings,
) -> Result<bool, setups_db::DbError> {
    if settings.delivery_mode != setups_domain::telegram_chart::DeliveryMode::Edit
        || (!settings.expectancy && !settings.candles)
    {
        return Ok(false);
    }
    let original_body_hash = format!("{:x}", Sha256::digest(body));
    let stable = format!(
        "edit:{}",
        &format!("{:x}", Sha256::digest(format!("{}:{original_body_hash}", job.delivery_id)))
            [..48]
    );
    let entities = serde_json::to_value(entities)
        .map_err(|error| setups_db::DbError::Json(error.to_string()))?;
    db::enqueue_edit(
        pool,
        db::EditEnqueue {
            settings_revision: job.settings_revision,
            setup_id: i32::try_from(job.setup_id)
                .map_err(|_| setups_db::DbError::Json("Telegram setup id overflow".into()))?,
            original_delivery_id: &job.delivery_id,
            delivery_id: &stable,
            channel_id: job.channel_id.as_deref().unwrap_or_default(),
            message_id,
            original_body_hash: &original_body_hash,
            text,
            entities: &entities,
            payload: &job.payload,
            settings,
            algorithm_id: &job.algorithm_id,
            owner_id: &job.owner_id,
            endpoint_url: &job.endpoint_url,
            slot_id: job.slot_id,
            fixed_profile_id: job.fixed_profile_id,
            generation_id: job.generation_id,
            config_revision: job.config_revision,
            fixed_config: job.fixed_config.as_ref(),
            raw_close_unix: job.raw_close_unix,
            expires_at_unix: job.expires_at_unix,
        },
    )
    .await
}

async fn build_images(
    pool: &PgPool,
    job: &TelegramJob,
    charts: Option<&ChartRenderLane>,
    market: Option<&setups_mdclient::MarketDataClient>,
    catalog: Option<&candle::CatalogCache>,
    settings: &setups_domain::telegram_chart::TelegramImageSettings,
) -> Result<(Option<Vec<u8>>, Option<&'static str>), ClientFailure> {
    if !settings.expectancy && !settings.candles {
        return Ok((None, None));
    }
    // Telegram cannot turn a text message into a photo. In edit mode the first
    // publication is a photo placeholder carrying the full caption; the real
    // chart replaces it through editMessageMedia from telegram_edit_outbox.
    if settings.delivery_mode == setups_domain::telegram_chart::DeliveryMode::Edit
        && job.wire_version == 3
        && job.channel_id.is_some()
    {
        let png = match charts {
            Some(charts) => charts
                .render(move || {
                    setups_analytics::candle_chart::placeholder_png()
                        .map(Some)
                        .map_err(|_| "placeholder_unavailable")
                })
                .await
                .ok()
                .flatten(),
            None => None,
        };
        // Mark the successful placeholder explicitly. A relay without the
        // edit capability must drop only this placeholder; a real candle PNG
        // in "wait" mode is still a valid tall photo and must be delivered.
        let unavailable = if png.is_some() {
            Some("edit_placeholder")
        } else {
            Some("placeholder_unavailable")
        };
        return Ok((png, unavailable));
    }
    build_real_images(pool, job, charts, market, catalog, settings).await
}

/// True only for the immediate edit-mode placeholder. A real candle chart in
/// "wait" mode has the same 900x520 height but must not be dropped when the
/// relay lacks the edit capability.
fn is_edit_placeholder(presentation: &TelegramV2Presentation) -> bool {
    presentation.unavailable_reason == Some("edit_placeholder")
        && presentation
            .png
            .as_deref()
            .and_then(v2::png_height)
            == Some(v2::PNG_CANDLE_HEIGHT)
}

async fn build_real_images(
    pool: &PgPool,
    job: &TelegramJob,
    charts: Option<&ChartRenderLane>,
    market: Option<&setups_mdclient::MarketDataClient>,
    catalog: Option<&candle::CatalogCache>,
    settings: &setups_domain::telegram_chart::TelegramImageSettings,
) -> Result<(Option<Vec<u8>>, Option<&'static str>), ClientFailure> {
    if !settings.expectancy && !settings.candles {
        return Ok((None, None));
    }
    let fixed_watch = job.slot_id.is_none() && job.payload["recommendation"].is_null();
    let expectancy = if settings.expectancy {
        if fixed_watch {
            // A fixed WATCH has no study artifact and historically sends plain
            // text without a chart-fallback diagnostic.
            Ok(None)
        } else if job.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
            // Native resistance carrier has no expectancy artifact contract;
            // keep the historical diagnostic instead of a generic lookup error.
            Err("png_native_contract_unavailable")
        } else {
            match saved_chart_png(pool, job, charts).await {
                Ok(png) => Ok(png),
                Err(code) => Err(code),
            }
        }
    } else {
        Ok(None)
    };
    let candle = if settings.candles {
        match (charts, market, catalog) {
            (Some(charts), Some(market), Some(catalog)) => {
                candle::render(pool, market, catalog, job, settings, charts)
                    .await
                    .map(Some)
            }
            _ => Err("candle_render_unavailable"),
        }
    } else {
        Ok::<Option<Vec<u8>>, &'static str>(None)
    };
    match (expectancy, candle) {
        (Ok(Some(expectancy)), Ok(Some(candle))) => {
            match charts {
                Some(charts) => charts
                    .render(move || {
                        setups_analytics::candle_chart::stitch_vertical(&candle, &expectancy)
                            .map(Some)
                            .map_err(|_| "stitch_unavailable")
                    })
                    .await
                    .map(|png| (png, None))
                    .map_err(ClientFailure::before),
                None => Ok((Some(candle), Some("stitch_unavailable"))),
            }
        }
        (Ok(expectancy), Ok(Some(candle))) => Ok((Some(candle), expectancy.is_none().then_some("png_unavailable"))),
        (Ok(Some(expectancy)), Ok(None)) => {
            Ok((Some(expectancy), settings.candles.then_some("candle_unavailable")))
        }
        (Ok(None), Ok(None)) => Ok((
            None,
            if !settings.expectancy || fixed_watch {
                None
            } else if settings.candles {
                Some("candle_unavailable")
            } else {
                Some("png_unavailable")
            },
        )),
        (Err(expectancy), Ok(Some(candle))) => Ok((Some(candle), None)),
        (Err(expectancy), Ok(None)) => Ok((None, Some(expectancy))),
        (Ok(Some(expectancy)), Err(_)) => Ok((Some(expectancy), Some("candle_unavailable"))),
        (Ok(None), Err(candle)) => Ok((None, Some(candle))),
        (Err(expectancy), Err(candle)) => Ok((None, Some(if settings.candles { candle } else { expectancy }))),
    }
}

/// Read only the artifact named by this immutable recommendation. All decoded
/// numerical JSON (<=1 MiB) and PNG bytes (<=256 KiB) belong to this one attempt
/// and are released before its result; no current-profile lookup or cache here.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SavedChartPresentation {
    Legacy,
    ObservedV1,
    ObservedV2,
}

async fn saved_chart_png(
    pool: &PgPool,
    job: &TelegramJob,
    charts: Option<&ChartRenderLane>,
) -> Result<Option<Vec<u8>>, &'static str> {
    if job.payload["chartPresentation"]==setups_db::study_presentation::PRESENTATION {
        return saved_current_png(job);
    }
    use setups_domain::{AdaptiveRecommendationSnapshot, expectancy::ExpectancyArtifact};
    let presentation = match job.payload.get("chartPresentation") {
        None => SavedChartPresentation::Legacy, // Preexisting queued payloads retain their exact old contract.
        Some(serde_json::Value::String(value))
            if value == setups_db::continuous::outbox::OBSERVED_CHART_PRESENTATION_V1 =>
        {
            SavedChartPresentation::ObservedV1
        }
        Some(serde_json::Value::String(value))
            if value == setups_db::continuous::outbox::OBSERVED_CHART_PRESENTATION =>
        {
            SavedChartPresentation::ObservedV2
        }
        _ => return Err("png_identity_mismatch"),
    };
    let observed_presentation = presentation != SavedChartPresentation::Legacy;
    let recommendation = &job.payload["recommendation"];
    let saved = &recommendation["expectancy"];
    let Some(id) = saved["artifactId"].as_i64().filter(|id| *id > 0) else {
        return Err("png_unavailable");
    };
    if saved["imageKey"].is_null() {
        return Err("png_unavailable");
    }
    let key: setups_domain::expectancy::ExpectancyImageKey =
        serde_json::from_value(saved["imageKey"].clone()).map_err(|_| "png_identity_mismatch")?;
    let snapshot: AdaptiveRecommendationSnapshot =
        serde_json::from_value(recommendation.clone()).map_err(|_| "png_identity_mismatch")?;
    let fence = ChartSourceFence::from_job(job)?;
    if saved
        .get("objective")
        .is_some_and(|objective| !objective.is_null())
    {
        let charts = charts.ok_or("png_objective_unavailable")?;
        let saved: crate::adaptive::AdaptiveExpectancySnapshot =
            serde_json::from_value(saved.clone()).map_err(|_| "png_identity_mismatch")?;
        let objective = saved.objective.as_ref().ok_or("png_identity_mismatch")?;
        let expected =
            setups_domain::expectancy::ExpectancyObjective::from_recommendation(&snapshot)
                .map_err(|_| "png_identity_mismatch")?;
        let expected_render_version = if presentation == SavedChartPresentation::ObservedV2 {
            setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION
        } else {
            setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION_V1
        };
        if key.render_version != expected_render_version {
            return Err("png_identity_mismatch");
        }
        let value = objective
            .decision_r
            .as_ref()
            .copied()
            .ok_or("png_objective_unavailable")?;
        let overlay = crate::adaptive::ExpectancyOverlayKey::for_objective(
            &key,
            job.raw_close_unix,
            value,
            expected,
            snapshot.provenance.observation_cutoff,
        )
        .map_err(|_| "png_identity_mismatch")?;
        if objective.settings != expected
            || saved.image_key.as_ref() != Some(&key)
            || saved.overlay_key.as_ref() != Some(&overlay)
            || saved.forecast_at_unix != job.raw_close_unix
            || saved.artifact_id != Some(id)
        {
            return Err("png_identity_mismatch");
        }
        let raw = job.raw_close_unix;
        let pool = pool.clone();
        return charts
            .render(move || {
                let mut artifact = tokio::runtime::Handle::current()
                    .block_on(setups_db::expectancy::get(&pool, &fence.owner_id, id))
                    .map_err(|_| "png_lookup_unavailable")?
                    .ok_or("png_objective_unavailable")?;
                let numerical: ExpectancyArtifact =
                    serde_json::from_value(std::mem::take(&mut artifact.numerical_snapshot))
                        .map_err(|_| "png_identity_mismatch")?;
                validate_chart_source(&fence, id, &key, &snapshot, &artifact, &numerical)?;
                let observed = if observed_presentation {
                    tokio::runtime::Handle::current()
                        .block_on(chart_observed(&pool, &fence, id, &numerical))?
                } else {
                    None
                };
                let rendered = match (presentation, observed.as_deref()) {
                    (SavedChartPresentation::ObservedV2, Some(points)) => {
                        setups_analytics::expectancy_chart::render_png_objective_observed_v2(
                            &numerical, expected, raw, value, points,
                        )
                    }
                    (SavedChartPresentation::ObservedV2, None) => {
                        setups_analytics::expectancy_chart::render_png_with_objective_v2(
                            &numerical, expected, raw, value,
                        )
                    }
                    (_, Some(points)) => {
                        setups_analytics::expectancy_chart::render_png_objective_observed(
                            &numerical, expected, raw, value, points,
                        )
                    }
                    (_, None) => setups_analytics::expectancy_chart::render_png_with_objective(
                        &numerical, expected, raw, value,
                    ),
                };
                rendered.map(Some).map_err(|_| "png_objective_unavailable")
            })
            .await;
    }
    if let Some(recipe) = snapshot.forecast {
        let charts = charts.ok_or("png_unavailable")?;
        let saved: crate::adaptive::AdaptiveExpectancySnapshot =
            serde_json::from_value(saved.clone()).map_err(|_| "png_identity_mismatch")?;
        let forecast = saved
            .forecast_r
            .as_ref()
            .copied()
            .ok_or("png_unavailable")?;
        let expected_overlay =
            crate::adaptive::ExpectancyOverlayKey::new(&key, job.raw_close_unix, forecast)
                .map_err(|_| "png_identity_mismatch")?;
        if saved.forecast != Some(recipe)
            || saved.image_key.as_ref() != Some(&key)
            || saved.overlay_key.as_ref() != Some(&expected_overlay)
            || saved.forecast_at_unix != job.raw_close_unix
            || saved.artifact_id != Some(id)
        {
            return Err("png_identity_mismatch");
        }
        let raw_signal_at = job.raw_close_unix;
        let pool = pool.clone();
        // The sole sender-owned lane admits one blocking render. Cancellation
        // drops a waiting closure/buffers; an already running closure keeps its
        // permit until it actually exits, so timeouts cannot multiply work.
        return charts
            .render(move || {
                // The validating DB decode also belongs to this CPU admission,
                // not the async sender or a second concurrently admitted lane.
                let mut artifact = tokio::runtime::Handle::current()
                    .block_on(setups_db::expectancy::get(&pool, &fence.owner_id, id))
                    .map_err(|_| "png_lookup_unavailable")?
                    .ok_or("png_unavailable")?;
                let numerical: ExpectancyArtifact =
                    serde_json::from_value(std::mem::take(&mut artifact.numerical_snapshot))
                        .map_err(|_| "png_identity_mismatch")?;
                validate_chart_source(&fence, id, &key, &snapshot, &artifact, &numerical)?;
                let observed = if observed_presentation {
                    tokio::runtime::Handle::current()
                        .block_on(chart_observed(&pool, &fence, id, &numerical))?
                } else {
                    None
                };
                let rendered = match (presentation, observed.as_deref()) {
                    (SavedChartPresentation::ObservedV2, Some(points)) => {
                        setups_analytics::expectancy_chart::render_png_model_observed_v2(
                            &numerical,
                            raw_signal_at,
                            forecast,
                            points,
                        )
                    }
                    (SavedChartPresentation::ObservedV2, None) => {
                        setups_analytics::expectancy_chart::render_png_with_model_v2(
                            &numerical,
                            raw_signal_at,
                            forecast,
                        )
                    }
                    (_, Some(points)) => {
                        setups_analytics::expectancy_chart::render_png_model_observed(
                            &numerical,
                            raw_signal_at,
                            forecast,
                            points,
                        )
                    }
                    (_, None) => setups_analytics::expectancy_chart::render_png_with_model(
                        &numerical,
                        raw_signal_at,
                        forecast,
                    ),
                };
                rendered.map(Some).map_err(|_| "png_unavailable")
            })
            .await;
    }
    let mut artifact = setups_db::expectancy::get(pool, &job.owner_id, id)
        .await
        .map_err(|_| "png_lookup_unavailable")?
        .ok_or("png_unavailable")?;
    let numerical: ExpectancyArtifact =
        serde_json::from_value(std::mem::take(&mut artifact.numerical_snapshot))
            .map_err(|_| "png_identity_mismatch")?;
    validate_chart_source(&fence, id, &key, &snapshot, &artifact, &numerical)?;
    let observed = if observed_presentation {
        chart_observed(pool, &fence, id, &numerical).await?
    } else {
        None
    };
    if let Some(points) = observed {
        let charts = charts.ok_or("png_unavailable")?;
        // Same immutable generation fields used by the old asset renderer.
        // Render only this unfrozen future message: no version bump, cache
        // rewrite, scanner admission or requeue of historical PNG assets.
        let saved:serde_json::Value=sqlx::query_scalar("select jsonb_strip_nulls(jsonb_build_object('trendMode',g.spec->'trendMode','trendBendDays',g.spec->'trendBendDays','trendBlendLambda',g.spec->'trendBlendLambda')) from study_expectancy_artifacts a left join continuous_generations g on g.id=a.source_generation_id and g.owner_id=a.owner_id where a.id=$1 and a.owner_id=$2")
            .bind(id).bind(&fence.owner_id).fetch_one(pool).await.map_err(|_|"png_lookup_unavailable")?;
        let trend = serde_json::from_value(saved).map_err(|_| "png_identity_mismatch")?;
        return charts
            .render(move || {
                let rendered = if presentation == SavedChartPresentation::ObservedV2 {
                    setups_analytics::expectancy_chart::render_png_trend_observed_v2(
                        &numerical, trend, &points,
                    )
                } else {
                    setups_analytics::expectancy_chart::render_png_trend_observed(
                        &numerical, trend, &points,
                    )
                };
                rendered.map(Some).map_err(|_| "png_unavailable")
            })
            .await;
    }
    let version = key.render_version.to_string();
    let png = setups_db::expectancy::load_png_by_image_key(pool, &job.owner_id, &key)
        .await
        .map_err(|_| "png_lookup_unavailable")?
        .ok_or("png_unavailable")?;
    if png.len() > v2::MAX_PNG_BYTES {
        return Err("png_invalid");
    }
    if !db::chart_png_checksum_matches(pool, &job.owner_id, id, &version, &png)
        .await
        .map_err(|_| "png_lookup_unavailable")?
    {
        return Err("png_hash_mismatch");
    }
    Ok(Some(png))
}

/// New admissions are self-contained. A later refresh, missing DB connection,
/// archive cleanup or disabled render lane cannot change these frozen bytes.
fn saved_current_png(job:&TelegramJob)->Result<Option<Vec<u8>>,&'static str> {
    use base64::{Engine as _,engine::general_purpose::STANDARD};
    use sha2::{Digest,Sha256};
    let current=&job.payload["studyPresentation"];
    if current["status"]!="available" {return Err("png_unavailable");}
    let snapshot=&current["snapshot"];
    if snapshot["studyId"]!=job.payload["recommendation"]["studyId"]
        || setups_db::study_presentation::delivery_generation(current)!=job.generation_id
        || snapshot["observationCutoff"].as_i64().zip(job.payload["recommendation"]["provenance"]["observationCutoff"].as_i64()).is_none_or(|(c,original)|c<original)
        || snapshot["revision"].as_i64().is_none_or(|r|r<=0) {return Err("png_identity_mismatch");}
    let encoded=current["pngBase64"].as_str().ok_or("png_unavailable")?;
    if encoded.len()>v2::MAX_PNG_BYTES.div_ceil(3)*4 {return Err("png_invalid");}
    let png=STANDARD.decode(encoded).map_err(|_|"png_invalid")?;
    if STANDARD.encode(&png)!=encoded || png.len()>v2::MAX_PNG_BYTES {return Err("png_invalid");}
    let hash=format!("{:x}",Sha256::digest(&png));
    if current["pngSha256"].as_str()!=Some(&hash) || snapshot["pngSha256"].as_str()!=Some(&hash) {return Err("png_hash_mismatch");}
    v2::Attachment::from_png(&png).map_err(|_|"png_invalid")?;
    Ok(Some(png))
}

async fn chart_observed(
    pool: &PgPool,
    fence: &ChartSourceFence,
    id: i64,
    numerical: &setups_domain::expectancy::ExpectancyArtifact,
) -> Result<Option<Vec<setups_domain::expectancy::UtcDailyPoint>>, &'static str> {
    let archive = setups_db::study_display::original_observed(
        pool,
        &fence.owner_id,
        fence.study_id,
        Some(id),
        "UTC",
    )
    .await
    .map_err(|error| {
        let message: String = error
            .to_string()
            .chars()
            .take(300)
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        setups_db::diagnostics::emit(
            setups_db::diagnostics::Level::Error,
            "telegram_original_source_invalid",
            serde_json::json!({"studyId":fence.study_id,"artifactId":id,"message":message}),
        );
        "png_identity_mismatch"
    })?;
    archive
        .map(|archive| {
            archive
                .utc_points(numerical.origin_unix)
                .map_err(|_| "png_identity_mismatch")
        })
        .transpose()
}

/// Only bounded scalar source fences cross to the CPU lane, not the job's full
/// recommendation, outbox body or PNG. No live/current-profile lookup occurs.
struct ChartSourceFence {
    owner_id: String,
    generation_id: i64,
    slot_id: i64,
    study_id: i64,
}

impl ChartSourceFence {
    fn from_job(job: &TelegramJob) -> Result<Self, &'static str> {
        let recommendation = &job.payload["recommendation"];
        if recommendation["ownerId"].as_str() != Some(job.owner_id.as_str()) {
            return Err("png_identity_mismatch");
        }
        Ok(Self {
            owner_id: job.owner_id.clone(),
            generation_id: job.generation_id.ok_or("png_identity_mismatch")?,
            slot_id: job.slot_id.ok_or("png_identity_mismatch")?,
            study_id: recommendation["studyId"]
                .as_i64()
                .ok_or("png_identity_mismatch")?,
        })
    }
}

fn validate_chart_source(
    fence: &ChartSourceFence,
    id: i64,
    key: &setups_domain::expectancy::ExpectancyImageKey,
    snapshot: &setups_domain::AdaptiveRecommendationSnapshot,
    artifact: &setups_db::expectancy::Artifact,
    numerical: &setups_domain::expectancy::ExpectancyArtifact,
) -> Result<(), &'static str> {
    // This private adapter only consumes the very same owned snapshot returned
    // by db::get, whose read boundary already validates/rebuilds numerical JSON.
    let identity = &artifact.identity;
    let source = &numerical.source;
    let provenance = &snapshot.provenance;
    if artifact.id != id
        || identity.owner_id != fence.owner_id
        || identity.generation_id != fence.generation_id
        || identity.slot_id != fence.slot_id
        || identity.study_id != fence.study_id
        || identity.calculation_version != key.calculation_version.to_string()
        || identity.tp_pct != snapshot.tp_pct
        || identity.sl_pct != snapshot.sl_pct
        || (
            identity.from_unix,
            identity.to_unix,
            identity.observation_cutoff,
        ) != (
            provenance.from_unix,
            provenance.to_unix,
            provenance.observation_cutoff,
        )
        || setups_db::expectancy::artifact_key(identity).map_err(|_| "png_identity_mismatch")?
            != artifact.key
        || key.derived_snapshot_id != artifact.key
        || numerical.image_key(key.render_version) != *key
        || (key.render_version != setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION
            && key.render_version
                != setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION_V1
            && key.render_version
                != if snapshot.forecast.is_some() {
                    setups_analytics::expectancy_chart::PROBABILITY_RENDER_VERSION
                } else {
                    1
                })
        || source.forecast != snapshot.forecast
        || identity.forecast != snapshot.forecast
        || numerical.calculation_version
            != if snapshot.forecast.is_some() {
                setups_domain::expectancy::EXPECTANCY_MODEL_CALCULATION_VERSION
            } else {
                setups_domain::expectancy::EXPECTANCY_CALCULATION_VERSION
            }
        || source.generation_id.as_deref() != Some(identity.generation_id.to_string().as_str())
        || source.profile_id.as_deref() != Some(identity.slot_id.to_string().as_str())
        || source.provenance != *provenance
        || source.direction != snapshot.direction
        || source.tp_pct != snapshot.tp_pct
        || source.sl_pct != snapshot.sl_pct
        || source.analytics.cluster_enabled != snapshot.cluster_enabled
        || source.analytics.cluster_gap_minutes != snapshot.cluster_gap_minutes
        || source.analytics.time_shift_minutes != snapshot.time_shift_minutes
        || source.analytics.price_change_pct != snapshot.price_change_pct
        || numerical
            .matrix_mean_r
            .as_ref()
            .is_some_and(|value| *value != snapshot.mean_r)
        || numerical
            .selected_cell
            .as_ref()
            .and_then(|cell| cell.raw_r.as_ref())
            .is_some_and(|value| *value != snapshot.raw_r)
        || !numerical
            .daily
            .as_ref()
            .is_some_and(|days| days.iter().any(|day| day.mean_r.is_some()))
    {
        return Err("png_identity_mismatch");
    }
    if let Some(expected) = &identity.outcome_hash {
        let daily = numerical
            .daily
            .as_ref()
            .ok_or("png_identity_mismatch")?
            .iter()
            .map(|p| setups_domain::expectancy::UtcDailyInput {
                day_start_unix: p.day_start_unix,
                row_count: p.row_count,
                tp_count: p.tp_count,
                sl_count: p.sl_count,
                mean_r: p.mean_r,
            })
            .collect::<Vec<_>>();
        if setups_db::expectancy::captured_outcome_hash(&daily)
            .map_err(|_| "png_identity_mismatch")?
            != *expected
        {
            return Err("png_identity_mismatch");
        }
    }
    Ok(())
}

struct ChartRenderLane {
    permit: Arc<tokio::sync::Semaphore>,
}

impl Default for ChartRenderLane {
    fn default() -> Self {
        Self {
            permit: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }
}

impl ChartRenderLane {
    async fn render<T: Send + 'static>(
        &self,
        render: impl FnOnce() -> Result<T, &'static str> + Send + 'static,
    ) -> Result<T, &'static str> {
        let permit = self
            .permit
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| "png_unavailable")?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            render()
        })
        .await
        .map_err(|_| "png_unavailable")?
    }
}

#[derive(Default)]
struct SecureRelayAccess {
    charts: ChartRenderLane,
    market: Option<setups_mdclient::MarketDataClient>,
    catalog: Arc<candle::CatalogCache>,
}
impl SecureRelayAccess {
    fn with_market(market: setups_mdclient::MarketDataClient) -> Self {
        Self {
            market: Some(market),
            ..Self::default()
        }
    }
}
impl RelayAccess for SecureRelayAccess {
    fn key(&self) -> Result<SecretKey, ClientFailure> {
        signing_key()
    }
    async fn connect<'key>(
        &self,
        origin: &str,
        key: &'key SecretKey,
    ) -> Result<RelaySession<'key>, ClientFailure> {
        RelaySession::connect(origin, key).await
    }
    async fn presentation(
        &self,
        pool: &PgPool,
        job: &TelegramJob,
    ) -> Result<TelegramV2Presentation, ClientFailure> {
        saved_presentation_with_lane(
            pool,
            job,
            Some(&self.charts),
            self.market.as_ref(),
            Some(&self.catalog),
        )
        .await
    }
}

/// Local-only key presence/validity check; never resolves DNS or contacts relay.
pub fn key_presence() -> bool {
    signing_key().is_ok()
}

fn reason(code: &str) -> TelegramReason {
    // Only bounded local codes are passed here, never transport errors/URLs.
    TelegramReason::new(code, "Telegram relay operation could not be completed.")
}
fn failed_status(code: &str) -> TelegramStatusUpdate {
    TelegramStatusUpdate {
        relay_authenticated: false,
        telegram_ready: None,
        reason: Some(reason(code)),
    }
}
fn authenticated_status(status: &protocol::RelayStatus) -> TelegramStatusUpdate {
    TelegramStatusUpdate {
        relay_authenticated: true,
        telegram_ready: Some(status.telegram_ready),
        reason: (!status.telegram_ready).then(|| reason("telegram_not_ready")),
    }
}

fn readiness_upstream_code(error: Option<&str>) -> &'static str {
    // Even authenticated, protocol-valid strings must not enter logs verbatim.
    match error {
        Some("telegram_timeout") => "telegram_timeout",
        Some("telegram_unavailable") => "telegram_unavailable",
        Some("telegram_invalid_response") => "telegram_invalid_response",
        Some("telegram_permission_denied") => "telegram_permission_denied",
        Some("telegram_rejected") => "telegram_rejected",
        Some("telegram_rate_limited") => "telegram_rate_limited",
        Some(_) => "other",
        None => "none",
    }
}

fn readiness_diagnostic(
    job: &TelegramJob,
    status: &protocol::RelayStatus,
    observed_unix: i64,
) -> Option<String> {
    if status.telegram_ready {
        return None;
    }
    // Fixed ASCII labels, numeric scalars and static codes fit one <=512-byte
    // line. The temporary string is dropped after this attempt's observation.
    let remaining_s = job.expires_at_unix.saturating_sub(observed_unix);
    let upstream_code = readiness_upstream_code(status.error.as_deref());
    Some(format!(
        "[telegram-delivery] phase=readiness result=unready job={} setup={} attempt={} settings_revision={} signal_unix={} expiry_unix={} observed_unix={} relay_checked_unix={} remaining_s={remaining_s} upstream_code={upstream_code}",
        job.id,
        job.setup_id,
        job.attempts,
        job.settings_revision,
        job.raw_close_unix,
        job.expires_at_unix,
        observed_unix,
        status.checked_at,
    ))
}

/// Transport-only API adapter. Admission and revision-CAS persistence belong to
/// the API's db::begin_probe / db::record_status boundary. Never sends text.
pub async fn probe_telegram_relay(config: &TelegramConfig) -> TelegramStatusUpdate {
    probe_via(config, &SecureRelayAccess::default()).await
}
async fn probe_via(config: &TelegramConfig, access: &impl RelayAccess) -> TelegramStatusUpdate {
    let attempt = async {
        let key = access.key()?;
        let session = access.connect(&config.endpoint_url, &key).await?;
        let authenticated = session.authenticate().await?;
        Ok::<_, ClientFailure>(authenticated_status(&authenticated.status))
    };
    match tokio::time::timeout(Duration::from_secs(8), attempt).await {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => failed_status(error.code),
        Err(_) => failed_status("probe_timeout"),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum DeliveryResult {
    Sent,
    Retry {
        code: &'static str,
        after: Option<u32>,
        uncertain: bool,
    },
    Failed(&'static str),
}
fn classify_reply(reply: SignedReply, expected_id: &str) -> DeliveryResult {
    if reply.status == 200 {
        let parsed = serde_json::from_slice::<protocol::RelayMessageResponse>(&reply.body);
        return match parsed {
            Ok(response) if response.validate().is_ok() && response.id == expected_id => {
                DeliveryResult::Sent
            }
            _ => DeliveryResult::Retry {
                code: "invalid_relay_receipt",
                after: None,
                uncertain: true,
            },
        };
    }
    let error = serde_json::from_slice::<protocol::RelayErrorResponse>(&reply.body)
        .ok()
        .filter(|value| value.validate().is_ok());
    let after = error.as_ref().and_then(|value| value.retry_after);
    match reply.status {
        403 => DeliveryResult::Failed("telegram_permission_denied"),
        400 | 401 | 413 | 422 => DeliveryResult::Failed("relay_message_rejected"),
        409 if error.as_ref().is_some_and(|value| {
            matches!(
                value.code.as_str(),
                "id_conflict"
                    | "id_body_conflict"
                    | "body_conflict"
                    | "receipt_conflict"
                    | "message_conflict"
            )
        }) =>
        {
            DeliveryResult::Failed("relay_message_conflict")
        }
        429 => DeliveryResult::Retry {
            code: "telegram_rate_limited",
            after,
            uncertain: false,
        },
        409 => DeliveryResult::Retry {
            code: "relay_busy",
            after,
            uncertain: true,
        },
        _ => DeliveryResult::Retry {
            code: "relay_unavailable",
            after,
            uncertain: true,
        },
    }
}
fn classify_v2_reply(reply: SignedReply, expected_id: &str) -> DeliveryResult {
    if reply.status == 200 {
        return match serde_json::from_slice::<v2::RelayMessageResponse>(&reply.body) {
            Ok(response) if response.validate().is_ok() && response.id == expected_id => {
                DeliveryResult::Sent
            }
            _ => DeliveryResult::Retry {
                code: "invalid_relay_receipt",
                after: None,
                uncertain: true,
            },
        };
    }
    // Error codes and retry policy are identical, but response version must be
    // validated as v2 before adapting into the unchanged legacy classifier.
    let parsed = serde_json::from_slice::<v2::RelayErrorResponse>(&reply.body)
        .ok()
        .filter(|value| value.validate().is_ok());
    let body = parsed.map(|error| serde_json::json!({"version":1,"code":error.code,"retryAfter":error.retry_after}))
        .and_then(|body| serde_json::to_vec(&body).ok()).unwrap_or_default();
    classify_reply(
        SignedReply {
            status: reply.status,
            body,
        },
        expected_id,
    )
}
fn test_result(
    request_id: &str,
    result: Result<DeliveryResult, ClientFailure>,
) -> TelegramTestResult {
    let (state, code) = match result {
        Ok(DeliveryResult::Sent) => ("sent", None),
        Ok(DeliveryResult::Failed(code)) => ("error", Some(code)),
        Ok(DeliveryResult::Retry {
            code, uncertain, ..
        }) => (if uncertain { "unknown" } else { "error" }, Some(code)),
        Err(error) => (
            if error.uncertain { "unknown" } else { "error" },
            Some(error.code),
        ),
    };
    TelegramTestResult {
        request_id: request_id.into(),
        state: state.into(),
        reason: code.map(reason),
    }
}

/// Exactly one explicit test attempt. Uses the DB's frozen body, ID and expiry;
/// callers own admission/idempotency and record_test's settings-revision fence.
pub async fn test_telegram_relay(attempt: &TelegramTestAttempt) -> TelegramTestResult {
    test_via(attempt, &SecureRelayAccess::default()).await
}
async fn test_via(attempt: &TelegramTestAttempt, access: &impl RelayAccess) -> TelegramTestResult {
    let send = async {
        let message =
            protocol::RelayMessage::parse(&attempt.request_body, chrono::Utc::now().timestamp())
                .map_err(|error| ClientFailure::before(error.code()))?;
        if message.id != attempt.delivery_id || message.expires_at != attempt.expires_at_unix {
            return Err(ClientFailure::before("invalid_test_identity"));
        }
        let key = access.key()?;
        let session = access.connect(&attempt.config.endpoint_url, &key).await?;
        let authenticated = session.authenticate().await?;
        let reply = authenticated
            .post(&attempt.request_body, attempt.expires_at_unix)
            .await?;
        Ok(classify_reply(reply, &attempt.delivery_id))
    };
    let result = tokio::time::timeout(Duration::from_secs(13), send)
        .await
        .unwrap_or_else(|_| Err(ClientFailure::after("delivery_unconfirmed")));
    test_result(&attempt.request_id, result)
}

/// Pure saved-WATCH presentation, also used by the read-only setup detail API.
/// No delivery, clock, settings or current algorithm values are consulted.
pub fn fixed_watch_text(
    symbol: &str,
    name: &str,
    exchange: &str,
    close_unix: i64,
) -> Result<String, &'static str> {
    if name.trim().is_empty()
        || name.chars().count() > 120
        || name.len() > 480
        || name.chars().any(char::is_control)
    {
        return Err("invalid_saved_payload");
    }
    let time = chrono::DateTime::from_timestamp(close_unix, 0).ok_or("invalid_saved_payload")?;
    Ok(format!(
        "WATCH {symbol} · {name}\n{exchange} · {}",
        time.format("%Y-%m-%d %H:%M:%S UTC")
    ))
}

fn render_message(job: &TelegramJob, now: i64) -> Result<Vec<u8>, ClientFailure> {
    if job.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID
        || job.payload.get("rawKind").is_some()
    {
        if job.algorithm_id != setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
            return Err(ClientFailure::before("invalid_saved_payload"));
        }
        let text = resistance_delivery_text(&job.payload, &job.owner_id, job.slot_id,
            job.generation_id, job.config_revision, job.fixed_config.as_ref(), job.raw_close_unix)
            .map_err(ClientFailure::before)?;
        return protocol::RelayMessage { version: protocol::VERSION, id: job.delivery_id.clone(),
            text, expires_at: job.expires_at_unix, attachment: None }.encode(now)
            .map_err(|error| ClientFailure::before(error.code()));
    }
    let instrument: crate::adaptive::AdaptiveInstrument =
        serde_json::from_value(job.payload["instrument"].clone())
            .map_err(|_| ClientFailure::before("invalid_saved_payload"))?;
    let raw: setups_domain::SpikeSetup = serde_json::from_value(job.payload["raw"].clone())
        .map_err(|_| ClientFailure::before("invalid_saved_payload"))?;
    let name = job.payload["externalName"]
        .as_str()
        .filter(|name| {
            !name.trim().is_empty()
                && name.chars().count() <= 120
                && name.len() <= 480
                && !name.chars().any(char::is_control)
        })
        .ok_or_else(|| ClientFailure::before("invalid_saved_payload"))?;
    if raw.close_time_unix != job.raw_close_unix || raw.algorithm_id != job.algorithm_id {
        return Err(ClientFailure::before("invalid_saved_payload"));
    }
    let recommendation = &job.payload["recommendation"];
    let text = if job.slot_id.is_none()
        && job.generation_id.is_none()
        && job.config_revision.is_none()
        && recommendation.is_null()
        && let Some(fence) = &job.fixed_config
    {
        if fence["algorithmVersion"] != raw.algorithm_version
            || fence["params"]
                != serde_json::to_value(&raw.params)
                    .map_err(|_| ClientFailure::before("invalid_saved_payload"))?
        {
            return Err(ClientFailure::before("invalid_saved_payload"));
        }
        let watch = fixed_watch_text(
            &instrument.symbol,
            name,
            &instrument.exchange,
            raw.close_time_unix,
        )
        .map_err(ClientFailure::before)?;
        crate::adaptive::fixed_message(watch, &job.payload, &raw.algorithm_id, raw.close_time_unix, &raw.close_price)
            .map_err(ClientFailure::before)?
    } else if job.slot_id.is_some()
        && job.generation_id.is_some()
        && job.config_revision.is_some()
        && job.fixed_config.is_none()
        && recommendation["externalName"] == job.payload["externalName"]
    {
        crate::adaptive::recommendation_message(&instrument, &raw, recommendation)
            .map_err(|_| ClientFailure::before("invalid_saved_payload"))?
    } else {
        return Err(ClientFailure::before("invalid_saved_payload"));
    };
    protocol::RelayMessage {
        version: protocol::VERSION,
        id: job.delivery_id.clone(),
        text,
        expires_at: job.expires_at_unix,
        attachment: None,
    }
    .encode(now)
    .map_err(|error| ClientFailure::before(error.code()))
}

/// Shared pure native presentation for both channels. Prices remain exact
/// Fixed text; saved native params/evidence are never coerced to SpikeSetup.
pub(crate) fn resistance_delivery_text(
    payload: &serde_json::Value, owner: &str, slot: Option<i64>, generation: Option<i64>,
    revision: Option<i64>, fixed_config: Option<&serde_json::Value>, raw_close: i64,
) -> Result<String, &'static str> {
    use setups_db::resistance_live::Scope;
    use setups_detector::{ResistanceBootstrap, ResistanceShortConsumer, ResistanceShortSetup};
    use setups_domain::{AdaptiveRecommendationSnapshot, RecommendationDirection,
        resistance::{RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION}};
    let bad = "invalid_saved_payload";
    if payload["rawKind"] != setups_db::continuous::outbox::resistance::RAW_KIND
        || payload.get("chartPresentation").is_some() || payload.get("studyPresentation").is_some()
        || serde_json::to_vec(payload).map_err(|_| bad)?.len() > 32768 {
        return Err(bad);
    }
    let raw: ResistanceShortSetup = serde_json::from_value(payload["raw"].clone()).map_err(|_| bad)?;
    let instrument: setups_db::continuous::outbox::resistance::Instrument =
        serde_json::from_value(payload["instrument"].clone()).map_err(|_| bad)?;
    let name = payload["externalName"].as_str().ok_or(bad)?;
    let label = |text: &str, maximum: usize| !text.trim().is_empty() && text.len() <= maximum
        && !text.chars().any(char::is_control);
    let binding = &payload["resistanceContext"];
    let scope: Scope = serde_json::from_value(binding["scope"].clone()).map_err(|_| bad)?;
    let bootstrap: ResistanceBootstrap = serde_json::from_value(binding["bootstrap"].clone()).map_err(|_| bad)?;
    if raw.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID || raw.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
        || raw.close_time_unix != raw_close || raw.open_time_unix < 0 || raw.open_time_unix % 60 != 0
        || raw.open_time_unix.checked_add(60) != Some(raw_close) || raw.close_price.units() <= 0
        || raw.score < raw.params.min_score || raw_close < bootstrap.emission_floor()
        || raw.open_time_unix < raw.identity.source.canonical_start
        || raw.identity.source.venue != instrument.exchange
        || !label(name, 480) || name.chars().count() > 120
        || [&instrument.exchange,&instrument.category,&instrument.symbol].iter()
            .any(|value| !label(value,128) || value.contains('/'))
        || raw.id.len() != 64 || !raw.id.bytes().all(|byte| byte.is_ascii_hexdigit())
        || binding["ownerId"] != owner || binding["instrumentKey"] != format!("{}/{}/{}",instrument.exchange,instrument.category,instrument.symbol)
        || binding["configRevision"].as_i64() != revision
        || payload["observationCutoff"].as_i64().is_none_or(|cutoff| cutoff < raw_close) {
        return Err(bad);
    }
    ResistanceShortConsumer::new(raw.identity.clone(), raw.params.clone(), bootstrap).map_err(|_| bad)?;
    let close = chrono::DateTime::from_timestamp(raw_close,0).ok_or(bad)?;
    let mut text = format!("SHORT {} · {}\n{} · {}\nЦена: {}\nScore: {}",
        instrument.symbol,name,instrument.exchange,close.format("%Y-%m-%d %H:%M:%S UTC"),raw.close_price,raw.score);
    let recommendation = &payload["recommendation"];
    match (slot,generation,revision,fixed_config,&scope) {
        (None,None,None,Some(config),Scope::Fixed { .. }) if recommendation.is_null() => {
            setups_db::telegram::resistance_fixed_fence(owner,raw_close,payload,config).ok_or("native_fixed_fence_missing")?;
            text = crate::adaptive::fixed_message(text, payload, &raw.algorithm_id, raw_close, &raw.close_price.to_string())?;
        }
        (Some(slot),Some(generation),Some(revision),None,Scope::Adaptive { profile_id,generation_id })
            if slot > 0 && generation > 0 && revision > 0 && *profile_id == slot && *generation_id == generation => {
            let saved: AdaptiveRecommendationSnapshot = serde_json::from_value(recommendation.clone()).map_err(|_| bad)?;
            let entry = saved.time_shift_minutes.checked_mul(60).and_then(|shift| raw_close.checked_add(shift)).ok_or(bad)?;
            if saved.direction != RecommendationDirection::Short || saved.time_shift_minutes < 0
                || !saved.tp_pct.is_finite() || saved.tp_pct <= 0.0 || !saved.sl_pct.is_finite() || saved.sl_pct <= 0.0
                || [saved.raw_r,saved.mean_r,saved.robust_score].iter().any(|value| !value.is_finite())
                || saved.price_change_pct.is_some_and(|value| !value.is_finite())
                || saved.provenance.algorithm_id != raw.algorithm_id || saved.provenance.algorithm_version != raw.algorithm_version
                || saved.provenance.observation_cutoff > raw_close
                || recommendation["params"] != serde_json::to_value(&raw.params).map_err(|_| bad)?
                || recommendation["ownerId"] != owner || recommendation["slotId"] != slot
                || recommendation["generationId"] != generation || recommendation["externalName"] != name
                || recommendation["studyId"].as_i64().is_none_or(|study| study <= 0)
                || recommendation.get("rawSignalAt").is_some_and(|at| at.as_i64() != Some(raw_close))
                || recommendation.get("recommendedEntryAt").is_some_and(|at| at.as_i64() != Some(entry)) {
                return Err(bad);
            }
            let entry = chrono::DateTime::from_timestamp(entry,0).ok_or(bad)?;
            text.push_str(&format!("\n\nРекомендуемое время входа: {}\nTP = {}%, SL = {}% (от фактической цены входа)",
                entry.format("%Y-%m-%d %H:%M:%S UTC"),saved.tp_pct,saved.sl_pct));
            if let Some(percent) = saved.price_change_pct {
                text.push_str(&format!("\nУсловие SHORT: изменение цены от сигнала > {percent}% на момент входа"));
            }
            text.push_str(&format!("\nИсследование №{}",recommendation["studyId"].as_i64().ok_or(bad)?));
        }
        _ => return Err(bad),
    }
    if text.encode_utf16().count() > v2::MAX_TEXT_UTF16_UNITS { return Err(bad); }
    Ok(text)
}
fn retry_outcome(
    job: &TelegramJob,
    code: &'static str,
    after: Option<u32>,
    _now: i64,
) -> TelegramOutcome {
    let backoff = 2_u32.pow(job.attempts.clamp(0, 5) as u32).min(60);
    // Honor a verified server delay even when it outlives this job. The durable
    // expiry is never extended; idle cleanup expires it instead of retrying
    // earlier than Telegram allowed just to squeeze in before the deadline.
    let delay = after.map_or(backoff, |seconds| {
        seconds.clamp(1, protocol::MAX_RETRY_AFTER_SECONDS)
    });
    TelegramOutcome::Retry {
        delay_seconds: i64::from(delay),
        reason: reason(code),
    }
}
fn disabled(code: &str) -> TelegramOutcome {
    TelegramOutcome::Disabled {
        reason: reason(code),
    }
}

async fn send_job(
    pool: &PgPool,
    worker: &str,
    job: &TelegramJob,
    stopped: &AtomicBool,
    access: &SecureRelayAccess,
) -> Result<TelegramOutcome, WorkerError> {
    send_job_via(pool, worker, job, stopped, access).await
}
async fn send_job_via(
    pool: &PgPool,
    worker: &str,
    job: &TelegramJob,
    stopped: &AtomicBool,
    access: &impl RelayAccess,
) -> Result<TelegramOutcome, WorkerError> {
    match job.wire_version {
        1 => send_v1_job_via(pool, worker, job, stopped, access).await,
        2 => send_v2_job_via(pool, worker, job, stopped, access).await,
        3 => addressed::send(pool, worker, job, stopped, access).await,
        _ => Ok(TelegramOutcome::Failed {
            reason: reason("unsupported_wire_version"),
        }),
    }
}

async fn send_v1_job_via(
    pool: &PgPool,
    worker: &str,
    job: &TelegramJob,
    stopped: &AtomicBool,
    access: &impl RelayAccess,
) -> Result<TelegramOutcome, WorkerError> {
    let now = chrono::Utc::now().timestamp();
    if now > job.expires_at_unix {
        return Ok(retry_outcome(job, "expired", Some(1), now));
    }
    if stopped.load(Ordering::SeqCst) || !db::permitted(pool, worker, job).await? {
        return Ok(disabled("delivery_fenced"));
    }
    let raw_body = if let Some(body) = &job.request_body {
        body.clone()
    } else {
        match render_message(job, now) {
            Ok(body) => body,
            Err(error) => {
                return Ok(TelegramOutcome::Failed {
                    reason: reason(error.code),
                });
            }
        }
    };
    // Freeze before DNS/HTTP. Always send the CAS's returned bytes, not the
    // renderer input: another claimant or older binary may own the body.
    let Some(body) = db::freeze_message(pool, worker, job, &raw_body).await? else {
        return Ok(disabled("delivery_fenced"));
    };
    let message = match protocol::RelayMessage::parse(&body, chrono::Utc::now().timestamp()) {
        Ok(message)
            if message.id == job.delivery_id && message.expires_at == job.expires_at_unix =>
        {
            message
        }
        _ => {
            return Ok(TelegramOutcome::Failed {
                reason: reason("invalid_frozen_message"),
            });
        }
    };
    let key = match access.key() {
        Ok(key) => key,
        Err(error) => return Ok(retry_outcome(job, error.code, None, now)),
    };
    let session = match access.connect(&job.endpoint_url, &key).await {
        Ok(session) => session,
        Err(error) => return Ok(retry_outcome(job, error.code, None, now)),
    };
    let authenticated = match session.authenticate().await {
        Ok(authenticated) => authenticated,
        Err(error) => {
            db::record_status(pool, job.settings_revision, &failed_status(error.code)).await?;
            return Ok(retry_outcome(
                job,
                error.code,
                None,
                chrono::Utc::now().timestamp(),
            ));
        }
    };
    let observed_unix = chrono::Utc::now().timestamp();
    if let Some(line) = readiness_diagnostic(job, &authenticated.status, observed_unix) {
        // Same lifecycle sink, but diagnostics must not fail delivery on I/O.
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    }
    db::record_status(
        pool,
        job.settings_revision,
        &authenticated_status(&authenticated.status),
    )
    .await?;
    // Stop, settings/config and normal-promotion semantics stay DB-owned. The
    // second check is AFTER the challenge and immediately before the text POST.
    if stopped.load(Ordering::SeqCst)
        || !db::permitted(pool, worker, job).await?
        || !db::renew(pool, worker, job).await?
    {
        return Ok(disabled("delivery_fenced"));
    }
    let result = match authenticated.post(&body, message.expires_at).await {
        Ok(reply) => classify_reply(reply, &job.delivery_id),
        Err(error) => DeliveryResult::Retry {
            code: error.code,
            after: None,
            uncertain: error.uncertain,
        },
    };
    Ok(match result {
        DeliveryResult::Sent => TelegramOutcome::Sent,
        DeliveryResult::Failed(code) => TelegramOutcome::Failed {
            reason: reason(code),
        },
        DeliveryResult::Retry { code, after, .. } => {
            retry_outcome(job, code, after, chrono::Utc::now().timestamp())
        }
    })
}

async fn send_v2_job_via(
    pool: &PgPool,
    worker: &str,
    job: &TelegramJob,
    stopped: &AtomicBool,
    access: &impl RelayAccess,
) -> Result<TelegramOutcome, WorkerError> {
    let now = chrono::Utc::now().timestamp();
    if now > job.expires_at_unix {
        return Ok(retry_outcome(job, "expired", Some(1), now));
    }
    if stopped.load(Ordering::SeqCst) || !db::permitted(pool, worker, job).await? {
        return Ok(disabled("delivery_fenced"));
    }
    let key = match access.key() {
        Ok(key) => key,
        Err(error) => return Ok(retry_outcome(job, error.code, None, now)),
    };
    let session = match access.connect(&job.endpoint_url, &key).await {
        Ok(session) => session,
        Err(error) => return Ok(retry_outcome(job, error.code, None, now)),
    };
    // Prove exact v2 route/version/capabilities before selecting an unfrozen
    // photo/text form. Unsupported relays never receive confidential content;
    // existing v1 work uses the separate unchanged route, not a v2 downgrade.
    let authenticated = match session.authenticate_v2().await {
        Ok(value) => value,
        Err(error) => {
            db::record_status(pool, job.settings_revision, &failed_status(error.code)).await?;
            return Ok(retry_outcome(job, error.code, None, now));
        }
    };
    let status = TelegramStatusUpdate {
        relay_authenticated: true,
        telegram_ready: Some(authenticated.status.telegram_ready),
        reason: (!authenticated.status.telegram_ready).then(|| reason("telegram_not_ready")),
    };
    db::record_status(pool, job.settings_revision, &status).await?;
    let photo_supported = authenticated
        .status
        .capabilities
        .iter()
        .any(|value| value == "photo_png");
    let tall_supported = authenticated
        .status
        .capabilities
        .iter()
        .any(|value| value == "photo_png_tall");
    let edit_supported = authenticated
        .status
        .capabilities
        .iter()
        .any(|value| value == "message_edit");
    let (raw_body, diagnostic) = if let Some(body) = &job.request_body {
        (body.clone(), None)
    } else {
        let mut content = match access.presentation(pool, job).await {
            Ok(content) => content,
            Err(error) => {
                return Ok(TelegramOutcome::Failed {
                    reason: reason(error.code),
                });
            }
        };
        // If this relay cannot edit media, never publish the placeholder photo:
        // it would remain forever. Fall back to the ordinary text message.
        if !edit_supported && is_edit_placeholder(&content) {
            content.png = None;
            content.unavailable_reason = None;
        }
        match render_v2_message_with_tall(
            job,
            chrono::Utc::now().timestamp(),
            content,
            photo_supported,
            tall_supported,
        ) {
            Ok(rendered) => (rendered.body, rendered.diagnostic),
            Err(error) => {
                return Ok(TelegramOutcome::Failed {
                    reason: reason(error.code),
                });
            }
        }
    };
    let Some(body) =
        db::freeze_message_with_diagnostic(pool, worker, job, &raw_body, diagnostic.as_ref())
            .await?
    else {
        return Ok(disabled("delivery_fenced"));
    };
    let message = match v2::RelayMessage::parse(&body, chrono::Utc::now().timestamp()) {
        Ok(message)
            if message.id == job.delivery_id && message.expires_at == job.expires_at_unix =>
        {
            message
        }
        _ => {
            return Ok(TelegramOutcome::Failed {
                reason: reason("invalid_frozen_message"),
            });
        }
    };
    if message.attachment.is_some()
        && (!authenticated
            .status
            .capabilities
            .iter()
            .any(|value| value == "photo_png")
            || (message
                .attachment
                .as_ref()
                .and_then(|attachment| attachment.png_height())
                .is_some_and(|height| height != v2::PNG_HEIGHT)
                && !authenticated
                    .status
                    .capabilities
                    .iter()
                    .any(|value| value == "photo_png_tall")))
    {
        return Ok(retry_outcome(job, "relay_photo_unsupported", None, now));
    }
    if stopped.load(Ordering::SeqCst)
        || !db::permitted(pool, worker, job).await?
        || !db::renew(pool, worker, job).await?
    {
        return Ok(disabled("delivery_fenced"));
    }
    let result = match authenticated.post(&body, message.expires_at).await {
        Ok(reply) => {
            classify_v2_reply(reply, &job.delivery_id)
        }
        Err(error) => DeliveryResult::Retry {
            code: error.code,
            after: None,
            uncertain: error.uncertain,
        },
    };
    Ok(match result {
        DeliveryResult::Sent => TelegramOutcome::Sent,
        DeliveryResult::Failed(code) => TelegramOutcome::Failed {
            reason: reason(code),
        },
        DeliveryResult::Retry { code, after, .. } => {
            retry_outcome(job, code, after, chrono::Utc::now().timestamp())
        }
    })
}

fn edit_render_job(edit: &db::TelegramEditJob) -> TelegramJob {
    TelegramJob {
        channel_id: Some(edit.channel_id.clone()),
        target: None,
        waiting: false,
        id: edit.id,
        setup_id: edit.setup_id,
        delivery_id: edit.delivery_id.clone(),
        endpoint_url: edit.endpoint_url.clone(),
        settings_revision: 0,
        owner_id: edit.owner_id.clone(),
        algorithm_id: edit.algorithm_id.clone(),
        slot_id: edit.slot_id,
        fixed_profile_id: edit.fixed_profile_id,
        generation_id: edit.generation_id,
        config_revision: edit.config_revision,
        fixed_config: edit.fixed_config.clone(),
        lease_token: edit.lease_token,
        wire_version: 3,
        raw_close_unix: edit.raw_close_unix,
        expires_at_unix: edit.expires_at_unix,
        attempts: edit.attempts,
        payload: edit.payload.clone(),
        request_body: None,
    }
}

async fn send_edit(
    pool: &PgPool,
    worker: &str,
    edit: &db::TelegramEditJob,
    stopped: &AtomicBool,
    access: &SecureRelayAccess,
    market: &setups_mdclient::MarketDataClient,
) -> Result<db::TelegramEditOutcome, WorkerError> {
    use setups_db::telegram::TelegramEditOutcome as EditOutcome;
    let now = chrono::Utc::now().timestamp();
    if now > edit.expires_at_unix {
        return Ok(EditOutcome::Failed { code: "expired" });
    }
    if stopped.load(Ordering::SeqCst) || !db::permitted_edit(pool, worker, edit).await? {
        return Ok(EditOutcome::Failed { code: "delivery_fenced" });
    }
    let body = if let Some(saved) = &edit.request_body {
        saved.clone()
    } else {
    let render_job = edit_render_job(edit);
    let (png, _reason) = match build_real_images(
        pool,
        &render_job,
        Some(&access.charts),
        Some(market),
        Some(&access.catalog),
        &edit.settings,
    )
    .await
    {
        Ok(value) => value,
        Err(error) => {
            return Ok(EditOutcome::Retry {
                delay_seconds: 5,
                code: error.code,
            })
        }
    };
    let Some(png) = png else {
        return Ok(EditOutcome::Failed {
            code: "image_unavailable",
        });
    };
    let entities: Vec<v2::TextEntity> = serde_json::from_value(edit.entities.clone())
        .map_err(|_| WorkerError::Db(setups_db::DbError::Json("invalid edit entities".into())))?;
    let attachment = v2::Attachment::from_png(&png).map_err(|error| {
        eprintln!("[telegram-edit] job={} code={}", edit.id, error.code());
        WorkerError::Db(setups_db::DbError::Json("invalid edit png".into()))
    })?;
    let message = v3::RelayEditMessage {
        version: v3::VERSION,
        id: edit.delivery_id.clone(),
        original_id: edit.original_delivery_id.clone(),
        channel_id: edit.channel_id.clone(),
        original_hash: edit.original_body_hash.clone(),
        text: edit.text.clone(),
        entities,
        attachment,
        expires_at: edit.expires_at_unix,
    };
    let body = message.encode(now).map_err(|error| {
        eprintln!("[telegram-edit] job={} code={}", edit.id, error.code());
        WorkerError::Db(setups_db::DbError::Json("invalid edit message".into()))
    })?;
    if !db::freeze_edit(pool, worker, edit, &body).await? {
        return Ok(EditOutcome::Failed { code: "edit_freeze_rejected" });
    }
    body
    };
    if stopped.load(Ordering::SeqCst) || !db::permitted_edit(pool, worker, edit).await? {
        return Ok(EditOutcome::Failed { code: "delivery_fenced" });
    }
    let key = match access.key() {
        Ok(key) => key,
        Err(error) => {
            return Ok(EditOutcome::Retry {
                delay_seconds: 1,
                code: error.code,
            })
        }
    };
    let session = match access.connect(&edit.endpoint_url, &key).await {
        Ok(session) => session,
        Err(error) => {
            return Ok(EditOutcome::Retry {
                delay_seconds: 1,
                code: error.code,
            })
        }
    };
    let probe = match session.request(Method::GET, v3::STATUS_PATH, &[], None).await {
        Ok(reply) => reply,
        Err(error) => {
            return Ok(EditOutcome::Retry {
                delay_seconds: 1,
                code: error.code,
            })
        }
    };
    let status = if probe.status != 200 {
        return Ok(EditOutcome::Retry {
            delay_seconds: 1,
            code: "relay_v3_unavailable",
        });
    } else {
        match serde_json::from_slice::<v3::RelayStatus>(&probe.body) {
            Ok(status) if status.validate().is_ok() => status,
            _ => {
                return Ok(EditOutcome::Retry {
                    delay_seconds: 1,
                    code: "relay_v3_unavailable",
                })
            }
        }
    };
    if !status.telegram_ready
        || !status.capabilities.iter().any(|value| value == "message_edit")
        || !status.capabilities.iter().any(|value| value == "photo_png_tall")
    {
        return Ok(EditOutcome::Failed {
            code: "relay_edit_unsupported",
        });
    }
    if stopped.load(Ordering::SeqCst)
        || !db::permitted_edit(pool, worker, edit).await?
        || !db::renew_edit(pool, worker, edit).await?
    {
        return Ok(EditOutcome::Failed {
            code: "delivery_fenced",
        });
    }
    let reply = match session
        .request(Method::POST, v3::EDIT_MESSAGES_PATH, &body, Some(edit.expires_at_unix))
        .await
    {
        Ok(reply) => reply,
        Err(error) => {
            return Ok(EditOutcome::Retry {
                delay_seconds: 1,
                code: error.code,
            })
        }
    };
    if reply.status == 200 {
        return Ok(
            if serde_json::from_slice::<v3::RelayMessageResponse>(&reply.body).is_ok_and(|value| {
                value.validate().is_ok()
                    && value.id == edit.delivery_id
                    && value.channel_id == edit.channel_id
                    && value.telegram_message_id.is_some()
            }) {
                EditOutcome::Sent
            } else {
                EditOutcome::Retry {
                    delay_seconds: 1,
                    code: "invalid_relay_receipt",
                }
            },
        );
    }
    let Ok(error) = serde_json::from_slice::<v3::RelayErrorResponse>(&reply.body) else {
        return Ok(EditOutcome::Retry {
            delay_seconds: 1,
            code: "invalid_relay_response",
        });
    };
    if error.validate().is_err() {
        return Ok(EditOutcome::Retry {
            delay_seconds: 1,
            code: "invalid_relay_response",
        });
    }
    let after = error.retry_after.unwrap_or(1);
    Ok(match reply.status {
        403 => EditOutcome::Failed {
            code: "telegram_permission_denied",
        },
        400 | 401 | 413 | 422 => EditOutcome::Failed {
            code: "relay_message_rejected",
        },
        404 => EditOutcome::Failed {
            code: "channel_not_registered",
        },
        429 => EditOutcome::Retry {
            delay_seconds: i64::from(after),
            code: "telegram_rate_limited",
        },
        409 if matches!(error.code.as_str(), "delivery_in_flight" | "channel_busy") => {
            EditOutcome::Retry {
                delay_seconds: i64::from(after),
                code: "relay_edit_busy",
            }
        }
        409 => EditOutcome::Failed {
            code: "relay_edit_conflict",
        },
        _ => EditOutcome::Retry {
            delay_seconds: i64::from(after),
            code: "telegram_unavailable",
        },
    })
}

async fn process_edit_job(
    pool: &PgPool,
    worker: &str,
    edit: db::TelegramEditJob,
    stopped: &AtomicBool,
    access: &SecureRelayAccess,
    market: &setups_mdclient::MarketDataClient,
) {
    let started = std::time::Instant::now();
    let outcome = match tokio::time::timeout(
        Duration::from_secs(24),
        send_edit(pool, worker, &edit, stopped, access, market),
    )
    .await
    {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) => db::TelegramEditOutcome::Retry {
            delay_seconds: 1,
            code: "delivery_database_error",
        },
        Err(_) => db::TelegramEditOutcome::Retry {
            delay_seconds: 1,
            code: "delivery_unconfirmed",
        },
    };
    let code = match &outcome {
        db::TelegramEditOutcome::Sent => "sent",
        db::TelegramEditOutcome::Failed { code } => code,
        db::TelegramEditOutcome::Retry { code, .. } => code,
    };
    match tokio::time::timeout(
        Duration::from_secs(3),
        db::finish_edit(pool, worker, &edit, outcome),
    )
    .await
    {
        Ok(Ok(true)) => eprintln!(
            "[telegram-edit] job={} setup={} outcome={code} elapsed_ms={}",
            edit.id,
            edit.setup_id,
            started.elapsed().as_millis()
        ),
        Ok(Ok(false)) => eprintln!("[telegram-edit] job={} outcome=lease_lost", edit.id),
        _ => eprintln!("[telegram-edit] job={} code=finish_unconfirmed", edit.id),
    }
}

async fn edit_loop(
    pool: PgPool,
    stopped: Arc<AtomicBool>,
    market: setups_mdclient::MarketDataClient,
    access: Arc<SecureRelayAccess>,
) {
    let worker = format!("telegram-edit-{}", std::process::id());
    while !stopped.load(Ordering::SeqCst) {
        match tokio::time::timeout(Duration::from_secs(3), db::claim_edit(&pool, &worker, 1)).await {
            Ok(Ok(jobs)) if !jobs.is_empty() => {
                for edit in jobs {
                    process_edit_job(&pool, &worker, edit, &stopped, &access, &market).await;
                }
                continue;
            }
            Ok(Ok(_)) => (),
            _ => eprintln!("[telegram-edit] code=claim_unavailable"),
        }
        let jitter = u64::from(rand::random::<u8>()) % 101;
        tokio::time::sleep(Duration::from_millis(500 + jitter)).await;
    }
}

async fn process_job(
    pool: &PgPool,
    worker: &str,
    job: Option<TelegramJob>,
    stopped: &AtomicBool,
    access: &SecureRelayAccess,
    market:&setups_mdclient::MarketDataClient,
) {
    let Some(job) = job else {
        return;
    };
    let started = std::time::Instant::now();
    if job.waiting {
        let passed=tokio::time::timeout(Duration::from_secs(3),addressed::check(&job,market)).await.ok().flatten();
        match db::confirm(pool,worker,&job,passed).await {
            Ok(true)=>(), Ok(false)=>return,
            Err(_)=>{eprintln!("[telegram-delivery] job={} code=confirmation_unavailable",job.id);return;}
        }
    }
    let outcome = match tokio::time::timeout(
        Duration::from_secs(22),
        send_job(pool, worker, &job, stopped, access),
    )
    .await
    {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) => retry_outcome(
            &job,
            "delivery_database_error",
            None,
            chrono::Utc::now().timestamp(),
        ),
        Err(_) => retry_outcome(
            &job,
            "delivery_unconfirmed",
            None,
            chrono::Utc::now().timestamp(),
        ),
    };
    let code = match &outcome {
        TelegramOutcome::Sent => "sent",
        TelegramOutcome::Disabled { .. } => "disabled",
        TelegramOutcome::Retry { .. } => "retry",
        TelegramOutcome::Failed { .. } => "failed",
    };
    match tokio::time::timeout(
        Duration::from_secs(3),
        db::finish(pool, worker, &job, outcome),
    )
    .await
    {
        Ok(Ok(true)) => eprintln!(
            "[telegram-delivery] job={} outcome={code} elapsed_ms={}",
            job.id,
            started.elapsed().as_millis()
        ),
        Ok(Ok(false)) => eprintln!("[telegram-delivery] job={} outcome=lease_lost", job.id),
        _ => eprintln!("[telegram-delivery] job={} code=finish_unconfirmed", job.id),
    }
}

/// Two borrowed in-flight jobs, no detached job tasks or RAM queue. Every job,
/// raw body, key, client, DNS result and response is dropped at its turn's end.
/// DNS answers, payload and bodies are bounded per job. Parsing, DB readback and
/// transport can retain additional bounded copies; this is not a two-buffer peak.
pub(crate) async fn run(pool: PgPool, stopped: Arc<AtomicBool>, notify: Arc<tokio::sync::Notify>,market:setups_mdclient::MarketDataClient) {
    let access = Arc::new(SecureRelayAccess::with_market(market.clone()));
    let edit_pool = pool.clone();
    let edit_stopped = stopped.clone();
    let edit_market = market.clone();
    let edit_access = access.clone();
    let edits = tokio::spawn(async move {
        edit_loop(edit_pool, edit_stopped, edit_market, edit_access).await;
    });
    delivery_loop(pool, stopped, notify, access, market).await;
    edits.abort();
}

async fn delivery_loop(
    pool: PgPool,
    stopped: Arc<AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
    access: Arc<SecureRelayAccess>,
    market: setups_mdclient::MarketDataClient,
) {
    let worker = format!("telegram-delivery-{}", std::process::id());
    while !stopped.load(Ordering::SeqCst) {
        match tokio::time::timeout(Duration::from_secs(3), db::claim(&pool, &worker, 2)).await {
            Ok(Ok(jobs)) => {
                let mut jobs = jobs.into_iter();
                tokio::join!(
                    process_job(&pool, &worker, jobs.next(), &stopped, &access,&market),
                    process_job(&pool, &worker, jobs.next(), &stopped, &access,&market)
                );
            }
            _ => eprintln!("[telegram-delivery] code=claim_unavailable"),
        }
        let jitter = u64::from(rand::random::<u8>()) % 101;
        tokio::select! {_=notify.notified()=>{},_=tokio::time::sleep(Duration::from_millis(500+jitter))=>{}}
    }
}

/// Operator-only preview: build the same image the sender would attach for a
/// saved setup, without a Telegram queue, relay call or delivery-status write.
pub async fn preview_chart(
    pool: &PgPool,
    market: setups_mdclient::MarketDataClient,
    setup_id: i64,
    overrides: impl FnOnce(&mut setups_domain::telegram_chart::TelegramImageSettings),
) -> Result<Vec<u8>, String> {
    let job = preview_job(pool, setup_id).await?;
    let mut settings = db::routes::image_settings_for(pool, &job.owner_id, &job.algorithm_id, job.slot_id, job.fixed_profile_id)
        .await.map_err(|_| "image_settings_unavailable".to_owned())?;
    overrides(&mut settings);
    setups_domain::telegram_chart::validate_image_settings(&job.algorithm_id, &settings)
        .map_err(|error| error.to_string())?;
    let access = SecureRelayAccess::with_market(market);
    let (png, reason) = build_real_images(
        pool,
        &job,
        Some(&access.charts),
        access.market.as_ref(),
        Some(&access.catalog),
        &settings,
    )
    .await
    .map_err(|error| error.code.to_string())?;
    png.ok_or_else(|| reason.unwrap_or("png_unavailable").to_string())
}

async fn preview_job(pool: &PgPool, setup_id: i64) -> Result<TelegramJob, String> {
    use setups_detector::{ResistanceShortSetup, triangles::TriangleSetup};
    use setups_domain::{AlgorithmParams, SetupDetails, SpikeSetup};
    let row = sqlx::query("select id,exchange_code,category,symbol,algorithm_id,algorithm_version,params,extract(epoch from close_time)::bigint close_unix,close_price,details,recommendation,external_name,adaptive_slot_id,adaptive_generation_id,fixed_profile_id from live_setups where id=$1")
        .bind(setup_id).fetch_optional(pool).await.map_err(|error| error.to_string())?
        .ok_or_else(|| "setup_not_found".to_string())?;
    let id: i32 = row.try_get("id").map_err(|error| error.to_string())?;
    let exchange: String = row.try_get("exchange_code").map_err(|error| error.to_string())?;
    let category: String = row.try_get("category").map_err(|error| error.to_string())?;
    let symbol: String = row.try_get("symbol").map_err(|error| error.to_string())?;
    let algorithm_id: String = row.try_get("algorithm_id").map_err(|error| error.to_string())?;
    let algorithm_version: String = row.try_get("algorithm_version").map_err(|error| error.to_string())?;
    let params: Value = row.try_get("params").map_err(|error| error.to_string())?;
    let close_unix: i64 = row.try_get("close_unix").map_err(|error| error.to_string())?;
    let close_price: String = row.try_get("close_price").map_err(|error| error.to_string())?;
    let details: Option<Value> = row.try_get("details").map_err(|error| error.to_string())?;
    let recommendation: Option<Value> = row.try_get("recommendation").map_err(|error| error.to_string())?;
    let external_name: Option<String> = row.try_get("external_name").map_err(|error| error.to_string())?;
    let slot_id: Option<i64> = row.try_get("adaptive_slot_id").map_err(|error| error.to_string())?;
    let fixed_profile_id: Option<i64> = row.try_get("fixed_profile_id").map_err(|error| error.to_string())?;
    let generation_id: Option<i64> = row.try_get("adaptive_generation_id").map_err(|error| error.to_string())?;
    let raw = if algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
        let raw: ResistanceShortSetup = serde_json::from_value(
            details
                .as_ref()
                .and_then(|value| value.pointer("/resistanceShort/raw"))
                .cloned()
                .ok_or_else(|| "resistance_raw_missing".to_string())?,
        )
        .map_err(|error| error.to_string())?;
        serde_json::to_value(raw).map_err(|error| error.to_string())?
    } else if algorithm_id == "triangles_bullish" || algorithm_id == "triangles_bearish" {
        let raw: TriangleSetup = serde_json::from_value(details.clone().ok_or_else(|| "triangle_raw_missing".to_string())?)
            .map_err(|error| error.to_string())?;
        serde_json::to_value(raw).map_err(|error| error.to_string())?
    } else {
        let params: AlgorithmParams = serde_json::from_value(params).map_err(|error| error.to_string())?;
        let details: Option<SetupDetails> = details
            .map(|value| serde_json::from_value(value).ok())
            .unwrap_or(None);
        let raw = SpikeSetup {
            algorithm_id: algorithm_id.clone(),
            algorithm_version: algorithm_version.clone(),
            open_time_unix: close_unix - 60,
            close_time_unix: close_unix,
            close_price,
            params,
            details,
        };
        serde_json::to_value(raw).map_err(|error| error.to_string())?
    };
    let owner_id = recommendation
        .as_ref()
        .and_then(|value| value["ownerId"].as_str())
        .unwrap_or("admin")
        .to_owned();
    let payload = json!({
        "instrument":{"exchange":exchange,"category":category,"symbol":symbol},
        "raw":raw,
        "recommendation":recommendation.clone().unwrap_or(Value::Null),
        "externalName":external_name.unwrap_or_else(|| algorithm_id.clone()),
    });
    Ok(TelegramJob {
        channel_id: None,
        target: None,
        waiting: false,
        id: 0,
        setup_id: i64::from(id),
        delivery_id: format!("preview:{setup_id}"),
        endpoint_url: String::new(),
        settings_revision: 0,
        owner_id,
        algorithm_id,
        slot_id,
        fixed_profile_id,
        generation_id,
        config_revision: None,
        fixed_config: None,
        lease_token: 0,
        wire_version: 3,
        raw_close_unix: close_unix,
        expires_at_unix: close_unix + 3600,
        attempts: 0,
        payload,
        request_body: None,
    })
}

#[cfg(test)]
#[path = "telegram_tests.rs"]
mod tests;
#[cfg(test)]
pub(crate) use tests::route_fixture;

#[cfg(test)]
pub(crate) mod resistance_delivery_tests;
pub mod channels;
