use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{Arc, RwLock},
};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant as TokioInstant,
};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, protocol::Message};

use super::{
    registry::{
        advance_entry_progress, cache_entry_seq, clear_startup_deadline, effective_entry_seq,
        merge_resume_from, next_startup_deadline, now_ms, register_subscription_entry,
        remove_subscription_entry, reset_startup_deadline, should_send_subscription_options,
        snapshot_subscriptions, take_acknowledged_next_batch, ConnCmd, ResumeCache, SubEntry,
    },
    routing::{deliver_snapshot_reset, route_event, send_subscribe, send_unsubscribe},
    sync_entry::SyncEntry,
};
use crate::{
    auth::{exchange_login_credentials, AuthProvider, ResolvedAuth},
    client::network::{Network, NetworkState},
    connection::{
        apply_ws_auth_headers, authenticate_ws, connect_with_optional_local_bind,
        decode_ws_payload, jitter_keepalive_interval, parse_message, parse_message_domain,
        resolve_ws_url, send_client_message, send_next_batch_request_with_format, WebSocketStream,
        FAR_FUTURE,
    },
    error::{KalamLinkError, Result},
    event_handlers::{ConnectionError, DisconnectReason, EventHandlers},
    models::{
        ChangeEvent, CompressionType, ConnectionOptions, SerializationType, SubscriptionAckMode,
    },
    models::{ClientMessage, ServerMessage, SubscriptionInfo, SubscriptionOptions},
    realtime::{resume_from, RetryBackoff},
    subscription::SubscriptionDelivery,
    timeouts::KalamLinkTimeouts,
};

/// Decode both wire formats under the same size/error policy. A rejected frame
/// is a delivery gap and must trigger reconnect, never a log-and-skip.
fn decode_subscription_frame(
    frame: &Message,
    serialization: SerializationType,
    handlers: &EventHandlers,
) -> Result<Option<ServerMessage>> {
    match frame {
        Message::Text(text) => {
            if text.len() > crate::connection::MAX_WS_TEXT_MESSAGE_BYTES {
                return Err(KalamLinkError::WebSocketError(
                    "Subscription text frame exceeds size limit".into(),
                ));
            }
            handlers.emit_receive(text);
            parse_message(text)
        },
        Message::Binary(data) => {
            if data.len() > crate::connection::MAX_WS_BINARY_MESSAGE_BYTES {
                return Err(KalamLinkError::WebSocketError(
                    "Subscription binary frame exceeds size limit".into(),
                ));
            }
            match serialization {
                SerializationType::Domain => {
                    let raw = if data.starts_with(&[0x1f, 0x8b]) {
                        Cow::Owned(
                            crate::compression::decompress_gzip_with_limit(
                                data,
                                crate::connection::MAX_WS_DECOMPRESSED_MESSAGE_BYTES,
                            )
                            .map_err(|error| {
                                KalamLinkError::SerializationError(error.to_string())
                            })?,
                        )
                    } else {
                        Cow::Borrowed(data.as_ref())
                    };
                    parse_message_domain(raw.as_ref())
                },
                SerializationType::Json => {
                    let text = decode_ws_payload(data)?;
                    handlers.emit_receive(&text);
                    parse_message(&text)
                },
            }
        },
        _ => Ok(None),
    }
}

fn connection_hint(detail: &str, recoverable: bool, auth_user: Option<&str>) -> &'static str {
    let normalized = detail.to_lowercase();
    if normalized.contains("invalid url")
        || normalized.contains("relative url")
        || normalized.contains("base url")
        || normalized.contains("url parse")
    {
        return "Check the configured KalamDB URL. Use an absolute http:// or https:// base URL \
                that the client can reach.";
    }
    if normalized.contains("401")
        || normalized.contains("403")
        || normalized.contains("unauthorized")
        || normalized.contains("authentication")
        || normalized.contains("token")
        || normalized.contains("invalid credentials")
    {
        return if auth_user.is_some() {
            "Verify the configured auth user and password or JWT token. Basic auth must login \
             successfully before opening realtime connections."
        } else {
            "Verify the configured JWT token or auth provider before retrying the connection."
        };
    }
    if recoverable {
        return "Verify KalamDB is running and reachable at the configured URL from this client, \
                then retry.";
    }
    "Review the connection configuration and authentication settings for this client."
}

fn connection_error_with_context(
    context: &str,
    detail: &str,
    base_url: &str,
    auth_user: Option<&str>,
    recoverable: bool,
) -> ConnectionError {
    let auth_fragment = auth_user.map(|user| format!(" for user \"{}\"", user)).unwrap_or_default();
    let hint = connection_hint(detail, recoverable, auth_user);
    let message =
        format!("{}{} at {}: {}. Hint: {}", context, auth_fragment, base_url, detail, hint);

    let mut error = ConnectionError::new(message, recoverable).with_url(base_url);
    if let Some(user) = auth_user {
        error = error.with_auth_user(user);
    }
    error.with_hint(hint)
}

fn all_resumes_ready(subs: &HashMap<String, SubEntry>) -> bool {
    subs.values().all(|entry| !entry.reconnect_resubscribe_pending)
}

fn mark_connected(connected: &watch::Sender<bool>, event_handlers: &EventHandlers) {
    if !*connected.borrow() {
        connected.send_replace(true);
        event_handlers.emit_connect();
    }
}

fn mark_disconnected(
    connected: &watch::Sender<bool>,
    event_handlers: &EventHandlers,
    reason: DisconnectReason,
) {
    if connected.send_replace(false) {
        event_handlers.emit_disconnect(reason);
    }
}

async fn establish_ws(
    base_url: &str,
    http_client: &reqwest::Client,
    resolved_auth: &RwLock<ResolvedAuth>,
    timeouts: &KalamLinkTimeouts,
    connection_options: &ConnectionOptions,
    event_handlers: &EventHandlers,
) -> Result<(WebSocketStream, SerializationType, SerializationType)> {
    log::debug!("[kalam-sdk] Establishing WebSocket connection to {}", base_url);
    let resolved = resolved_auth.read().unwrap().clone();
    for attempt in 0..=1 {
        let mut rejection = None;
        let result = dial_ws(
            base_url,
            http_client,
            &resolved,
            timeouts,
            connection_options,
            event_handlers,
            &mut rejection,
        )
        .await;
        if let (Some(status), ResolvedAuth::Dynamic(provider)) = (rejection, &resolved) {
            if provider.request_binding() {
                let allowed = status == 401 && attempt == 0;
                let notify = provider.socket_rejected(status, allowed);
                let retry = if KalamLinkTimeouts::is_no_timeout(timeouts.auth_timeout) {
                    notify.await
                } else {
                    tokio::time::timeout(timeouts.auth_timeout, notify).await.unwrap_or(false)
                };
                if allowed && retry {
                    continue;
                }
                return Err(KalamLinkError::AuthenticationError(format!(
                    "Socket access denied ({status})"
                )));
            }
        }
        return result;
    }
    unreachable!("only the first handshake can request a renewal")
}

async fn dial_ws(
    base_url: &str,
    http_client: &reqwest::Client,
    resolved: &ResolvedAuth,
    timeouts: &KalamLinkTimeouts,
    connection_options: &ConnectionOptions,
    event_handlers: &EventHandlers,
    rejection: &mut Option<u16>,
) -> Result<(WebSocketStream, SerializationType, SerializationType)> {
    let auth = async {
        match resolved.resolve().await? {
            AuthProvider::BasicAuth(user, password) => {
                let response =
                    exchange_login_credentials(http_client, base_url, &user, &password).await?;
                Ok::<_, KalamLinkError>((
                    AuthProvider::jwt_token(response.access_token),
                    Some(user),
                ))
            },
            auth => Ok((auth, None)),
        }
    };
    let (auth, auth_user) = if KalamLinkTimeouts::is_no_timeout(timeouts.auth_timeout) {
        auth.await?
    } else {
        tokio::time::timeout(timeouts.auth_timeout, auth).await.map_err(|_| {
            KalamLinkError::TimeoutError("WebSocket credential resolution timed out".to_string())
        })??
    };
    let auth_user = auth_user.as_deref();

    let uses_header_auth = matches!(&auth, AuthProvider::JwtToken(_));

    let mut request_url = resolve_ws_url(base_url, None, connection_options.disable_compression)?;

    if uses_header_auth {
        let protocol = connection_options.protocol;
        if protocol.serialization != SerializationType::Json {
            let separator = if request_url.contains('?') { "&" } else { "?" };
            request_url.push_str(&format!("{}serialization=domain", separator));
        }
        if protocol.compression == CompressionType::None {
            let separator = if request_url.contains('?') { "&" } else { "?" };
            request_url.push_str(&format!("{}compression=none", separator));
        }
    }

    let mut request = request_url.into_client_request().map_err(|error| {
        KalamLinkError::WebSocketError(format!("Failed to build WebSocket request: {}", error))
    })?;

    apply_ws_auth_headers(&mut request, &auth)?;
    if matches!(resolved, ResolvedAuth::Dynamic(p) if p.request_binding()) {
        request.headers_mut().insert("x-kalam-binding", "1".parse().unwrap());
    }

    let connect_result = if !KalamLinkTimeouts::is_no_timeout(timeouts.connection_timeout) {
        tokio::time::timeout(
            timeouts.connection_timeout,
            connect_with_optional_local_bind(
                request,
                &connection_options.ws_local_bind_addresses,
                "shared-conn",
            ),
        )
        .await
    } else {
        Ok(connect_with_optional_local_bind(
            request,
            &connection_options.ws_local_bind_addresses,
            "shared-conn",
        )
        .await)
    };

    let (mut ws_stream, response) = match connect_result {
        Ok(Ok(connection)) => connection,
        Ok(Err(tokio_tungstenite::tungstenite::error::Error::Http(response))) => {
            let status = response.status();
            if matches!(status.as_u16(), 401 | 403) {
                *rejection = Some(status.as_u16());
            }
            let body_text = response
                .into_body()
                .as_ref()
                .and_then(|body| {
                    if body.is_empty() {
                        None
                    } else {
                        Some(String::from_utf8_lossy(body).into_owned())
                    }
                })
                .unwrap_or_default();
            let message = match status.as_u16() {
                401 => "Unauthorized: WebSocket requires valid credentials".to_string(),
                403 => "Forbidden: Access to WebSocket denied".to_string(),
                code => {
                    if body_text.is_empty() {
                        format!("WebSocket HTTP error: {}", code)
                    } else {
                        format!("WebSocket HTTP error {}: {}", code, body_text)
                    }
                },
            };
            event_handlers.emit_error(connection_error_with_context(
                "Failed to connect to KalamDB",
                &message,
                base_url,
                auth_user,
                false,
            ));
            return Err(KalamLinkError::WebSocketError(message));
        },
        Ok(Err(error)) => {
            let message = format!("Connection failed: {}", error);
            event_handlers.emit_error(connection_error_with_context(
                "Failed to connect to KalamDB",
                &message,
                base_url,
                auth_user,
                true,
            ));
            return Err(KalamLinkError::WebSocketError(message));
        },
        Err(_) => {
            let message = format!("Connection timeout ({:?})", timeouts.connection_timeout);
            event_handlers.emit_error(connection_error_with_context(
                "Failed to connect to KalamDB",
                &message,
                base_url,
                auth_user,
                true,
            ));
            return Err(KalamLinkError::TimeoutError(message));
        },
    };

    let (serialization, principal, role) = authenticate_ws(
        &mut ws_stream,
        &auth,
        timeouts.auth_timeout,
        connection_options.protocol,
        !uses_header_auth,
    )
    .await
    .inspect_err(|err| {
        if matches!(err, KalamLinkError::AuthenticationError(_)) {
            *rejection = Some(401);
        }
    })?;
    if let ResolvedAuth::Dynamic(provider) = resolved {
        let generation = response
            .headers()
            .get("x-kalam-partition-generation")
            .map(|value| value.to_str().map(str::to_owned))
            .transpose()
            .map_err(|_| KalamLinkError::AuthenticationError("Invalid partition proof".into()))?;
        let verify = provider.verify_socket(principal, role, generation);
        let accepted = if KalamLinkTimeouts::is_no_timeout(timeouts.auth_timeout) {
            verify.await
        } else {
            tokio::time::timeout(timeouts.auth_timeout, verify)
                .await
                .map_err(|_| KalamLinkError::TimeoutError("Socket verification timed out".into()))?
        };
        if !accepted {
            return Err(KalamLinkError::AuthenticationError("Socket identity rejected".into()));
        }
    }
    log::info!(
        "[kalam-sdk] WebSocket authenticated successfully (header_auth={})",
        uses_header_auth
    );

    // A missing or stripped capability header means text registration. The
    // connection and all pages and changes still use the negotiated codec.
    let sync_encoding = if response.headers().get("kalamdb-sync").is_some_and(|v| v == "domain") {
        serialization
    } else {
        SerializationType::Json
    };
    Ok((ws_stream, serialization, sync_encoding))
}

fn http_base_url(base_url: &str) -> String {
    let base = base_url.trim().trim_end_matches('/');
    if base.len() >= 5 && base[..5].eq_ignore_ascii_case("ws://") {
        format!("http://{}", &base[5..])
    } else if base.len() >= 6 && base[..6].eq_ignore_ascii_case("wss://") {
        format!("https://{}", &base[6..])
    } else {
        base.to_string()
    }
}

async fn server_supports_replay_pages(
    http_client: &reqwest::Client,
    base_url: &str,
    resolved_auth: &Arc<RwLock<ResolvedAuth>>,
    probe_timeout: Option<std::time::Duration>,
) -> Result<bool> {
    let http_base = http_base_url(base_url);
    let resolved = resolved_auth
        .read()
        .map_err(|_| {
            KalamLinkError::WebSocketError(
                "Capability discovery could not read resolved credentials".to_string(),
            )
        })?
        .clone();
    let provider = resolved.resolve().await?;
    let provider = match provider {
        AuthProvider::BasicAuth(user, password) => {
            let login =
                exchange_login_credentials(http_client, &http_base, &user, &password).await?;
            AuthProvider::JwtToken(login.access_token)
        },
        other => other,
    };
    let url = format!("{http_base}/v1/api/capabilities");
    let mut request = provider.apply_to_request(http_client.get(url))?;
    if let Some(timeout) = probe_timeout {
        request = request.timeout(timeout);
    }
    let response = request.send().await.map_err(|error| {
        KalamLinkError::NetworkError(format!("Capability discovery request failed: {error}"))
    })?;
    let status = response.status();
    // Released servers without this endpoint confirm that replay_pages is absent.
    if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::METHOD_NOT_ALLOWED
    {
        return Ok(false);
    }
    if !status.is_success() {
        return Err(KalamLinkError::ServerError {
            status_code: status.as_u16(),
            message: format!("Capability discovery returned HTTP {status}"),
        });
    }
    let payload = response.json::<serde_json::Value>().await.map_err(|error| {
        KalamLinkError::SerializationError(format!(
            "Capability discovery returned invalid JSON: {error}"
        ))
    })?;
    Ok(payload
        .get("features")
        .and_then(|features| features.as_array())
        .is_some_and(|features| {
            features.iter().any(|feature| feature.as_str() == Some("replay_pages"))
        }))
}

async fn replay_pages_supported(
    cached: &mut Option<bool>,
    requested: bool,
    http_client: &reqwest::Client,
    base_url: &str,
    resolved_auth: &Arc<RwLock<ResolvedAuth>>,
    auth_timeout: std::time::Duration,
) -> Result<bool> {
    if !requested {
        return Ok(cached.unwrap_or(false));
    }
    if let Some(supported) = *cached {
        return Ok(supported);
    }
    let discovery = async {
        let mut last_error = None;
        // After a network change the pooled HTTP socket can be half-open.
        // Leave time for a fresh GET within the existing overall deadline.
        // Keep credential resolution under the original auth timeout.
        let first_probe = (!KalamLinkTimeouts::is_no_timeout(auth_timeout))
            .then(|| (auth_timeout / 2).min(std::time::Duration::from_secs(1)));
        for timeout in [first_probe, None] {
            match server_supports_replay_pages(http_client, base_url, resolved_auth, timeout).await
            {
                Ok(supported) => return Ok(supported),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| {
            KalamLinkError::NetworkError("Capability discovery failed".to_string())
        }))
    };
    let supported = if KalamLinkTimeouts::is_no_timeout(auth_timeout) {
        discovery.await?
    } else {
        tokio::time::timeout(auth_timeout, discovery).await.map_err(|_| {
            KalamLinkError::TimeoutError(
                "Capability discovery timed out before credentials or the probe completed"
                    .to_string(),
            )
        })??
    };
    *cached = Some(supported);
    Ok(supported)
}

fn requests_replay_pages(options: &SubscriptionOptions) -> bool {
    options.replay_pages == Some(true)
}

struct PendingSubscribe {
    id: String,
    sql: String,
    options: SubscriptionOptions,
    request_initial_data: bool,
    ack_mode: SubscriptionAckMode,
    event_tx: mpsc::Sender<SubscriptionDelivery>,
    result_tx: oneshot::Sender<super::registry::SubscriptionReady>,
}

impl PendingSubscribe {
    fn register(
        self,
        subs: &mut HashMap<String, SubEntry>,
        resume_cache: &ResumeCache,
        next_generation: &mut u64,
        timeouts: &KalamLinkTimeouts,
    ) {
        register_subscription_entry(
            subs,
            resume_cache,
            next_generation,
            timeouts,
            self.id,
            self.sql,
            self.options,
            self.request_initial_data,
            self.ack_mode,
            self.event_tx,
            self.result_tx,
        );
    }
}

fn fail_pending_subscribes(waiting: &mut Vec<PendingSubscribe>, message: &str) {
    for pending in waiting.drain(..) {
        let _ = pending.result_tx.send(Err(KalamLinkError::WebSocketError(message.to_string())));
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_subscribe(
    ws: &mut WebSocketStream,
    subs: &mut HashMap<String, SubEntry>,
    resume_cache: &ResumeCache,
    next_generation: &mut u64,
    timeouts: &KalamLinkTimeouts,
    serialization: SerializationType,
    supported: bool,
    pending: PendingSubscribe,
) {
    let inherited = resume_cache.peek(&pending.id, &pending.sql);
    let mut send_options = pending.options.clone();
    let effective_from = merge_resume_from(&mut send_options, inherited.as_ref());
    let wire_options =
        should_send_subscription_options(pending.request_initial_data, &send_options)
            .then_some(send_options);
    let result =
        send_subscribe(ws, &pending.id, &pending.sql, wire_options, serialization, supported).await;
    if result.is_ok() {
        pending.register(subs, resume_cache, next_generation, timeouts);
    } else {
        let _ = pending.result_tx.send(result.map(|()| (*next_generation, effective_from)));
    }
}

struct AbortDiscovery(Option<tokio::task::JoinHandle<()>>);

impl AbortDiscovery {
    fn replace(&mut self, handle: tokio::task::JoinHandle<()>) {
        if let Some(previous) = self.0.replace(handle) {
            previous.abort();
        }
    }

    fn abort(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

impl Drop for AbortDiscovery {
    fn drop(&mut self) {
        self.abort();
    }
}

fn start_replay_pages_discovery(
    epoch: u64,
    http_client: reqwest::Client,
    base_url: String,
    resolved_auth: Arc<RwLock<ResolvedAuth>>,
    auth_timeout: std::time::Duration,
    tx: mpsc::UnboundedSender<(u64, Result<bool>)>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut cached = None;
        let result = replay_pages_supported(
            &mut cached,
            true,
            &http_client,
            &base_url,
            &resolved_auth,
            auth_timeout,
        )
        .await;
        let _ = tx.send((epoch, result));
    })
}

async fn resubscribe_all(
    ws: &mut WebSocketStream,
    subs: &mut HashMap<String, SubEntry>,
    timeouts: &KalamLinkTimeouts,
    serialization: SerializationType,
    replay_pages_supported: bool,
) -> Result<()> {
    log::info!(
        "[kalam-sdk] Re-subscribing {} active subscription(s) after reconnect",
        subs.len()
    );
    for (id, entry) in subs.iter_mut() {
        if !deliver_snapshot_reset(entry)? {
            continue;
        }
        let was_loading = entry.is_loading;
        entry.batch_seq_id = None;
        entry.replaying = false;
        entry.replay_page_last_seq = None;
        entry.pending_next_batch = None;
        entry.is_loading = true;
        reset_startup_deadline(entry, timeouts, true);
        let consumed = effective_entry_seq(entry);
        // A mid-snapshot cursor is not durable event history. Sending it as
        // `from` makes the server attempt replay, fail closed, and force a
        // fresh snapshot that also drops the local filter cursor. Restart the
        // snapshot without a wire `from` and keep `consumed_seq_id` so
        // route_event can drop rows the consumer already saw.
        if was_loading && entry.ack_mode == SubscriptionAckMode::Automatic {
            entry.options.from = None;
        } else {
            resume_from(&mut entry.options, consumed);
        }

        log::info!(
            "[kalam-sdk] Re-subscribing '{}' with from={:?}",
            id,
            entry.options.from.map(|seq| seq.to_string()),
        );

        let send_options =
            should_send_subscription_options(entry.request_initial_data, &entry.options)
                .then(|| entry.options.clone());
        send_subscribe(ws, id, &entry.sql, send_options, serialization, replay_pages_supported)
            .await?;
    }
    Ok(())
}

async fn handle_startup_timeouts(
    subs: &mut HashMap<String, SubEntry>,
    resume_cache: &ResumeCache,
    ws_stream: &mut Option<WebSocketStream>,
    connected: &watch::Sender<bool>,
    timeouts: &KalamLinkTimeouts,
    event_handlers: &EventHandlers,
) -> bool {
    let now = TokioInstant::now();
    let mut timed_out_initial = Vec::new();
    let mut timed_out_resumes = Vec::new();

    for (id, entry) in subs.iter_mut() {
        if entry.ready_deadline.is_some_and(|deadline| deadline <= now) {
            if entry.reconnect_resubscribe_pending {
                timed_out_resumes.push(id.clone());
                clear_startup_deadline(entry);
            } else {
                timed_out_initial.push(id.clone());
            }
        }
    }

    for id in timed_out_initial {
        if let Some(mut entry) = subs.remove(&id) {
            let message = format!(
                "Subscription '{}' did not become ready within {:?}",
                id, timeouts.initial_data_timeout
            );
            log::warn!("[kalam-sdk] {}", message);
            clear_startup_deadline(&mut entry);
            cache_entry_seq(resume_cache, id.as_str(), &entry);
            if let Some(result_tx) = entry.pending_result_tx.take() {
                let _ = result_tx.send(Err(KalamLinkError::TimeoutError(message)));
            } else {
                let _ = entry.event_tx.try_send(SubscriptionDelivery::Event(Err(
                    KalamLinkError::TimeoutError(message),
                )));
            }
        }
    }

    if timed_out_resumes.is_empty() {
        return false;
    }

    let message = format!(
        "Reconnected shared WebSocket but subscription resume stalled for {:?}: {}",
        timeouts.initial_data_timeout,
        timed_out_resumes.join(", ")
    );
    log::warn!("[kalam-sdk] {}", message);
    event_handlers.emit_error(ConnectionError::new(&message, true));

    *ws_stream = None;

    mark_disconnected(
        connected,
        event_handlers,
        DisconnectReason::new("Subscription resume timed out; forcing reconnect"),
    );

    true
}

// Leave the latest observation unread until the connection loop applies it.
// The task owns a Network sender for its entire lifetime.
async fn route_changed(routes: &mut watch::Receiver<NetworkState>) {
    routes.changed().await.expect("connection owns the network sender");
    routes.mark_changed();
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn connection_task(
    mut cmd_rx: mpsc::Receiver<ConnCmd>,
    base_url: String,
    network: Network,
    resolved_auth: Arc<RwLock<ResolvedAuth>>,
    timeouts: KalamLinkTimeouts,
    connection_options: ConnectionOptions,
    event_handlers: EventHandlers,
    connected: watch::Sender<bool>,
    mut ready_tx: oneshot::Sender<Result<()>>,
    resume_cache: Arc<ResumeCache>,
) {
    let mut subs: HashMap<String, SubEntry> = HashMap::new();
    let mut syncs: HashMap<String, SyncEntry> = HashMap::new();
    let mut ws_stream: Option<WebSocketStream> = None;
    let mut shutdown_requested = false;
    let mut shutdown_completed: Option<oneshot::Sender<()>> = None;
    let mut next_generation: u64 = 1;
    let mut negotiated_ser = SerializationType::Json;
    let mut sync_encoding = SerializationType::Json;
    let mut retry = RetryBackoff::default();
    let mut replay_pages_capability: Option<bool> = None;
    let (discovery_tx, mut discovery_rx) = mpsc::unbounded_channel::<(u64, Result<bool>)>();
    let mut discovery_pending = false;
    let mut discovery_epoch = 0u64;
    let mut waiting_subscribes: Vec<PendingSubscribe> = Vec::new();
    let mut discovery_task = AbortDiscovery(None);

    let keepalive_duration = if timeouts.keepalive_interval.is_zero() {
        FAR_FUTURE
    } else {
        jitter_keepalive_interval(timeouts.keepalive_interval, "shared-conn")
    };
    let has_keepalive = !timeouts.keepalive_interval.is_zero();
    let mut ping_deadline = TokioInstant::now() + keepalive_duration;

    let pong_timeout_duration = timeouts.pong_timeout;
    let has_pong_timeout = has_keepalive && !pong_timeout_duration.is_zero();
    let mut awaiting_pong = false;
    let mut pong_deadline = TokioInstant::now() + FAR_FUTURE;

    let mut routes = network.subscribe();
    let mut offline = routes.borrow().offline();
    let mut http_client = network.http();
    let mut immediate = false;

    let initial = tokio::select! {
        biased;
        _ = ready_tx.closed() => return,
        _ = std::future::ready(()), if offline => Err(KalamLinkError::WebSocketError("Network offline".into())),
        _ = route_changed(&mut routes) => Err(KalamLinkError::WebSocketError("Network changed during connection".into())),
        result = establish_ws(
            &base_url, &http_client, &resolved_auth, &timeouts, &connection_options, &event_handlers,
        ) => result,
    };
    match initial {
        Ok((stream, serialization, sync_codec)) => {
            sync_encoding = sync_codec;
            ws_stream = Some(stream);
            negotiated_ser = serialization;
            mark_connected(&connected, &event_handlers);
            ping_deadline = TokioInstant::now() + keepalive_duration;
            let _ = ready_tx.send(Ok(()));
        },
        Err(error) => {
            let _ = ready_tx.send(Err(error));
        },
    }

    'connection: loop {
        if shutdown_requested {
            if let Some(ref mut ws) = ws_stream {
                for id in subs.keys().chain(syncs.keys()) {
                    let _ = send_unsubscribe(ws, id, negotiated_ser).await;
                }
                let _ = ws.close(None).await;
            }
            let was_connected = connected.send_replace(false);
            if was_connected {
                event_handlers.emit_disconnect(DisconnectReason::new("Client disconnected"));
            }
            if let Some(completed) = shutdown_completed.take() {
                let _ = completed.send(());
            }
            return;
        }

        if routes.has_changed().unwrap_or(false) {
            offline = routes.borrow_and_update().offline();
            http_client = network.http();
            // A socket on a lost path may never complete a graceful close.
            // Keep the registry, including explicit delivery progress, intact.
            ws_stream = None;
            // A subscription can still be waiting for the old HTTP capability
            // probe. Carry its original result channel into the next handshake.
            for pending in waiting_subscribes.drain(..) {
                pending.register(&mut subs, &resume_cache, &mut next_generation, &timeouts);
            }
            retry.reset();
            immediate = !offline;
            mark_disconnected(
                &connected,
                &event_handlers,
                DisconnectReason::new("Network path changed"),
            );
        }

        if let Some(ref mut ws) = ws_stream {
            let ping_sleep = tokio::time::sleep_until(ping_deadline);
            tokio::pin!(ping_sleep);

            let pong_sleep = tokio::time::sleep_until(pong_deadline);
            tokio::pin!(pong_sleep);

            let startup_sleep = tokio::time::sleep_until(next_startup_deadline(&subs));
            tokio::pin!(startup_sleep);

            tokio::select! {
                biased;

                _ = route_changed(&mut routes) => continue,
                _ = &mut startup_sleep => {
                    if handle_startup_timeouts(
                        &mut subs,
                        &resume_cache,
                        &mut ws_stream,
                        &connected,
                        &timeouts,
                        &event_handlers,
                    ).await {
                        continue;
                    }
                }

                _ = &mut pong_sleep, if has_pong_timeout && awaiting_pong => {
                    log::warn!(
                        "[kalam-sdk] Pong timeout ({:?}) - server unresponsive",
                        pong_timeout_duration,
                    );
                    mark_disconnected(
                        &connected,
                        &event_handlers,
                        DisconnectReason::new(format!(
                            "Pong timeout ({:?}) — server unresponsive",
                            pong_timeout_duration,
                        )),
                    );
                    awaiting_pong = false;
                    ws_stream = None;
                    continue;
                }

                discovered = discovery_rx.recv(), if discovery_pending => {
                    let outcome = match discovered {
                        Some((epoch, result)) if epoch == discovery_epoch => {
                            discovery_pending = false;
                            result
                        },
                        Some(_) => continue,
                        None => {
                            discovery_pending = false;
                            Err(KalamLinkError::NetworkError(
                                "Capability discovery stopped before it completed".to_string(),
                            ))
                        },
                    };
                    if let Ok(supported) = &outcome {
                        replay_pages_capability = Some(*supported);
                    }
                    let waiting = std::mem::take(&mut waiting_subscribes);
                    for pending in waiting {
                        match &outcome {
                            Ok(supported) => {
                                dispatch_subscribe(
                                    ws,
                                    &mut subs,
                                    &resume_cache,
                                    &mut next_generation,
                                    &timeouts,
                                    negotiated_ser,
                                    *supported,
                                    pending,
                                )
                                .await;
                            },
                            Err(error) => {
                                let _ = pending.result_tx.send(Err(
                                    KalamLinkError::NetworkError(error.to_string()),
                                ));
                            },
                        }
                    }
                }

                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(ConnCmd::StartSync {subscription, sync_token, events, started}) => {
                            let id = subscription.id.clone();
                            if started.is_closed() { continue; }
                            if subs.contains_key(&id) || syncs.contains_key(&id)
                                || waiting_subscribes.iter().any(|entry| entry.id == id) {
                                let _ = started.send(Err(KalamLinkError::ConfigurationError(
                                    format!("Subscription id already in use: {id}"))));
                                continue;
                            }
                            let query = subscription.sql.clone();
                            let message = ClientMessage::Sync { subscription, sync_token };
                            if let Err(error) = send_client_message(ws, &message, sync_encoding).await {
                                let _ = started.send(Err(error));
                                continue;
                            }
                            let generation = next_generation;
                            next_generation += 1;
                            if started.send(Ok(generation)).is_err() {
                                let _ = send_unsubscribe(ws, &id, negotiated_ser).await;
                                continue;
                            }
                            let info = SubscriptionInfo { id: id.clone(), query, last_seq_id: None,
                                last_event_time_ms: None, created_at_ms: now_ms(), closed: false };
                            syncs.insert(id, SyncEntry {generation, info, events});
                        },
                        Some(ConnCmd::NextSyncPage {id, generation, cursor}) => {
                            if syncs.get(&id).is_some_and(|entry| entry.generation == generation)
                                && send_next_batch_request_with_format(ws, &id, Some(cursor), negotiated_ser).await.is_err() {
                                syncs.remove(&id);
                                let _ = send_unsubscribe(ws, &id, negotiated_ser).await;
                            }
                        },
                        Some(ConnCmd::Subscribe { id, sql, options, request_initial_data, ack_mode, event_tx, result_tx }) => {
                            if syncs.contains_key(&id) {
                                let _ = result_tx.send(Err(KalamLinkError::ConfigurationError(
                                    format!("Subscription id already in use: {id}"))));
                                continue;
                            }
                            if subs.contains_key(&id) {
                                log::debug!("[kalam-sdk] Replacing existing subscription '{}'", id);
                                let _ = send_unsubscribe(ws, &id, negotiated_ser).await;
                                if let Some(mut old_entry) =
                                    remove_subscription_entry(
                                        &mut subs,
                                        &resume_cache,
                                        &id,
                                        None,
                                    )
                                {
                                    if let Some(old_tx) = old_entry.pending_result_tx.take() {
                                        let _ = old_tx.send(Err(KalamLinkError::Cancelled));
                                    }
                                }
                            }
                            if let Some(index) =
                                waiting_subscribes.iter().position(|pending| pending.id == id)
                            {
                                let old = waiting_subscribes.remove(index);
                                let _ = old.result_tx.send(Err(KalamLinkError::Cancelled));
                            }
                            let pending = PendingSubscribe {
                                id,
                                sql,
                                options,
                                request_initial_data,
                                ack_mode,
                                event_tx,
                                result_tx,
                            };
                            let requested = requests_replay_pages(&pending.options);
                            if requested && replay_pages_capability.is_none() {
                                waiting_subscribes.push(pending);
                                if !discovery_pending {
                                    discovery_pending = true;
                                    discovery_task.replace(start_replay_pages_discovery(
                                        discovery_epoch,
                                        http_client.clone(),
                                        base_url.clone(),
                                        Arc::clone(&resolved_auth),
                                        timeouts.auth_timeout,
                                        discovery_tx.clone(),
                                    ));
                                }
                            } else {
                                let supported = replay_pages_capability.unwrap_or(false);
                                dispatch_subscribe(
                                    ws,
                                    &mut subs,
                                    &resume_cache,
                                    &mut next_generation,
                                    &timeouts,
                                    negotiated_ser,
                                    supported,
                                    pending,
                                )
                                .await;
                            }
                        },
                        Some(ConnCmd::Unsubscribe { id, generation }) => {
                            if syncs.get(&id).is_some_and(|entry| generation.is_none_or(|g| g == entry.generation)) {
                                syncs.remove(&id);
                                let _ = send_unsubscribe(ws, &id, negotiated_ser).await;
                                continue;
                            }
                            // A generation-specific close belongs to an earlier
                            // registered subscription. A queued replacement has
                            // no generation yet and must stay in the wait list.
                            if generation.is_none() {
                                if let Some(index) =
                                    waiting_subscribes.iter().position(|pending| pending.id == id)
                                {
                                    let old = waiting_subscribes.remove(index);
                                    let _ = old.result_tx.send(Err(KalamLinkError::Cancelled));
                                }
                            }
                            if let Some(mut entry) =
                                remove_subscription_entry(
                                    &mut subs,
                                    &resume_cache,
                                    &id,
                                    generation,
                                )
                            {
                                if let Some(result_tx) = entry.pending_result_tx.take() {
                                    let _ = result_tx.send(Err(KalamLinkError::Cancelled));
                                }
                                let _ = send_unsubscribe(ws, &id, negotiated_ser).await;
                            } else {
                                log::debug!(
                                    "[kalam-sdk] Ignoring stale unsubscribe for '{}' (gen={:?})",
                                    id,
                                    generation,
                                );
                            }
                        },
                        Some(ConnCmd::Progress {
                            id,
                            generation,
                            snapshot_epoch,
                            seq_id,
                            advance_resume,
                        }) => {
                            if let Some(entry) = subs.get_mut(&id) {
                                advance_entry_progress(
                                    entry,
                                    generation,
                                    snapshot_epoch,
                                    seq_id,
                                    advance_resume,
                                );
                                if advance_resume {
                                    if let Some(pending) = take_acknowledged_next_batch(
                                        entry, generation, snapshot_epoch, seq_id,
                                    ) {
                                        super::registry::refresh_startup_deadline(entry, &timeouts);
                                        if let Err(error) = send_next_batch_request_with_format(
                                            ws,
                                            &pending.wire_id,
                                            pending.last_seq,
                                            negotiated_ser,
                                        ).await {
                                            event_handlers.emit_error(ConnectionError::new(error.to_string(), true));
                                            mark_disconnected(
                                                &connected,
                                                &event_handlers,
                                                DisconnectReason::new(format!("Failed to request committed next batch for {id}: {error}")),
                                            );
                                            ws_stream = None;
                                            continue;
                                        }
                                    }
                                }
                            }
                        },
                        Some(ConnCmd::ListSubscriptions { result_tx }) => {
                            let mut entries = snapshot_subscriptions(&subs, &resume_cache);
                            entries.extend(syncs.values().map(|entry|entry.info.clone()));
                            let _ = result_tx.send(entries);
                        },
                        Some(ConnCmd::Shutdown { completed }) => {
                            fail_pending_subscribes(
                                &mut waiting_subscribes,
                                "Capability discovery stopped because the client disconnected",
                            );
                            shutdown_completed = completed;
                            shutdown_requested = true;
                            continue;
                        },
                        None => {
                            fail_pending_subscribes(
                                &mut waiting_subscribes,
                                "Capability discovery stopped because the client disconnected",
                            );
                            shutdown_requested = true;
                            continue;
                        },
                    }
                }

                _ = &mut ping_sleep, if has_keepalive && !awaiting_pong => {
                    if let Err(error) = ws.send(Message::Ping(Bytes::new())).await {
                        log::warn!("Keepalive ping failed: {}", error);
                        mark_disconnected(
                            &connected,
                            &event_handlers,
                            DisconnectReason::new(format!("Keepalive ping failed: {}", error)),
                        );
                        awaiting_pong = false;
                        ws_stream = None;
                        continue;
                    }
                    let _ = send_client_message(ws, &crate::models::ClientMessage::Ping, negotiated_ser).await;
                    event_handlers.emit_send("[ping]");
                    if has_pong_timeout {
                        awaiting_pong = true;
                        pong_deadline = TokioInstant::now() + pong_timeout_duration;
                    }
                    ping_deadline = TokioInstant::now() + keepalive_duration;
                }

                frame = ws.next() => {
                    if awaiting_pong {
                        awaiting_pong = false;
                        pong_deadline = TokioInstant::now() + FAR_FUTURE;
                    }

                    match frame {
                        Some(Ok(frame @ (Message::Text(_) | Message::Binary(_)))) => {
                            let delivery = match decode_subscription_frame(&frame, negotiated_ser, &event_handlers) {
                                Ok(Some(message)) => {
                                    if let Some(entry) = message.subscription_id().and_then(|id| syncs.get_mut(id)) {
                                        entry.info.last_event_time_ms = Some(now_ms());
                                        if entry.events.try_send(message).is_err() {
                                            // A blocked consumer must never stall its peers.
                                            let id = entry.info.id.clone();
                                            syncs.remove(&id);
                                            let _ = send_unsubscribe(ws, &id, negotiated_ser).await;
                                        }
                                        continue;
                                    }
                                    let Some(event) = ChangeEvent::from_server_message(message) else { continue };
                                    route_event(
                                        event,
                                        ws,
                                        &mut subs,
                                        &resume_cache,
                                        &timeouts,
                                        negotiated_ser,
                                        replay_pages_capability.unwrap_or(false),
                                    )
                                    .await
                                },
                                Ok(None) => Ok(()),
                                Err(error) => Err(error),
                            };
                            if let Err(error) = delivery {
                                // Continuing past an unreadable or undelivered frame
                                // would let a later ACK skip a change permanently.
                                event_handlers.emit_error(ConnectionError::new(error.to_string(), true));
                                mark_disconnected(
                                    &connected,
                                    &event_handlers,
                                    DisconnectReason::new(format!("Subscription delivery interrupted: {error}")),
                                );
                                ws_stream = None;
                                continue;
                            }
                        },
                        Some(Ok(Message::Close(frame))) => {
                            let reason = if let Some(frame) = frame {
                                DisconnectReason::with_code(frame.reason.to_string(), frame.code.into())
                            } else {
                                DisconnectReason::new("Server closed connection")
                            };
                            mark_disconnected(&connected, &event_handlers, reason);
                            negotiated_ser = SerializationType::Json;
                            ws_stream = None;
                            continue;
                        },
                        Some(Ok(Message::Ping(payload))) => {
                            let _ = ws.send(Message::Pong(payload)).await;
                        },
                        Some(Ok(Message::Pong(_))) => {
                            log::debug!("[kalam-sdk] Keepalive: received Pong");
                        },
                        Some(Ok(Message::Frame(_))) => {},
                        Some(Err(error)) => {
                            let message = error.to_string();
                            event_handlers.emit_error(ConnectionError::new(&message, true));
                            mark_disconnected(
                                &connected,
                                &event_handlers,
                                DisconnectReason::new(format!("WebSocket error: {}", message)),
                            );
                            negotiated_ser = SerializationType::Json;
                            ws_stream = None;
                            continue;
                        },
                        None => {
                            mark_disconnected(
                                &connected,
                                &event_handlers,
                                DisconnectReason::new("WebSocket stream ended"),
                            );
                            negotiated_ser = SerializationType::Json;
                            ws_stream = None;
                            continue;
                        },
                    }
                }
            }
            if !*connected.borrow() && all_resumes_ready(&subs) {
                retry.reset();
                mark_connected(&connected, &event_handlers);
            }
        } else {
            // A new sync must reopen from the caller's durable receipt.
            // Never turn a sync into ordinary event replay on reconnect.
            syncs.clear();
            fail_pending_subscribes(
                &mut waiting_subscribes,
                "Capability discovery stopped because the WebSocket disconnected",
            );
            discovery_task.abort();
            discovery_pending = false;
            discovery_epoch = discovery_epoch.wrapping_add(1);
            // Keep draining commands offline, without timers or retry charges.
            let delay = if offline && connection_options.auto_reconnect {
                Some(std::time::Duration::ZERO)
            } else {
                retry.next_delay(&connection_options)
            };
            let Some(mut delay) = delay else {
                cmd_rx.close();
                let message = if connection_options.auto_reconnect {
                    "Max reconnection attempts reached"
                } else {
                    "WebSocket disconnected and auto-reconnect is disabled"
                };
                for (id, mut entry) in subs.drain() {
                    cache_entry_seq(&resume_cache, &id, &entry);
                    if let Some(result_tx) = entry.pending_result_tx.take() {
                        let _ = result_tx.send(Err(KalamLinkError::WebSocketError(message.into())));
                    }
                    let _ = entry.event_tx.try_send(SubscriptionDelivery::Event(Err(
                        KalamLinkError::WebSocketError(message.into()),
                    )));
                }
                if connection_options.auto_reconnect {
                    event_handlers.emit_error(ConnectionError::new(message, false));
                }
                return;
            };

            let attempt = retry.attempts();
            if std::mem::take(&mut immediate) {
                delay = std::time::Duration::ZERO;
            }
            if !offline {
                log::info!("Attempting reconnection in {:?} (attempt {})", delay, attempt);
            }
            let sleep_future = tokio::time::sleep(delay);
            tokio::pin!(sleep_future);

            let mut got_shutdown = false;
            loop {
                tokio::select! {
                    biased;
                    _ = route_changed(&mut routes) => continue 'connection,
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(ConnCmd::StartSync {started, ..}) => {
                                let _ = started.send(Err(KalamLinkError::WebSocketError(
                                    "DELIVERY_GAP: sync socket offline".into())));
                            },
                            Some(ConnCmd::NextSyncPage {..}) => {},
                            Some(ConnCmd::Subscribe { id, sql, options, request_initial_data, ack_mode, event_tx, result_tx }) => {
                                if subs.contains_key(&id) {
                                    if let Some(mut old_entry) =
                                        remove_subscription_entry(
                                            &mut subs,
                                            &resume_cache,
                                            &id,
                                            None,
                                        )
                                    {
                                        if let Some(old_tx) = old_entry.pending_result_tx.take() {
                                            let _ = old_tx.send(Err(KalamLinkError::Cancelled));
                                        }
                                    }
                                }
                                register_subscription_entry(
                                    &mut subs,
                                    &resume_cache,
                                    &mut next_generation,
                                    &timeouts,
                                    id,
                                    sql,
                                    options,
                                    request_initial_data,
                                    ack_mode,
                                    event_tx,
                                    result_tx,
                                );
                            },
                            Some(ConnCmd::Unsubscribe { id, generation }) => {
                                if let Some(mut entry) =
                                    remove_subscription_entry(
                                        &mut subs,
                                        &resume_cache,
                                        &id,
                                        generation,
                                    )
                                {
                                    if let Some(result_tx) = entry.pending_result_tx.take() {
                                        let _ = result_tx.send(Err(KalamLinkError::Cancelled));
                                    }
                                }
                            },
                            Some(ConnCmd::Progress {
                                id,
                                generation,
                                snapshot_epoch,
                                seq_id,
                                advance_resume,
                            }) => {
                                if let Some(entry) = subs.get_mut(&id) {
                                    advance_entry_progress(
                                        entry,
                                        generation,
                                        snapshot_epoch,
                                        seq_id,
                                        advance_resume,
                                    );
                                }
                            },
                            Some(ConnCmd::ListSubscriptions { result_tx }) => {
                                let _ = result_tx.send(snapshot_subscriptions(&subs, &resume_cache));
                            },
                            Some(ConnCmd::Shutdown { completed }) => {
                                shutdown_completed = completed;
                                got_shutdown = true;
                                break;
                            },
                            None => {
                                got_shutdown = true;
                                break;
                            },
                        }
                    }
                    _ = &mut sleep_future, if !offline => { break; }
                }
            }

            if got_shutdown {
                shutdown_requested = true;
                continue;
            }

            replay_pages_capability = None;
            discovery_task.abort();
            discovery_epoch = discovery_epoch.wrapping_add(1);
            discovery_pending = false;
            fail_pending_subscribes(
                &mut waiting_subscribes,
                "Capability discovery stopped because the WebSocket disconnected",
            );
            let supported = if subs.values().any(|entry| requests_replay_pages(&entry.options)) {
                let probe = replay_pages_supported(
                    &mut replay_pages_capability,
                    true,
                    &http_client,
                    &base_url,
                    &resolved_auth,
                    timeouts.auth_timeout,
                );
                match tokio::select! {
                    biased;
                    _ = route_changed(&mut routes) => continue,
                    result = probe => result,
                } {
                    Ok(supported) => supported,
                    Err(error) => {
                        event_handlers.emit_error(ConnectionError::new(
                            format!("Failed to discover replay_pages capability: {error}"),
                            true,
                        ));
                        continue;
                    },
                }
            } else {
                false
            };

            let dial = establish_ws(
                &base_url,
                &http_client,
                &resolved_auth,
                &timeouts,
                &connection_options,
                &event_handlers,
            );
            match tokio::select! {
                biased;
                _ = route_changed(&mut routes) => continue,
                result = dial => result,
            } {
                Ok((mut stream, serialization, sync_codec)) => {
                    sync_encoding = sync_codec;
                    negotiated_ser = serialization;
                    if let Err(error) = tokio::select! {
                        biased;
                        _ = route_changed(&mut routes) => continue,
                        result = resubscribe_all(&mut stream, &mut subs, &timeouts, serialization, supported) => result,
                    } {
                        event_handlers.emit_error(ConnectionError::new(
                            format!("Failed to resume WebSocket subscriptions: {error}"),
                            true,
                        ));
                        continue;
                    }
                    if all_resumes_ready(&subs) {
                        retry.reset();
                        mark_connected(&connected, &event_handlers);
                    }
                    ws_stream = Some(stream);
                    ping_deadline = TokioInstant::now() + keepalive_duration;
                    awaiting_pong = false;
                    pong_deadline = TokioInstant::now() + FAR_FUTURE;
                },
                Err(KalamLinkError::AuthenticationError(_)) if matches!(&*resolved_auth.read().unwrap(), ResolvedAuth::Dynamic(p) if p.request_binding()) =>
                {
                    event_handlers
                        .emit_error(ConnectionError::new("Socket admission failed", false));
                    return;
                },
                Err(error) => {
                    log::warn!("Reconnection attempt {} failed: {}", attempt, error);
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unreadable_subscription_frames_fail_instead_of_skipping_changes() {
        let handlers = EventHandlers::default();
        assert!(decode_subscription_frame(
            &Message::Text("{bad json".into()),
            SerializationType::Json,
            &handlers
        )
        .is_err());
        assert!(decode_subscription_frame(
            &Message::Binary(Bytes::from_static(&[0x1f, 0x8b])),
            SerializationType::Domain,
            &handlers
        )
        .is_err());
        assert!(decode_subscription_frame(
            &Message::Binary(Bytes::from_static(b"invalid domain")),
            SerializationType::Domain,
            &handlers
        )
        .is_err());
    }

    #[test]
    fn binary_frame_limit_is_enforced_before_domain_decode() {
        let frame =
            Message::Binary(vec![0; crate::connection::MAX_WS_BINARY_MESSAGE_BYTES + 1].into());
        let error =
            decode_subscription_frame(&frame, SerializationType::Domain, &EventHandlers::default())
                .expect_err("oversize frame");
        assert!(error.to_string().contains("size limit"));
    }

    #[test]
    fn websocket_base_urls_become_http_for_capability_discovery() {
        assert_eq!(http_base_url("ws://localhost:3000/"), "http://localhost:3000");
        assert_eq!(http_base_url("wss://example.test"), "https://example.test");
        assert_eq!(http_base_url("http://localhost:3000/"), "http://localhost:3000");
        assert_eq!(http_base_url("https://example.test"), "https://example.test");
    }
}
