//! Opt-in local-only REST API (`127.0.0.1`) with OpenAPI 3.0.3 & Swagger UI.
//!
//! Disabled by default. When enabled in Settings, a dedicated tokio runtime
//! listens strictly on loopback (`127.0.0.1:<port>`), translates HTTP requests
//! into [`ApiRequest`] values handled by [`crate::app::App`], and streams live
//! events over Server-Sent Events (`/api/v1/events`).

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::mpsc as std_mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, oneshot, watch};

use crate::backend::Waker;
use crate::model::{Chat, ChatId, ChatKind, Contact, Content, Delivery, Message};
use crate::settings::LocalApiSettings;

/// Maximum accepted HTTP request body size (2 MiB).
const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Maximum accepted HTTP header block lines.
const MAX_HEADER_LINES: usize = 128;
/// How long an HTTP request waits for the app/worker to reply.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// Interval between SSE keepalive comments.
const SSE_KEEPALIVE: Duration = Duration::from_secs(15);
/// Default page limit when `limit` query param is omitted.
const DEFAULT_LIMIT: usize = 50;
/// Hard ceiling for paginated endpoints.
const MAX_LIMIT: usize = 500;
/// Hard ceiling for message queries.
const MAX_MESSAGE_LIMIT: usize = 200;

/// Archive query forwarded to an account's backend worker.
#[derive(Debug)]
pub enum WorkerQuery {
    ChatMessages {
        chat: ChatId,
        before_timestamp: Option<i64>,
        before_id: Option<String>,
        after_timestamp: Option<i64>,
        limit: usize,
    },
    RecentMessages {
        since: Option<i64>,
        incoming_only: bool,
        limit: usize,
    },
    SearchMessages {
        query: String,
        chat: Option<ChatId>,
        limit: usize,
    },
}

/// Reply returned by the backend worker for [`WorkerQuery`] or `ApiSendText`.
pub type ApiReply = oneshot::Sender<ApiResponse>;

/// Serialized HTTP response sent back to the client.
#[derive(Debug)]
pub struct ApiResponse {
    pub status: u16,
    pub content_type: &'static str,
    pub body: Vec<u8>,
    pub location: Option<String>,
}

impl ApiResponse {
    pub fn json<T: Serialize>(status: u16, value: &T) -> Self {
        let body = serde_json::to_vec(value).unwrap_or_else(|err| {
            format!(r#"{{"error":"serialization failed: {err}"}}"#).into_bytes()
        });
        Self {
            status,
            content_type: "application/json; charset=utf-8",
            body,
            location: None,
        }
    }

    pub fn error(status: u16, message: impl Into<String>) -> Self {
        Self::json(
            status,
            &ErrorBody {
                error: message.into(),
            },
        )
    }

    pub fn html(status: u16, html: String) -> Self {
        Self {
            status,
            content_type: "text/html; charset=utf-8",
            body: html.into_bytes(),
            location: None,
        }
    }

    pub fn redirect(location: impl Into<String>) -> Self {
        Self {
            status: 302,
            content_type: "text/plain; charset=utf-8",
            body: Vec::new(),
            location: Some(location.into()),
        }
    }

    pub fn empty(status: u16) -> Self {
        Self {
            status,
            content_type: "text/plain; charset=utf-8",
            body: Vec::new(),
            location: None,
        }
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

/// Filter for archived chats in `GET /api/v1/chats`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArchivedFilter {
    Exclude,
    Include,
    Only,
}

impl ArchivedFilter {
    fn parse(raw: Option<&str>) -> Self {
        match raw.map(str::to_ascii_lowercase).as_deref() {
            Some("include" | "all") => Self::Include,
            Some("only" | "true" | "1") => Self::Only,
            _ => Self::Exclude,
        }
    }
}

/// Parsed API command dispatched from the HTTP server to [`crate::app::App`].
#[derive(Debug)]
pub enum ApiCommand {
    Health {
        reply: ApiReply,
    },
    Status {
        reply: ApiReply,
    },
    ListAccounts {
        reply: ApiReply,
    },
    ListChats {
        account: Option<String>,
        query: Option<String>,
        unread_only: bool,
        archived: ArchivedFilter,
        kind: Option<String>,
        limit: usize,
        offset: usize,
        reply: ApiReply,
    },
    GetChat {
        account: Option<String>,
        chat: ChatId,
        reply: ApiReply,
    },
    ListContacts {
        account: Option<String>,
        query: Option<String>,
        limit: usize,
        reply: ApiReply,
    },
    GetMessages {
        account: Option<String>,
        chat: ChatId,
        before_timestamp: Option<i64>,
        before_id: Option<String>,
        after_timestamp: Option<i64>,
        limit: usize,
        reply: ApiReply,
    },
    RecentMessages {
        account: Option<String>,
        since: Option<i64>,
        incoming_only: bool,
        limit: usize,
        reply: ApiReply,
    },
    SearchMessages {
        account: Option<String>,
        query: String,
        chat: Option<ChatId>,
        limit: usize,
        reply: ApiReply,
    },
    SendText {
        account: Option<String>,
        chat: ChatId,
        text: String,
        reply_to: Option<String>,
        mentions: Vec<String>,
        reply: ApiReply,
    },
    SendFiles {
        account: Option<String>,
        chat: ChatId,
        paths: Vec<String>,
        caption: Option<String>,
        as_document: bool,
        reply_to: Option<String>,
        reply: ApiReply,
    },
    React {
        account: Option<String>,
        chat: ChatId,
        message_id: String,
        emoji: String,
        reply: ApiReply,
    },
    MarkRead {
        account: Option<String>,
        chat: ChatId,
        receipts: Option<bool>,
        reply: ApiReply,
    },
    MarkUnread {
        account: Option<String>,
        chat: ChatId,
        reply: ApiReply,
    },
}

/// Real-time event broadcast to connected `/api/v1/events` SSE clients.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum ApiEvent {
    IncomingMessage {
        account: String,
        chat: ChatId,
        message: ApiMessage,
    },
    MessageUpdated {
        account: String,
        chat: ChatId,
        message: ApiMessage,
    },
    ChatUpdated {
        account: String,
        chat: ApiChat,
    },
    LinkStatus {
        account: String,
        status: String,
    },
}

impl ApiEvent {
    fn event_name(&self) -> &'static str {
        match self {
            Self::IncomingMessage { .. } => "incoming_message",
            Self::MessageUpdated { .. } => "message_updated",
            Self::ChatUpdated { .. } => "chat_updated",
            Self::LinkStatus { .. } => "link_status",
        }
    }

    fn matches(&self, account: Option<&str>, chat: Option<&str>) -> bool {
        let (ev_account, ev_chat) = match self {
            Self::IncomingMessage { account, chat, .. }
            | Self::MessageUpdated { account, chat, .. } => (account.as_str(), Some(chat.as_str())),
            Self::ChatUpdated { account, chat } => (account.as_str(), Some(chat.id.as_str())),
            Self::LinkStatus { account, .. } => (account.as_str(), None),
        };
        if let Some(want) = account
            && ev_account != want
        {
            return false;
        }
        if let Some(want) = chat
            && ev_chat != Some(want)
        {
            return false;
        }
        true
    }
}

/// Account representation returned by the REST API.
#[derive(Clone, Debug, Serialize)]
pub struct ApiAccount {
    pub id: String,
    pub active: bool,
    pub me: Option<String>,
    pub name: Option<String>,
    pub link_status: String,
    pub connected: bool,
    pub unread_chats: u32,
    pub notifications: bool,
}

/// Last message preview attached to an [`ApiChat`].
#[derive(Clone, Debug, Serialize)]
pub struct ApiLastMessage {
    pub from_me: bool,
    pub sender: String,
    pub sender_name: Option<String>,
    pub summary: String,
}

/// Chat representation returned by the REST API.
#[derive(Clone, Debug, Serialize)]
pub struct ApiChat {
    pub id: ChatId,
    pub name: String,
    pub kind: &'static str,
    pub last_activity: i64,
    pub unread: u32,
    pub marked_unread: bool,
    pub archived: bool,
    pub pinned: bool,
    pub muted: bool,
    pub read_only: bool,
    pub participants_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub participants: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last: Option<ApiLastMessage>,
}

impl ApiChat {
    pub fn from_chat(chat: &Chat, include_details: bool) -> Self {
        let now = crate::util::now();
        Self {
            id: chat.id.clone(),
            name: chat.name.clone(),
            kind: chat_kind_str(chat.kind),
            last_activity: chat.last_activity,
            unread: chat.unread,
            marked_unread: chat.marked_unread,
            archived: chat.archived,
            pinned: chat.pinned,
            muted: chat.muted(now),
            read_only: chat.read_only,
            participants_count: chat.participants.len(),
            participants: include_details.then(|| chat.participants.clone()),
            description: include_details
                .then(|| chat.group_description.clone())
                .flatten(),
            last: chat.last.as_ref().map(|last| ApiLastMessage {
                from_me: last.from_me,
                sender: last.sender.clone(),
                sender_name: last.sender_name.clone(),
                summary: last.summary.clone(),
            }),
        }
    }
}

pub fn chat_kind_str(kind: ChatKind) -> &'static str {
    match kind {
        ChatKind::Direct => "direct",
        ChatKind::Group => "group",
        ChatKind::Broadcast => "broadcast",
    }
}

/// Contact representation returned by the REST API.
#[derive(Clone, Debug, Serialize)]
pub struct ApiContact {
    pub id: String,
    pub display_name: Option<String>,
    pub full_name: Option<String>,
    pub first_name: Option<String>,
    pub push_name: Option<String>,
    pub saved: bool,
}

impl ApiContact {
    pub fn from_contact(contact: &Contact) -> Self {
        Self {
            id: contact.id.clone(),
            display_name: contact.display_name().map(str::to_owned),
            full_name: contact.full_name.clone(),
            first_name: contact.first_name.clone(),
            push_name: contact.push_name.clone(),
            saved: contact.saved,
        }
    }
}

/// Reaction on an [`ApiMessage`].
#[derive(Clone, Debug, Serialize)]
pub struct ApiReaction {
    pub sender: String,
    pub emoji: String,
}

/// Compact, JSON-friendly message representation returned by the REST API.
#[derive(Clone, Debug, Serialize)]
pub struct ApiMessage {
    pub id: String,
    pub chat: ChatId,
    pub sender: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender_name: Option<String>,
    pub from_me: bool,
    pub timestamp: i64,
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub summary: String,
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quoted_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quoted_summary: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reactions: Vec<ApiReaction>,
    pub edited: bool,
    pub forwarded: bool,
}

impl ApiMessage {
    pub fn from_message(message: &Message) -> Self {
        let (kind, text, media_path) = match &message.content {
            Content::Text { text, .. } => ("text", Some(text.clone()), None),
            Content::Interactive { text, .. } => ("interactive", Some(text.clone()), None),
            Content::Image { caption, media, .. } => (
                "image",
                caption.clone(),
                media.path.as_ref().map(|p| p.display().to_string()),
            ),
            Content::Video { caption, media, .. } => (
                "video",
                caption.clone(),
                media.path.as_ref().map(|p| p.display().to_string()),
            ),
            Content::Audio {
                media, voice_note, ..
            } => (
                if *voice_note { "voice" } else { "audio" },
                None,
                media.path.as_ref().map(|p| p.display().to_string()),
            ),
            Content::Document {
                media,
                file_name,
                caption,
                ..
            } => (
                "document",
                caption.clone().or_else(|| Some(file_name.clone())),
                media.path.as_ref().map(|p| p.display().to_string()),
            ),
            Content::Sticker { media, .. } => (
                "sticker",
                None,
                media.path.as_ref().map(|p| p.display().to_string()),
            ),
            Content::StickerPack { name, caption, .. } => (
                "sticker_pack",
                caption.clone().or_else(|| Some(name.clone())),
                None,
            ),
            Content::Location { name, address, .. } => {
                ("location", name.clone().or_else(|| address.clone()), None)
            }
            Content::LiveLocation { .. } => ("live_location", None, None),
            Content::Contact { display_name, .. } => ("contact", Some(display_name.clone()), None),
            Content::Poll { question, .. } => ("poll", Some(question.clone()), None),
            Content::Revoked => ("revoked", None, None),
            Content::Call { .. } => ("call", None, None),
            Content::DisappearingTimer { .. } => ("disappearing_timer", None, None),
            Content::PhoneOnly { .. } => ("phone_only", None, None),
            Content::Unsupported { .. } => ("unsupported", None, None),
        };
        let status = match message.status {
            Delivery::None => "none",
            Delivery::Pending => "pending",
            Delivery::Sent => "sent",
            Delivery::Delivered => "delivered",
            Delivery::Read => "read",
            Delivery::Played => "played",
            Delivery::Failed => "failed",
        };
        Self {
            id: message.id.clone(),
            chat: message.chat.clone(),
            sender: message.sender.clone(),
            sender_name: message.sender_name.clone(),
            from_me: message.from_me,
            timestamp: message.timestamp,
            kind,
            text,
            summary: message.summary(),
            status,
            media_path,
            quoted_id: message.quoted.as_ref().map(|q| q.id.clone()),
            quoted_summary: message.quoted.as_ref().map(|q| q.summary.clone()),
            reactions: message
                .reactions
                .iter()
                .map(|r| ApiReaction {
                    sender: r.sender.clone(),
                    emoji: r.emoji.clone(),
                })
                .collect(),
            edited: message.edited,
            forwarded: message.forwarded,
        }
    }
}

/// Request body for `POST /api/v1/chats/{jid}/messages`.
#[derive(Debug, Deserialize)]
struct SendTextBody {
    text: String,
    #[serde(default)]
    reply_to: Option<String>,
    #[serde(default)]
    mentions: Vec<String>,
    #[serde(default)]
    account: Option<String>,
}

/// Request body for `POST /api/v1/chats/{jid}/files`.
#[derive(Debug, Deserialize)]
struct SendFilesBody {
    paths: Vec<String>,
    #[serde(default)]
    caption: Option<String>,
    #[serde(default)]
    as_document: bool,
    #[serde(default)]
    reply_to: Option<String>,
    #[serde(default)]
    account: Option<String>,
}

/// Request body for `POST /api/v1/chats/{jid}/react`.
#[derive(Debug, Deserialize)]
struct ReactBody {
    message_id: String,
    #[serde(default)]
    emoji: String,
    #[serde(default)]
    account: Option<String>,
}

/// Request body for `POST /api/v1/chats/{jid}/read`.
#[derive(Debug, Default, Deserialize)]
struct MarkReadBody {
    #[serde(default)]
    receipts: Option<bool>,
    #[serde(default)]
    account: Option<String>,
}

/// Request body for `POST /api/v1/chats/{jid}/unread`.
#[derive(Debug, Default, Deserialize)]
struct MarkUnreadBody {
    #[serde(default)]
    account: Option<String>,
}

/// Running handle for the local REST API background server.
pub struct LocalApiServer {
    config: LocalApiSettings,
    bound_addr: Option<SocketAddr>,
    last_error: Option<String>,
    commands_rx: std_mpsc::Receiver<ApiCommand>,
    events_tx: broadcast::Sender<ApiEvent>,
    shutdown_tx: Option<watch::Sender<bool>>,
    thread: Option<JoinHandle<()>>,
}

impl LocalApiServer {
    /// Starts the local REST API server on `127.0.0.1:<config.port>`.
    pub fn start(config: LocalApiSettings, waker: Waker) -> Self {
        let (commands_tx, commands_rx) = std_mpsc::channel();
        let (events_tx, _) = broadcast::channel(256);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (ready_tx, ready_rx) = std_mpsc::channel::<Result<SocketAddr, String>>();

        let server_config = config.clone();
        let events_for_thread = events_tx.clone();
        let thread = std::thread::Builder::new()
            .name("zapfast-local-api".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(err) => {
                        let _ = ready_tx.send(Err(format!("tokio runtime failed: {err}")));
                        return;
                    }
                };
                runtime.block_on(run_server(
                    server_config,
                    commands_tx,
                    events_for_thread,
                    waker,
                    shutdown_rx,
                    ready_tx,
                ));
            });

        let (bound_addr, last_error, thread) = match thread {
            Ok(handle) => match ready_rx.recv_timeout(Duration::from_secs(3)) {
                Ok(Ok(addr)) => {
                    log::info!(
                        "local REST API listening on http://{addr} (Swagger: http://{addr}/docs)"
                    );
                    (Some(addr), None, Some(handle))
                }
                Ok(Err(err)) => {
                    log::warn!("local REST API failed to start: {err}");
                    let _ = handle.join();
                    (None, Some(err), None)
                }
                Err(_) => {
                    log::warn!("local REST API timed out while starting");
                    let _ = shutdown_tx.send(true);
                    let _ = handle.join();
                    (None, Some("Timed out while starting server".into()), None)
                }
            },
            Err(err) => (
                None,
                Some(format!("Failed to spawn server thread: {err}")),
                None,
            ),
        };

        Self {
            config,
            bound_addr,
            last_error,
            commands_rx,
            events_tx,
            shutdown_tx: Some(shutdown_tx),
            thread,
        }
    }

    pub fn config(&self) -> &LocalApiSettings {
        &self.config
    }

    pub fn bound_addr(&self) -> Option<SocketAddr> {
        self.bound_addr
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Drains pending API commands sent by HTTP handlers.
    pub fn poll_commands(&self) -> Vec<ApiCommand> {
        let mut out = Vec::new();
        while let Ok(cmd) = self.commands_rx.try_recv() {
            out.push(cmd);
        }
        out
    }

    /// Publishes an event to any connected `/api/v1/events` SSE clients.
    pub fn publish(&self, event: ApiEvent) {
        let _ = self.events_tx.send(event);
    }

    /// Stops the listener and joins its thread cleanly.
    pub fn stop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
        self.bound_addr = None;
    }
}

impl Drop for LocalApiServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Generates a random 64-character hex bearer token (256-bit) using `getrandom`.
pub fn generate_token() -> String {
    let mut bytes = [0u8; 32];
    if getrandom::fill(&mut bytes).is_ok() {
        crate::settings::hex(&bytes)
    } else {
        format!("{:032x}{:032x}", crate::util::now(), std::process::id())
    }
}

async fn run_server(
    config: LocalApiSettings,
    commands_tx: std_mpsc::Sender<ApiCommand>,
    events_tx: broadcast::Sender<ApiEvent>,
    waker: Waker,
    mut shutdown_rx: watch::Receiver<bool>,
    ready_tx: std_mpsc::Sender<Result<SocketAddr, String>>,
) {
    let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, config.port));
    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(err) => {
            let _ = ready_tx.send(Err(format!("Could not bind {addr}: {err}")));
            return;
        }
    };
    let bound = match listener.local_addr() {
        Ok(addr) => addr,
        Err(err) => {
            let _ = ready_tx.send(Err(format!("Could not read local address: {err}")));
            return;
        }
    };
    let _ = ready_tx.send(Ok(bound));

    let state = ServerState {
        port: bound.port(),
        token: config.token,
        commands_tx,
        events_tx,
        waker,
    };

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _peer)) => {
                        let state = state.clone();
                        let shutdown = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let _ = handle_connection(stream, state, shutdown).await;
                        });
                    }
                    Err(err) => {
                        log::debug!("local API accept error: {err}");
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
struct ServerState {
    port: u16,
    token: String,
    commands_tx: std_mpsc::Sender<ApiCommand>,
    events_tx: broadcast::Sender<ApiEvent>,
    waker: Waker,
}

impl ServerState {
    fn dispatch_sync(&self, cmd: ApiCommand) -> Result<(), ApiResponse> {
        self.commands_tx
            .send(cmd)
            .map_err(|_| ApiResponse::error(503, "ZapFast app is shutting down"))?;
        self.waker.wake();
        Ok(())
    }

    async fn ask(&self, make_cmd: impl FnOnce(ApiReply) -> ApiCommand) -> ApiResponse {
        let (tx, rx) = oneshot::channel();
        if let Err(resp) = self.dispatch_sync(make_cmd(tx)) {
            return resp;
        }
        match tokio::time::timeout(REQUEST_TIMEOUT, rx).await {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => ApiResponse::error(503, "ZapFast closed the request without replying"),
            Err(_) => ApiResponse::error(504, "Timed out waiting for ZapFast"),
        }
    }

    fn authorized(
        &self,
        headers: &HashMap<String, String>,
        query: &HashMap<String, String>,
    ) -> bool {
        // Fail closed: an API key is always required for /api/v1/*.
        if self.token.is_empty() {
            return false;
        }
        if let Some(auth) = headers.get("authorization")
            && let Some(bearer) = auth
                .strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
            && constant_time_eq(bearer.trim().as_bytes(), self.token.as_bytes())
        {
            return true;
        }
        if let Some(token) = query.get("token")
            && constant_time_eq(token.as_bytes(), self.token.as_bytes())
        {
            return true;
        }
        false
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

struct HttpRequest {
    method: String,
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

async fn read_request(
    reader: &mut BufReader<TcpStream>,
) -> Result<Option<HttpRequest>, ApiResponse> {
    let mut request_line = String::new();
    let n = reader
        .read_line(&mut request_line)
        .await
        .map_err(|err| ApiResponse::error(400, format!("Read error: {err}")))?;
    if n == 0 {
        return Ok(None);
    }
    let request_line = request_line.trim_end_matches(['\r', '\n']);
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| ApiResponse::error(400, "Malformed request line"))?
        .to_ascii_uppercase();
    let raw_target = parts
        .next()
        .ok_or_else(|| ApiResponse::error(400, "Missing request target"))?;

    let mut headers = HashMap::new();
    for _ in 0..MAX_HEADER_LINES {
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|err| ApiResponse::error(400, format!("Header read error: {err}")))?;
        if read == 0 {
            break;
        }
        let line = line.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }

    let content_length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if content_length > MAX_BODY_BYTES {
        return Err(ApiResponse::error(413, "Request body too large"));
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader
            .read_exact(&mut body)
            .await
            .map_err(|err| ApiResponse::error(400, format!("Body read error: {err}")))?;
    }

    let (raw_path, raw_query) = raw_target
        .split_once('?')
        .map(|(p, q)| (p, Some(q)))
        .unwrap_or((raw_target, None));
    let query = raw_query.map(parse_query).unwrap_or_default();

    Ok(Some(HttpRequest {
        method,
        path: raw_path.to_owned(),
        query,
        headers,
        body,
    }))
}

async fn handle_connection(
    stream: TcpStream,
    state: ServerState,
    shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let request = match read_request(&mut reader).await {
        Ok(Some(req)) => req,
        Ok(None) => return Ok(()),
        Err(resp) => {
            let mut stream = reader.into_inner();
            write_response(&mut stream, &resp, state.port).await?;
            return Ok(());
        }
    };
    let mut stream = reader.into_inner();

    if request.method == "OPTIONS" {
        let resp = ApiResponse::empty(204);
        write_response(&mut stream, &resp, state.port).await?;
        return Ok(());
    }

    // SSE stream is handled directly on the TCP stream.
    if request.method == "GET" && request.path == "/api/v1/events" {
        if !state.authorized(&request.headers, &request.query) {
            let resp = ApiResponse::error(401, "Missing or invalid Bearer token");
            write_response(&mut stream, &resp, state.port).await?;
            return Ok(());
        }
        return serve_sse(stream, state, request.query, shutdown).await;
    }

    let response = route(request, &state).await;
    write_response(&mut stream, &response, state.port).await
}

async fn serve_sse(
    mut stream: TcpStream,
    state: ServerState,
    query: HashMap<String, String>,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let account_filter = query.get("account").cloned();
    let chat_filter = query.get("chat").cloned();
    let mut rx = state.events_tx.subscribe();

    let header = format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: text/event-stream; charset=utf-8\r\n\
         Cache-Control: no-cache\r\n\
         Connection: keep-alive\r\n\
         Access-Control-Allow-Origin: http://127.0.0.1:{}\r\n\
         \r\n\
         : connected\n\n",
        state.port
    );
    stream.write_all(header.as_bytes()).await?;
    stream.flush().await?;

    let mut keepalive = tokio::time::interval(SSE_KEEPALIVE);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    keepalive.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = keepalive.tick() => {
                if stream.write_all(b": keepalive\n\n").await.is_err() {
                    break;
                }
                let _ = stream.flush().await;
            }
            received = rx.recv() => {
                match received {
                    Ok(event) => {
                        if !event.matches(account_filter.as_deref(), chat_filter.as_deref()) {
                            continue;
                        }
                        if let Ok(json) = serde_json::to_string(&event) {
                            let frame = format!("event: {}\ndata: {json}\n\n", event.event_name());
                            if stream.write_all(frame.as_bytes()).await.is_err() {
                                break;
                            }
                            let _ = stream.flush().await;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        let note = format!(": skipped {skipped} events\n\n");
                        if stream.write_all(note.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
    Ok(())
}

async fn route(req: HttpRequest, state: &ServerState) -> ApiResponse {
    // Public local discovery & docs routes (bound strictly to 127.0.0.1).
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/health") => return state.ask(|reply| ApiCommand::Health { reply }).await,
        ("GET", "/openapi.json") => {
            return ApiResponse::json(200, &openapi_spec(state.port));
        }
        ("GET", "/docs" | "/docs/") => return ApiResponse::html(200, swagger_ui_html()),
        ("GET", "/swagger" | "/swagger/" | "/") => return ApiResponse::redirect("/docs"),
        _ => {}
    }

    if !req.path.starts_with("/api/v1/") {
        return ApiResponse::error(404, format!("Not found: {} {}", req.method, req.path));
    }

    if !state.authorized(&req.headers, &req.query) {
        return ApiResponse::error(401, "Missing or invalid Bearer token");
    }

    let sub = &req.path["/api/v1".len()..];
    match (req.method.as_str(), sub) {
        ("GET", "/status") => state.ask(|reply| ApiCommand::Status { reply }).await,
        ("GET", "/accounts") => state.ask(|reply| ApiCommand::ListAccounts { reply }).await,
        ("GET", "/chats") => {
            let account = req.query.get("account").cloned();
            let query = req
                .query
                .get("query")
                .or_else(|| req.query.get("q"))
                .cloned();
            let unread_only = parse_bool(req.query.get("unread_only").map(String::as_str));
            let archived = ArchivedFilter::parse(req.query.get("archived").map(String::as_str));
            let kind = req.query.get("kind").cloned();
            let limit = parse_limit(req.query.get("limit"), DEFAULT_LIMIT, MAX_LIMIT);
            let offset = req
                .query
                .get("offset")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            state
                .ask(|reply| ApiCommand::ListChats {
                    account,
                    query,
                    unread_only,
                    archived,
                    kind,
                    limit,
                    offset,
                    reply,
                })
                .await
        }
        ("GET", "/contacts") => {
            let account = req.query.get("account").cloned();
            let query = req
                .query
                .get("query")
                .or_else(|| req.query.get("q"))
                .cloned();
            let limit = parse_limit(req.query.get("limit"), DEFAULT_LIMIT, MAX_LIMIT);
            state
                .ask(|reply| ApiCommand::ListContacts {
                    account,
                    query,
                    limit,
                    reply,
                })
                .await
        }
        ("GET", "/messages/recent") => {
            let account = req.query.get("account").cloned();
            let since = req.query.get("since").and_then(|s| s.parse::<i64>().ok());
            let incoming_only = parse_bool(req.query.get("incoming_only").map(String::as_str));
            let limit = parse_limit(req.query.get("limit"), DEFAULT_LIMIT, MAX_MESSAGE_LIMIT);
            state
                .ask(|reply| ApiCommand::RecentMessages {
                    account,
                    since,
                    incoming_only,
                    limit,
                    reply,
                })
                .await
        }
        ("GET", "/messages/search") => {
            let Some(query) = req
                .query
                .get("q")
                .or_else(|| req.query.get("query"))
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
            else {
                return ApiResponse::error(400, "Missing required query parameter 'q'");
            };
            let account = req.query.get("account").cloned();
            let chat = req.query.get("chat").cloned();
            let limit = parse_limit(req.query.get("limit"), DEFAULT_LIMIT, MAX_MESSAGE_LIMIT);
            state
                .ask(|reply| ApiCommand::SearchMessages {
                    account,
                    query,
                    chat,
                    limit,
                    reply,
                })
                .await
        }
        _ => route_chat_subpath(&req, sub, state).await,
    }
}

async fn route_chat_subpath(req: &HttpRequest, sub: &str, state: &ServerState) -> ApiResponse {
    let Some(rest) = sub.strip_prefix("/chats/") else {
        return ApiResponse::error(404, format!("Not found: {} {}", req.method, req.path));
    };
    let mut segments = rest.split('/');
    let Some(raw_jid) = segments.next().filter(|s| !s.is_empty()) else {
        return ApiResponse::error(400, "Missing chat JID");
    };
    let chat = percent_decode(raw_jid);
    let action = segments.next();
    if segments.next().is_some() {
        return ApiResponse::error(404, format!("Not found: {} {}", req.method, req.path));
    }

    match (req.method.as_str(), action) {
        ("GET", None) => {
            let account = req.query.get("account").cloned();
            state
                .ask(|reply| ApiCommand::GetChat {
                    account,
                    chat,
                    reply,
                })
                .await
        }
        ("GET", Some("messages")) => {
            let account = req.query.get("account").cloned();
            let before_timestamp = req
                .query
                .get("before_timestamp")
                .and_then(|s| s.parse::<i64>().ok());
            let before_id = req.query.get("before_id").cloned();
            let after_timestamp = req
                .query
                .get("after_timestamp")
                .and_then(|s| s.parse::<i64>().ok());
            let limit = parse_limit(req.query.get("limit"), DEFAULT_LIMIT, MAX_MESSAGE_LIMIT);
            state
                .ask(|reply| ApiCommand::GetMessages {
                    account,
                    chat,
                    before_timestamp,
                    before_id,
                    after_timestamp,
                    limit,
                    reply,
                })
                .await
        }
        ("POST", Some("messages")) => {
            let body: SendTextBody = match serde_json::from_slice(&req.body) {
                Ok(parsed) => parsed,
                Err(err) => return ApiResponse::error(400, format!("Invalid JSON body: {err}")),
            };
            if body.text.trim().is_empty() {
                return ApiResponse::error(400, "Field 'text' must not be empty");
            }
            let account = body.account.or_else(|| req.query.get("account").cloned());
            state
                .ask(|reply| ApiCommand::SendText {
                    account,
                    chat,
                    text: body.text,
                    reply_to: body.reply_to,
                    mentions: body.mentions,
                    reply,
                })
                .await
        }
        ("POST", Some("files")) => {
            let body: SendFilesBody = match serde_json::from_slice(&req.body) {
                Ok(parsed) => parsed,
                Err(err) => return ApiResponse::error(400, format!("Invalid JSON body: {err}")),
            };
            if body.paths.is_empty() {
                return ApiResponse::error(
                    400,
                    "Field 'paths' must contain at least one file path",
                );
            }
            let account = body.account.or_else(|| req.query.get("account").cloned());
            state
                .ask(|reply| ApiCommand::SendFiles {
                    account,
                    chat,
                    paths: body.paths,
                    caption: body.caption,
                    as_document: body.as_document,
                    reply_to: body.reply_to,
                    reply,
                })
                .await
        }
        ("POST", Some("react")) => {
            let body: ReactBody = match serde_json::from_slice(&req.body) {
                Ok(parsed) => parsed,
                Err(err) => return ApiResponse::error(400, format!("Invalid JSON body: {err}")),
            };
            if body.message_id.trim().is_empty() {
                return ApiResponse::error(400, "Field 'message_id' must not be empty");
            }
            let account = body.account.or_else(|| req.query.get("account").cloned());
            state
                .ask(|reply| ApiCommand::React {
                    account,
                    chat,
                    message_id: body.message_id,
                    emoji: body.emoji,
                    reply,
                })
                .await
        }
        ("POST", Some("read")) => {
            let body: MarkReadBody = if req.body.is_empty() {
                MarkReadBody::default()
            } else {
                match serde_json::from_slice(&req.body) {
                    Ok(parsed) => parsed,
                    Err(err) => {
                        return ApiResponse::error(400, format!("Invalid JSON body: {err}"));
                    }
                }
            };
            let account = body.account.or_else(|| req.query.get("account").cloned());
            state
                .ask(|reply| ApiCommand::MarkRead {
                    account,
                    chat,
                    receipts: body.receipts,
                    reply,
                })
                .await
        }
        ("POST", Some("unread")) => {
            let body: MarkUnreadBody = if req.body.is_empty() {
                MarkUnreadBody::default()
            } else {
                match serde_json::from_slice(&req.body) {
                    Ok(parsed) => parsed,
                    Err(err) => {
                        return ApiResponse::error(400, format!("Invalid JSON body: {err}"));
                    }
                }
            };
            let account = body.account.or_else(|| req.query.get("account").cloned());
            state
                .ask(|reply| ApiCommand::MarkUnread {
                    account,
                    chat,
                    reply,
                })
                .await
        }
        _ => ApiResponse::error(404, format!("Not found: {} {}", req.method, req.path)),
    }
}

async fn write_response(
    stream: &mut TcpStream,
    resp: &ApiResponse,
    port: u16,
) -> std::io::Result<()> {
    let reason = status_reason(resp.status);
    let mut header = format!(
        "HTTP/1.1 {} {reason}\r\n\
         Content-Type: {}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         Access-Control-Allow-Origin: http://127.0.0.1:{port}\r\n\
         Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Authorization, Content-Type\r\n",
        resp.status,
        resp.content_type,
        resp.body.len()
    );
    if let Some(location) = &resp.location {
        header.push_str(&format!("Location: {location}\r\n"));
    }
    header.push_str("\r\n");
    stream.write_all(header.as_bytes()).await?;
    if !resp.body.is_empty() {
        stream.write_all(&resp.body).await?;
    }
    stream.flush().await
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        302 => "Found",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Payload Too Large",
        423 => "Locked",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Unknown",
    }
}

fn parse_query(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push(((h << 4) | l) as u8);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_bool(raw: Option<&str>) -> bool {
    matches!(
        raw.map(str::to_ascii_lowercase).as_deref(),
        Some("1" | "true" | "yes" | "on")
    )
}

fn parse_limit(raw: Option<&String>, default: usize, max: usize) -> usize {
    raw.and_then(|s| s.parse::<usize>().ok())
        .map(|v| v.clamp(1, max))
        .unwrap_or(default)
}

/// Interactive Swagger UI page served at `/docs` (with `/swagger` redirect).
pub fn swagger_ui_html() -> String {
    r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>ZapFast Local API — Swagger UI</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
  <style>
    body { margin: 0; background: #fafafa; font-family: -apple-system, BlinkMacSystemFont, sans-serif; }
    .offline-note { display: none; max-width: 680px; margin: 48px auto; padding: 24px; background: #fff; border: 1px solid #e2e8f0; border-radius: 8px; }
  </style>
</head>
<body>
  <div id="swagger-ui"></div>
  <div id="offline" class="offline-note">
    <h2>ZapFast Local REST API</h2>
    <p>Swagger UI assets could not be loaded from CDN (offline?). The OpenAPI 3.0.3 schema is still available directly at <a href="/openapi.json"><code>/openapi.json</code></a>.</p>
  </div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = function () {
      if (typeof SwaggerUIBundle === "undefined") {
        document.getElementById("offline").style.display = "block";
        return;
      }
      window.ui = SwaggerUIBundle({
        url: "/openapi.json",
        dom_id: "#swagger-ui",
        deepLinking: true,
        persistAuthorization: true,
        presets: [SwaggerUIBundle.presets.apis]
      });
    };
  </script>
</body>
</html>"##
        .to_owned()
}

/// Complete OpenAPI 3.0.3 document served at `/openapi.json`.
pub fn openapi_spec(port: u16) -> serde_json::Value {
    serde_json::json!({
        "openapi": "3.0.3",
        "info": {
            "title": "ZapFast Local REST API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Opt-in localhost-only REST API to list chats, read/search/stream messages, and send messages through a running ZapFast instance. All /api/v1/* endpoints require Authorization: Bearer <api_key>."
        },
        "servers": [
            { "url": format!("http://127.0.0.1:{port}"), "description": "Local ZapFast instance" }
        ],
        "security": [{ "bearerAuth": [] }],
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": "Auto-generated API key from ZapFast Settings -> Local API."
                }
            },
            "schemas": {
                "Error": {
                    "type": "object",
                    "properties": { "error": { "type": "string" } },
                    "required": ["error"]
                },
                "Account": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "active": { "type": "boolean" },
                        "me": { "type": "string", "nullable": true },
                        "name": { "type": "string", "nullable": true },
                        "link_status": { "type": "string" },
                        "connected": { "type": "boolean" },
                        "unread_chats": { "type": "integer" },
                        "notifications": { "type": "boolean" }
                    }
                },
                "Chat": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "example": "595981234567@s.whatsapp.net" },
                        "name": { "type": "string" },
                        "kind": { "type": "string", "enum": ["direct", "group", "broadcast"] },
                        "last_activity": { "type": "integer", "format": "int64" },
                        "unread": { "type": "integer" },
                        "marked_unread": { "type": "boolean" },
                        "archived": { "type": "boolean" },
                        "pinned": { "type": "boolean" },
                        "muted": { "type": "boolean" },
                        "read_only": { "type": "boolean" },
                        "participants_count": { "type": "integer" },
                        "participants": { "type": "array", "items": { "type": "string" } },
                        "description": { "type": "string", "nullable": true },
                        "last": {
                            "type": "object",
                            "nullable": true,
                            "properties": {
                                "from_me": { "type": "boolean" },
                                "sender": { "type": "string" },
                                "sender_name": { "type": "string", "nullable": true },
                                "summary": { "type": "string" }
                            }
                        }
                    }
                },
                "Message": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "chat": { "type": "string" },
                        "sender": { "type": "string" },
                        "sender_name": { "type": "string", "nullable": true },
                        "from_me": { "type": "boolean" },
                        "timestamp": { "type": "integer", "format": "int64" },
                        "kind": { "type": "string" },
                        "text": { "type": "string", "nullable": true },
                        "summary": { "type": "string" },
                        "status": { "type": "string" },
                        "media_path": { "type": "string", "nullable": true },
                        "quoted_id": { "type": "string", "nullable": true },
                        "quoted_summary": { "type": "string", "nullable": true },
                        "reactions": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "sender": { "type": "string" },
                                    "emoji": { "type": "string" }
                                }
                            }
                        },
                        "edited": { "type": "boolean" },
                        "forwarded": { "type": "boolean" }
                    }
                },
                "SendTextRequest": {
                    "type": "object",
                    "required": ["text"],
                    "properties": {
                        "text": { "type": "string", "example": "Hola!" },
                        "reply_to": { "type": "string", "description": "Optional message id in the same chat to quote." },
                        "mentions": { "type": "array", "items": { "type": "string" } },
                        "account": { "type": "string", "description": "Optional account id (defaults to active account)." }
                    }
                },
                "SendFilesRequest": {
                    "type": "object",
                    "required": ["paths"],
                    "properties": {
                        "paths": { "type": "array", "items": { "type": "string" }, "description": "Absolute local file paths." },
                        "caption": { "type": "string" },
                        "as_document": { "type": "boolean", "default": false },
                        "reply_to": { "type": "string" },
                        "account": { "type": "string" }
                    }
                },
                "ReactRequest": {
                    "type": "object",
                    "required": ["message_id"],
                    "properties": {
                        "message_id": { "type": "string" },
                        "emoji": { "type": "string", "example": "👍", "description": "Empty string removes reaction." },
                        "account": { "type": "string" }
                    }
                }
            }
        },
        "paths": {
            "/health": {
                "get": {
                    "tags": ["System"],
                    "summary": "Health check (no auth required)",
                    "security": [],
                    "responses": { "200": { "description": "Server is reachable" } }
                }
            },
            "/api/v1/status": {
                "get": {
                    "tags": ["System"],
                    "summary": "ZapFast status and accounts summary",
                    "responses": { "200": { "description": "App status" } }
                }
            },
            "/api/v1/accounts": {
                "get": {
                    "tags": ["Accounts"],
                    "summary": "List linked WhatsApp accounts",
                    "responses": { "200": { "description": "Accounts list" } }
                }
            },
            "/api/v1/chats": {
                "get": {
                    "tags": ["Chats"],
                    "summary": "List chats",
                    "parameters": [
                        { "name": "account", "in": "query", "schema": { "type": "string" } },
                        { "name": "query", "in": "query", "schema": { "type": "string" }, "description": "Filter by chat name, JID, or last message." },
                        { "name": "unread_only", "in": "query", "schema": { "type": "boolean" } },
                        { "name": "archived", "in": "query", "schema": { "type": "string", "enum": ["exclude", "include", "only"] } },
                        { "name": "kind", "in": "query", "schema": { "type": "string", "enum": ["direct", "group", "broadcast"] } },
                        { "name": "limit", "in": "query", "schema": { "type": "integer", "default": 50 } },
                        { "name": "offset", "in": "query", "schema": { "type": "integer", "default": 0 } }
                    ],
                    "responses": { "200": { "description": "Chats list" } }
                }
            },
            "/api/v1/chats/{jid}": {
                "get": {
                    "tags": ["Chats"],
                    "summary": "Get chat details",
                    "parameters": [
                        { "name": "jid", "in": "path", "required": true, "schema": { "type": "string" } },
                        { "name": "account", "in": "query", "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": { "description": "Chat details" },
                        "404": { "description": "Chat not found" }
                    }
                }
            },
            "/api/v1/contacts": {
                "get": {
                    "tags": ["Contacts"],
                    "summary": "List contacts",
                    "parameters": [
                        { "name": "account", "in": "query", "schema": { "type": "string" } },
                        { "name": "query", "in": "query", "schema": { "type": "string" } },
                        { "name": "limit", "in": "query", "schema": { "type": "integer", "default": 50 } }
                    ],
                    "responses": { "200": { "description": "Contacts list" } }
                }
            },
            "/api/v1/chats/{jid}/messages": {
                "get": {
                    "tags": ["Messages"],
                    "summary": "List messages in a chat (oldest to newest)",
                    "parameters": [
                        { "name": "jid", "in": "path", "required": true, "schema": { "type": "string" } },
                        { "name": "account", "in": "query", "schema": { "type": "string" } },
                        { "name": "limit", "in": "query", "schema": { "type": "integer", "default": 50 } },
                        { "name": "before_timestamp", "in": "query", "schema": { "type": "integer" } },
                        { "name": "before_id", "in": "query", "schema": { "type": "string" } },
                        { "name": "after_timestamp", "in": "query", "schema": { "type": "integer" } }
                    ],
                    "responses": { "200": { "description": "Chat messages" } }
                },
                "post": {
                    "tags": ["Messages"],
                    "summary": "Send a text message to a chat",
                    "parameters": [
                        { "name": "jid", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": { "schema": { "$ref": "#/components/schemas/SendTextRequest" } }
                        }
                    },
                    "responses": {
                        "201": { "description": "Message queued for delivery" },
                        "400": { "description": "Invalid request" },
                        "503": { "description": "Account offline" }
                    }
                }
            },
            "/api/v1/chats/{jid}/files": {
                "post": {
                    "tags": ["Messages"],
                    "summary": "Send local file(s) to a chat",
                    "parameters": [
                        { "name": "jid", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": { "schema": { "$ref": "#/components/schemas/SendFilesRequest" } }
                        }
                    },
                    "responses": { "202": { "description": "Files queued for sending" } }
                }
            },
            "/api/v1/chats/{jid}/react": {
                "post": {
                    "tags": ["Messages"],
                    "summary": "React to a message with an emoji",
                    "parameters": [
                        { "name": "jid", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": { "schema": { "$ref": "#/components/schemas/ReactRequest" } }
                        }
                    },
                    "responses": { "200": { "description": "Reaction sent" } }
                }
            },
            "/api/v1/chats/{jid}/read": {
                "post": {
                    "tags": ["Chats"],
                    "summary": "Mark chat as read",
                    "parameters": [
                        { "name": "jid", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "requestBody": {
                        "required": false,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "receipts": { "type": "boolean" },
                                        "account": { "type": "string" }
                                    }
                                }
                            }
                        }
                    },
                    "responses": { "200": { "description": "Marked as read" } }
                }
            },
            "/api/v1/chats/{jid}/unread": {
                "post": {
                    "tags": ["Chats"],
                    "summary": "Mark chat as unread",
                    "parameters": [
                        { "name": "jid", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": { "200": { "description": "Marked as unread" } }
                }
            },
            "/api/v1/messages/recent": {
                "get": {
                    "tags": ["Messages"],
                    "summary": "List recent messages across all unlocked chats (newest first)",
                    "parameters": [
                        { "name": "account", "in": "query", "schema": { "type": "string" } },
                        { "name": "since", "in": "query", "schema": { "type": "integer" }, "description": "Minimum Unix timestamp (seconds)." },
                        { "name": "incoming_only", "in": "query", "schema": { "type": "boolean", "default": false } },
                        { "name": "limit", "in": "query", "schema": { "type": "integer", "default": 50 } }
                    ],
                    "responses": { "200": { "description": "Recent messages" } }
                }
            },
            "/api/v1/messages/search": {
                "get": {
                    "tags": ["Messages"],
                    "summary": "Search messages across chats or within one chat",
                    "parameters": [
                        { "name": "q", "in": "query", "required": true, "schema": { "type": "string" } },
                        { "name": "chat", "in": "query", "schema": { "type": "string" } },
                        { "name": "account", "in": "query", "schema": { "type": "string" } },
                        { "name": "limit", "in": "query", "schema": { "type": "integer", "default": 50 } }
                    ],
                    "responses": { "200": { "description": "Matching messages" } }
                }
            },
            "/api/v1/events": {
                "get": {
                    "tags": ["Events"],
                    "summary": "Real-time Server-Sent Events (SSE) stream of incoming messages and updates",
                    "parameters": [
                        { "name": "account", "in": "query", "schema": { "type": "string" } },
                        { "name": "chat", "in": "query", "schema": { "type": "string" } },
                        { "name": "token", "in": "query", "schema": { "type": "string" }, "description": "Bearer token for EventSource clients that cannot set headers." }
                    ],
                    "responses": {
                        "200": {
                            "description": "text/event-stream of incoming_message, message_updated, chat_updated, link_status"
                        }
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream as StdTcpStream;

    fn http_get(addr: SocketAddr, path: &str, auth: Option<&str>) -> String {
        let mut stream = StdTcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n");
        if let Some(token) = auth {
            req.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        let mut out = String::new();
        let _ = stream.read_to_string(&mut out);
        out
    }

    #[test]
    fn swagger_openapi_and_bearer_auth_work() {
        let mut server = LocalApiServer::start(
            LocalApiSettings {
                enabled: true,
                port: 0,
                token: "secret-123".into(),
            },
            Waker::default(),
        );
        let addr = server.bound_addr().expect("bound on loopback");
        assert!(addr.ip().is_loopback());

        // Swagger UI & OpenAPI JSON are served locally without needing app tick.
        let docs = http_get(addr, "/docs", None);
        assert!(docs.starts_with("HTTP/1.1 200 OK"));
        assert!(docs.contains("SwaggerUIBundle"));

        let redirect = http_get(addr, "/swagger", None);
        assert!(redirect.starts_with("HTTP/1.1 302 Found"));
        assert!(redirect.contains("Location: /docs"));

        let spec = http_get(addr, "/openapi.json", None);
        assert!(spec.starts_with("HTTP/1.1 200 OK"));
        assert!(spec.contains("\"openapi\":\"3.0.3\""));
        assert!(spec.contains("/api/v1/chats/{jid}/messages"));

        // Protected API route rejects missing or wrong token.
        let unauth = http_get(addr, "/api/v1/chats", None);
        assert!(unauth.starts_with("HTTP/1.1 401 Unauthorized"));

        let wrong = http_get(addr, "/api/v1/chats", Some("nope"));
        assert!(wrong.starts_with("HTTP/1.1 401 Unauthorized"));

        // Authorized route dispatches ApiCommand to app receiver.
        let responder =
            std::thread::spawn(move || http_get(addr, "/api/v1/accounts", Some("secret-123")));
        let mut got = None;
        for _ in 0..50 {
            let cmds = server.poll_commands();
            if let Some(cmd) = cmds.into_iter().next() {
                got = Some(cmd);
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        match got.expect("received ListAccounts command") {
            ApiCommand::ListAccounts { reply } => {
                let _ = reply.send(ApiResponse::json(200, &serde_json::json!({"accounts": []})));
            }
            other => panic!("unexpected command: {other:?}"),
        }
        let ok = responder.join().unwrap();
        assert!(ok.starts_with("HTTP/1.1 200 OK"));
        assert!(ok.contains(r#"{"accounts":[]}"#));

        server.stop();
    }

    #[test]
    fn empty_token_fails_closed_and_generated_token_is_256_bit() {
        let token = generate_token();
        assert_eq!(token.len(), 64);
        assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));

        let mut server = LocalApiServer::start(
            LocalApiSettings {
                enabled: true,
                port: 0,
                token: String::new(),
            },
            Waker::default(),
        );
        let addr = server.bound_addr().expect("bound on loopback");
        let resp = http_get(addr, "/api/v1/status", None);
        assert!(resp.starts_with("HTTP/1.1 401 Unauthorized"));
        server.stop();
    }

    #[test]
    fn percent_decoding_handles_jids_and_queries() {
        assert_eq!(
            percent_decode("595981234567%40s.whatsapp.net"),
            "595981234567@s.whatsapp.net"
        );
        let q = parse_query("q=hola+mundo&unread_only=true&limit=25");
        assert_eq!(q.get("q").map(String::as_str), Some("hola mundo"));
        assert_eq!(q.get("unread_only").map(String::as_str), Some("true"));
        assert_eq!(q.get("limit").map(String::as_str), Some("25"));
    }
}
