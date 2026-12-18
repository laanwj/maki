use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::error::Error;
use std::fs;
use std::future::Future;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use maki_providers::headers::parse_headers;
use maki_providers::http::error_chain;
use maki_providers::{IMAGE_PLACEHOLDER, ImageMediaType, ImageSource};
use maki_providers::{strip_provider_keys, with_system_trust};
use maki_storage::{StateDir, blocking};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderName, HeaderValue};
use reqwest::redirect::{Action, Attempt, Policy};
use reqwest::{Certificate, Client, ClientBuilder, Error as ReqwestError, StatusCode};
#[allow(deprecated)]
use rmcp::model::LoggingMessageNotificationParam;
use rmcp::model::{
    AudioContent, CallToolRequest, CallToolRequestMethod, CallToolRequestParams,
    CancelledNotification, CancelledNotificationParam, ClientCapabilities, ClientConfig,
    ClientNotification, ClientRequest, ConstString, ContentBlock, CustomNotification,
    CustomRequest, EmbeddedResource, ErrorCode, ErrorData, GetPromptRequestParams, ImageContent,
    Implementation, InitializeResult, InitializeResultMethod, ListPromptsRequest,
    ListPromptsRequestMethod, ListResourcesRequest, ListResourcesRequestMethod, ListToolsRequest,
    ListToolsRequestMethod, MetaObject, PaginatedRequestParams, ProgressNotificationParam,
    ProgressToken, Prompt, ProtocolVersion, ReadResourceRequest, ReadResourceRequestMethod,
    ReadResourceRequestParams, RequestId, RequestMetaObject, Resource, ResourceContents, Role,
    ServerResult, TextContent, Tool,
};
use rmcp::service::{
    ClientInitializeError, NotificationContext, Peer, PeerRequestOptions, RequestHandle,
    RunningService,
};
use rmcp::transport::async_rw::AsyncRwTransport;
use rmcp::transport::common::http_header::{HEADER_LAST_EVENT_ID, HEADER_SESSION_ID};
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransportConfig, StreamableHttpError,
};
use rmcp::transport::{
    AuthClient, AuthorizationManager, DynamicTransportError, IntoTransport,
    StreamableHttpClientTransport,
};
use rmcp::{ClientHandler as RmcpClientHandler, RoleClient, ServiceError, ServiceExt};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::{Notify, broadcast, mpsc};
use tokio::time::{sleep, timeout};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info, warn};

use super::config::{ServerConfig, Transport};
use super::error::McpError;
use super::executor::{
    CALL_EVENTS_META_KEY, CALL_ROUTE_META_KEY, CallMetadata, EXECUTOR_MAX_LINE_BYTES,
    EXECUTOR_SERVER_NAME, INSTRUCTIONS_META_KEY, LOG_NOTIFICATION_METHOD, LogPayload,
    TOOL_OUTPUT_NOTIFICATION_METHOD, TOOL_PROGRESS_NOTIFICATION_METHOD, ToolEventCount,
    ToolOutputParams, ToolProgressParams, WORKSPACE_METHOD, WorkspaceResult,
};
use super::oauth;
use super::push::ExecutorPush;
use crate::{ChildGuard, EventSender, InstructionBlock};

pub(super) const CLIENT_NAME: &str = "maki";
const TOOL_ERROR_CODE: i64 = -1;
const UNTYPED_BLOB: &str = "binary resource";
const UNSUPPORTED_BLOCK: &str = "[unsupported content omitted]";
const RESPONSE_NOTIFICATION_DRAIN: Duration = Duration::from_millis(250);
const CLOSED_CONNECTION_POLL: Duration = Duration::from_millis(10);
const MAX_ORPHAN_PROGRESS: usize = 64;
pub const LOG_PENDING_CAPACITY: usize = 1024;

#[derive(Debug)]
pub enum ToolNotification {
    Output(String),
    Progress(Value),
}

/// Client-side state for one executor tools/call. The server aliases every
/// nested event to its own outer call; `call_id` is the independent brain row.
#[derive(Clone)]
pub struct RoutedToolCall {
    pub metadata: CallMetadata,
    pub call_id: Arc<str>,
    pub events: EventSender,
    pub notifications: UnboundedSender<ToolNotification>,
}

#[derive(Default)]
pub struct NotificationHub {
    generation: NotificationGeneration,
    calls: Mutex<HashMap<Arc<str>, NotificationTrack>>,
    standard: Mutex<StandardProgress>,
    flashes: Mutex<HashMap<u64, UnboundedSender<String>>>,
    logs: Mutex<LogState>,
    next_track: AtomicU64,
    next_route: AtomicU64,
    #[cfg(test)]
    malformed_logs: AtomicU64,
    #[cfg(test)]
    malformed_log_handled: Notify,
}

struct NotificationTrack {
    token: u64,
    call: Arc<CallTrack>,
}

struct CallTrack {
    call_id: Arc<str>,
    events: UnboundedSender<ToolNotification>,
    state: Mutex<CallTrackState>,
    changed: Notify,
}

#[derive(Default)]
struct CallTrackState {
    next_sequence: u64,
    pending: BTreeMap<u64, ToolNotification>,
    closed: bool,
}

#[derive(Default)]
struct StandardProgress {
    routes: HashMap<ProgressToken, StandardTrack>,
    pending: HashMap<ProgressToken, Vec<String>>,
    pending_len: usize,
}

struct StandardTrack {
    registration: u64,
    call_id: Arc<str>,
    events: UnboundedSender<ToolNotification>,
}

pub struct NotificationSubscription {
    hub: Arc<NotificationHub>,
    route: Arc<str>,
    token: u64,
    track: Arc<CallTrack>,
}

pub struct ProgressSubscription {
    hub: Arc<NotificationHub>,
    token: ProgressToken,
    registration: u64,
}

#[derive(Debug, thiserror::Error)]
enum NotificationDrain {
    #[error("tool notification receiver closed after {received} of {expected} accepted events")]
    Closed { expected: u64, received: u64 },
    #[error(
        "tool response declared {expected} events but only {received} arrived within {RESPONSE_NOTIFICATION_DRAIN:?}"
    )]
    Timeout { expected: u64, received: u64 },
}

pub struct FlashSubscription {
    hub: Arc<NotificationHub>,
    token: u64,
    receiver: UnboundedReceiver<String>,
}

#[derive(Default)]
struct LogState {
    watchers: BTreeMap<u64, UnboundedSender<Value>>,
    pending: VecDeque<Value>,
    malformed_warned: bool,
}

pub struct LogSubscription {
    hub: Arc<NotificationHub>,
    token: u64,
    receiver: UnboundedReceiver<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotificationGeneration(u64);

impl Default for NotificationGeneration {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

pub struct NotificationSubscriptions {
    pub generation: NotificationGeneration,
    pub flashes: FlashSubscription,
    pub logs: Option<LogSubscription>,
}

impl NotificationSubscriptions {
    pub(crate) fn new(hub: Arc<NotificationHub>, logs: bool) -> Self {
        Self {
            generation: hub.generation,
            flashes: hub.subscribe_flash(),
            logs: logs.then(|| hub.watch_logs()),
        }
    }
}

impl NotificationHub {
    pub fn generation(&self) -> NotificationGeneration {
        self.generation
    }

    fn next_route(&self) -> Arc<str> {
        let route = self.next_route.fetch_add(1, Ordering::Relaxed);
        Arc::from(format!("maki-route-{route}"))
    }

    fn subscribe(
        self: &Arc<Self>,
        route: Arc<str>,
        call_id: Arc<str>,
        events: UnboundedSender<ToolNotification>,
    ) -> NotificationSubscription {
        let token = self.next_track.fetch_add(1, Ordering::Relaxed);
        let track = Arc::new(CallTrack {
            call_id,
            events,
            state: Mutex::default(),
            changed: Notify::new(),
        });
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                Arc::clone(&route),
                NotificationTrack {
                    token,
                    call: Arc::clone(&track),
                },
            );
        NotificationSubscription {
            hub: Arc::clone(self),
            route,
            token,
            track,
        }
    }

    fn subscribe_progress(
        self: &Arc<Self>,
        token: ProgressToken,
        call_id: Arc<str>,
        events: UnboundedSender<ToolNotification>,
    ) -> ProgressSubscription {
        let registration = self.next_track.fetch_add(1, Ordering::Relaxed);
        let pending = {
            let mut standard = self.standard.lock().unwrap_or_else(PoisonError::into_inner);
            let pending = standard.pending.remove(&token).unwrap_or_default();
            standard.pending_len -= pending.len();
            standard.routes.insert(
                token.clone(),
                StandardTrack {
                    registration,
                    call_id: Arc::clone(&call_id),
                    events: events.clone(),
                },
            );
            pending
        };
        for content in pending {
            if events.send(ToolNotification::Output(content)).is_err() {
                debug!(call_id = &*call_id, "standard progress receiver is closed");
                break;
            }
        }
        ProgressSubscription {
            hub: Arc::clone(self),
            token,
            registration,
        }
    }

    fn route_standard_progress(&self, params: ProgressNotificationParam) {
        let Some(content) = params.message else {
            return;
        };
        let mut standard = self.standard.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(route) = standard.routes.get(&params.progress_token) {
            if route
                .events
                .send(ToolNotification::Output(content))
                .is_err()
            {
                debug!(
                    call_id = &*route.call_id,
                    "standard progress receiver is closed"
                );
            }
            return;
        }
        if standard.pending_len == MAX_ORPHAN_PROGRESS {
            debug!("dropping excess standard progress with no registered route");
            return;
        }
        standard.pending_len += 1;
        standard
            .pending
            .entry(params.progress_token)
            .or_default()
            .push(content);
    }

    pub fn watch_logs(self: &Arc<Self>) -> LogSubscription {
        let token = self.next_track.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = mpsc::unbounded_channel();
        {
            let mut logs = self.logs.lock().unwrap_or_else(PoisonError::into_inner);
            logs.watchers.insert(token, sender.clone());
            for record in logs.pending.drain(..) {
                if sender.send(record).is_err() {
                    break;
                }
            }
        }
        LogSubscription {
            hub: Arc::clone(self),
            token,
            receiver,
        }
    }

    fn route_log(&self, record: Value) {
        let mut logs = self.logs.lock().unwrap_or_else(PoisonError::into_inner);
        let mut record = record;
        while let Some((token, sender)) = logs
            .watchers
            .first_key_value()
            .map(|(token, sender)| (*token, sender.clone()))
        {
            match sender.send(record) {
                Ok(()) => return,
                Err(error) => {
                    record = error.0;
                    logs.watchers.remove(&token);
                }
            }
        }
        if logs.pending.len() == LOG_PENDING_CAPACITY {
            logs.pending.pop_front();
        }
        logs.pending.push_back(record);
    }

    fn invalid_log(&self) {
        #[cfg(test)]
        {
            self.malformed_logs.fetch_add(1, Ordering::Relaxed);
            self.malformed_log_handled.notify_one();
        }
        let mut logs = self.logs.lock().unwrap_or_else(PoisonError::into_inner);
        if logs.malformed_warned {
            return;
        }
        logs.malformed_warned = true;
        warn!(
            method = LOG_NOTIFICATION_METHOD,
            "discarding malformed executor log notification"
        );
    }

    #[cfg(test)]
    async fn wait_for_invalid_logs(&self, expected: u64) {
        loop {
            let handled = self.malformed_log_handled.notified();
            if self.malformed_logs.load(Ordering::Relaxed) >= expected {
                return;
            }
            handled.await;
        }
    }

    /// Flash notices have no backlog: only live subscribers receive the exact
    /// `{ "flash": "text" }` logging-data shape.
    pub fn subscribe_flash(self: &Arc<Self>) -> FlashSubscription {
        let token = self.next_track.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = mpsc::unbounded_channel();
        self.flashes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(token, sender);
        FlashSubscription {
            hub: Arc::clone(self),
            token,
            receiver,
        }
    }

    fn route_output(&self, params: ToolOutputParams) {
        self.route(
            &params.route,
            params.sequence,
            ToolNotification::Output(params.content),
        );
    }

    fn route_progress(&self, params: ToolProgressParams) {
        self.route(
            &params.route,
            params.sequence,
            ToolNotification::Progress(params.payload),
        );
    }

    fn route(&self, route: &str, sequence: u64, event: ToolNotification) {
        let track = self
            .calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(route)
            .map(|track| Arc::clone(&track.call));
        let Some(track) = track else {
            debug!(
                route,
                sequence, "skipping notification without a live tool route"
            );
            return;
        };
        let call_id = &track.call_id;
        let mut state = track.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed || sequence < state.next_sequence {
            debug!(
                call_id = &**call_id,
                sequence, "skipping duplicate or closed tool notification"
            );
            return;
        }
        state.pending.insert(sequence, event);
        while state.pending.contains_key(&state.next_sequence) {
            let sequence = state.next_sequence;
            let event = state.pending.remove(&sequence).expect("present above");
            if track.events.send(event).is_err() {
                debug!(
                    call_id = &**call_id,
                    sequence, "tool notification receiver is closed"
                );
                state.next_sequence = sequence + 1;
                state.pending.clear();
                state.closed = true;
                drop(state);
                track.changed.notify_waiters();
                return;
            }
            state.next_sequence += 1;
        }
        drop(state);
        track.changed.notify_waiters();
    }

    #[allow(deprecated)]
    fn route_logging(&self, params: LoggingMessageNotificationParam) {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct FlashData {
            flash: String,
        }

        let Ok(FlashData { flash }) = serde_json::from_value(params.data) else {
            return;
        };
        self.flashes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, subscriber| subscriber.send(flash.clone()).is_ok());
    }
}

impl NotificationSubscription {
    async fn drained(
        &self,
        expected: u64,
        transport_closed: impl Fn() -> bool,
    ) -> Result<(), NotificationDrain> {
        let result = timeout(RESPONSE_NOTIFICATION_DRAIN, async {
            loop {
                let changed = self.track.changed.notified();
                let (received, closed) = {
                    let state = self
                        .track
                        .state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    (state.next_sequence, state.closed)
                };
                if received >= expected {
                    return Ok(());
                }
                if closed || transport_closed() {
                    return Err(NotificationDrain::Closed { expected, received });
                }
                tokio::select! {
                    () = changed => {}
                    () = sleep(CLOSED_CONNECTION_POLL) => {}
                }
            }
        })
        .await;
        match result {
            Ok(result) => result,
            Err(_) => {
                let received = self
                    .track
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .next_sequence;
                Err(NotificationDrain::Timeout { expected, received })
            }
        }
    }
}

impl Drop for NotificationSubscription {
    fn drop(&mut self) {
        let mut calls = self
            .hub
            .calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if calls
            .get(&self.route)
            .is_some_and(|track| track.token == self.token)
        {
            calls.remove(&self.route);
        }
    }
}

impl Drop for ProgressSubscription {
    fn drop(&mut self) {
        let mut standard = self
            .hub
            .standard
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if standard
            .routes
            .get(&self.token)
            .is_some_and(|route| route.registration == self.registration)
        {
            standard.routes.remove(&self.token);
        }
        if let Some(pending) = standard.pending.remove(&self.token) {
            standard.pending_len -= pending.len();
        }
    }
}

impl FlashSubscription {
    pub async fn recv(&mut self) -> Option<String> {
        self.receiver.recv().await
    }

    pub fn drain(&mut self) -> Vec<String> {
        let mut messages = Vec::new();
        while let Ok(message) = self.receiver.try_recv() {
            messages.push(message);
        }
        messages
    }
}

impl Drop for FlashSubscription {
    fn drop(&mut self) {
        self.hub
            .flashes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.token);
    }
}

impl LogSubscription {
    pub async fn recv(&mut self) -> Option<Value> {
        self.receiver.recv().await
    }

    pub fn try_recv(&mut self) -> Result<Value, mpsc::error::TryRecvError> {
        self.receiver.try_recv()
    }
}

impl Drop for LogSubscription {
    fn drop(&mut self) {
        self.hub
            .logs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .watchers
            .remove(&self.token);
    }
}

#[derive(Clone)]
pub struct ClientHandler {
    info: ClientConfig,
    notifications: Arc<NotificationHub>,
    /// Fires when the server sends `notifications/tools/list_changed`.
    /// Only set for the executor connection; the matching receiver is taken
    /// by `Connection` at construction.
    tools_changed_tx: Option<broadcast::Sender<()>>,
    tools_changed_rx: Arc<Mutex<Option<broadcast::Receiver<()>>>>,
}

impl RmcpClientHandler for ClientHandler {
    async fn on_custom_notification(
        &self,
        notification: CustomNotification,
        _context: NotificationContext<RoleClient>,
    ) {
        if notification.method == LOG_NOTIFICATION_METHOD {
            match notification.params_as::<LogPayload>() {
                Ok(Some(LogPayload { record })) => self.notifications.route_log(record),
                Ok(None) | Err(_) => self.notifications.invalid_log(),
            }
            return;
        }
        let routed = match notification.method.as_str() {
            TOOL_OUTPUT_NOTIFICATION_METHOD => notification
                .params_as::<ToolOutputParams>()
                .map(|params| params.map(|params| self.notifications.route_output(params))),
            TOOL_PROGRESS_NOTIFICATION_METHOD => notification
                .params_as::<ToolProgressParams>()
                .map(|params| params.map(|params| self.notifications.route_progress(params))),
            _ => return,
        };
        match routed {
            Ok(Some(())) => {}
            Ok(None) => debug!(
                method = notification.method,
                "tool notification has no params"
            ),
            Err(error) => {
                debug!(method = notification.method, %error, "invalid tool notification")
            }
        }
    }

    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        if let Some(tx) = &self.tools_changed_tx {
            // Lag is fine: the manager refreshes and reads the latest state.
            let _ = tx.send(());
        }
    }

    async fn on_progress(
        &self,
        params: ProgressNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        self.notifications.route_standard_progress(params);
    }

    #[allow(deprecated)]
    async fn on_logging_message(
        &self,
        params: LoggingMessageNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        self.notifications.route_logging(params);
    }

    fn get_info(&self) -> ClientConfig {
        self.info.clone()
    }
}

impl ClientHandler {
    /// Takes the tools-changed receiver, leaving `None` behind. Called once
    /// by `Connection` at construction; subsequent calls return `None`.
    fn take_tools_changed_rx(&self) -> Option<broadcast::Receiver<()>> {
        self.tools_changed_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait McpTransport: Send + Sync {
    fn call_tool<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
    ) -> BoxFuture<'a, Result<ToolReply, McpError>>;
    /// Routed metadata is an executor kernel concern. Other MCP servers keep
    /// the ordinary tools/call shape.
    fn call_tool_with_metadata<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
        _metadata: CallMetadata,
    ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
        self.call_tool(name, args)
    }
    fn call_tool_with_route<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
        route: RoutedToolCall,
    ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
        self.call_tool_with_metadata(name, args, route.metadata)
    }
    fn notification_hub(&self) -> Option<Arc<NotificationHub>> {
        None
    }
    fn watch_logs(&self) -> Option<LogSubscription> {
        self.notification_hub().map(|hub| hub.watch_logs())
    }
    fn get_prompt<'a>(
        &'a self,
        name: &'a str,
        arguments: &'a HashMap<String, String>,
    ) -> BoxFuture<'a, Result<Vec<PromptMessage>, McpError>>;
    fn list_resources(&self) -> BoxFuture<'_, Result<Vec<Resource>, McpError>>;
    fn read_resource<'a>(
        &'a self,
        uri: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ResourceContents>, McpError>>;
    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()>;
    fn child_pids(&self) -> Vec<u32> {
        Vec::new()
    }
    /// Replaces the executor's downstream stdio MCP servers. Only meaningful
    /// on the executor socket connection; other transports return an error.
    fn update_downstream<'a>(
        &'a self,
        _servers: Vec<super::push::StdioServerPush>,
    ) -> BoxFuture<'a, Result<(), McpError>> {
        Box::pin(async {
            Err(McpError::Config(
                "update_downstream is only supported on the executor connection".into(),
            ))
        })
    }
    /// Takes the receiver for `notifications/tools/list_changed` from the
    /// server. Only the executor connection has one; all others return `None`.
    /// Subsequent calls on the same transport return `None`.
    fn take_tools_changed_rx(&self) -> Option<broadcast::Receiver<()>> {
        None
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PromptRole {
    #[default]
    User,
    Assistant,
}

pub struct PromptMessage {
    pub role: PromptRole,
    pub text: String,
}

/// One live MCP session. Dropping it ends the session, and for a stdio server
/// `ChildGuard` then kills the whole process group.
pub struct Connection {
    name: Arc<str>,
    peer: Peer<RoleClient>,
    /// Taken by `shutdown`, which waits for the session to close, including
    /// the DELETE that ends an HTTP session.
    service: Mutex<Option<RunningService<RoleClient, ClientHandler>>>,
    notifications: Arc<NotificationHub>,
    timeout: Duration,
    startup_timeout: Duration,
    executor: bool,
    process: Option<StdioProcess>,
    /// Receiver for `notifications/tools/list_changed` from the server.
    /// Only set for the executor connection; taken by the manager via
    /// `McpTransport::take_tools_changed_rx`.
    tools_changed_rx: Mutex<Option<broadcast::Receiver<()>>>,
}

struct StdioProcess {
    child: ChildGuard,
    _stderr: AbortOnDropHandle<()>,
}

/// rmcp drops a response receiver without notifying its peer. Keep the native
/// request id alive until the response resolves so abandon and timeout both
/// tell the server to stop working on it.
struct AbandonedRequestGuard {
    peer: Peer<RoleClient>,
    request_id: Option<RequestId>,
}

impl AbandonedRequestGuard {
    const REASON: &str = "request abandoned by the caller";

    fn new(handle: &RequestHandle<RoleClient>) -> Self {
        Self {
            peer: handle.peer.clone(),
            request_id: Some(handle.id.clone()),
        }
    }

    fn disarm(&mut self) {
        self.request_id.take();
    }
}

impl Drop for AbandonedRequestGuard {
    fn drop(&mut self) {
        let Some(request_id) = self.request_id.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let peer = self.peer.clone();
        runtime.spawn(async move {
            let notification = CancelledNotification::new(CancelledNotificationParam::new(
                Some(request_id),
                Some(Self::REASON.to_owned()),
            ));
            let _ = peer
                .send_notification(ClientNotification::CancelledNotification(notification))
                .await;
        });
    }
}

/// `startup_timeout` bounds the handshake and each listing, `timeout` every
/// other request, as the server config says.
pub async fn connect(
    config: &ServerConfig,
    storage: Option<&StateDir>,
) -> Result<Connection, McpError> {
    connect_with_push(config, storage, None).await
}

pub async fn connect_with_push(
    config: &ServerConfig,
    storage: Option<&StateDir>,
    executor_push: Option<&ExecutorPush>,
) -> Result<Connection, McpError> {
    let name = config.name.as_str();
    if executor_push.is_some() && name != EXECUTOR_SERVER_NAME {
        return Err(McpError::Config(
            "an executor push can only initialize the reserved executor server".into(),
        ));
    }
    let (service, process) = within(config.startup_timeout, name, async {
        match &config.transport {
            Transport::Stdio {
                program,
                args,
                environment,
            } => {
                let (stdout, stdin, process) = spawn_stdio(name, program, args, environment)?;
                let service = serve(name, (stdout, stdin), executor_push).await?;
                Ok((service, Some(process)))
            }
            Transport::Http {
                url,
                headers,
                ca_file,
                ..
            } => Ok((
                connect_http(
                    name,
                    url,
                    headers,
                    ca_file.as_deref(),
                    storage,
                    executor_push,
                )
                .await?,
                None,
            )),
            Transport::Socket { path } => {
                #[cfg(unix)]
                {
                    let stream = tokio::net::UnixStream::connect(path)
                        .await
                        .map_err(|e| start_failed(name, e))?;
                    let (read, write) = stream.into_split();
                    let service = if config.name == EXECUTOR_SERVER_NAME {
                        let transport =
                            AsyncRwTransport::<rmcp::RoleClient, _, _>::new_client(read, write)
                                .with_max_line_length(EXECUTOR_MAX_LINE_BYTES);
                        serve(name, transport, executor_push).await?
                    } else {
                        serve(name, (read, write), executor_push).await?
                    };
                    Ok((service, None))
                }
                #[cfg(not(unix))]
                {
                    let _ = path;
                    Err(start_failed(
                        name,
                        "unix sockets are unavailable on this platform",
                    ))
                }
            }
        }
    })
    .await?;
    let tools_changed_rx = service.service().take_tools_changed_rx();
    Ok(Connection {
        name: Arc::from(name),
        peer: service.peer().clone(),
        notifications: Arc::clone(&service.service().notifications),
        service: Mutex::new(Some(service)),
        timeout: config.timeout,
        startup_timeout: config.startup_timeout,
        executor: config.name == EXECUTOR_SERVER_NAME,
        process,
        tools_changed_rx: Mutex::new(tools_changed_rx),
    })
}

impl Connection {
    pub fn declares_tools(&self) -> bool {
        self.peer
            .peer_info()
            .is_some_and(|info| info.capabilities.tools.is_some())
    }

    pub fn declares_prompts(&self) -> bool {
        self.peer
            .peer_info()
            .is_some_and(|info| info.capabilities.prompts.is_some())
    }

    pub fn declares_resources(&self) -> bool {
        self.peer
            .peer_info()
            .is_some_and(|info| info.capabilities.resources.is_some())
    }

    pub async fn list_tools(&self) -> Result<Vec<Tool>, McpError> {
        self.listing(paginate(|params| async move {
            let page = match self.send(ListToolsRequest::with_param(params)).await? {
                ServerResult::ListToolsResult(page) => page,
                other => reparse(&self.name, ListToolsRequestMethod::VALUE, &other)?,
            };
            Ok((page.tools, page.next_cursor))
        }))
        .await
    }

    pub async fn list_prompts(&self) -> Result<Vec<Prompt>, McpError> {
        let listed = self
            .listing(paginate(|params| async move {
                let page = match self.send(ListPromptsRequest::with_param(params)).await? {
                    ServerResult::ListPromptsResult(page) => page,
                    other => reparse(&self.name, ListPromptsRequestMethod::VALUE, &other)?,
                };
                Ok((page.prompts, page.next_cursor))
            }))
            .await;
        match listed {
            Err(McpError::RpcError { code, .. })
                if code == i64::from(ErrorCode::METHOD_NOT_FOUND.0) =>
            {
                Ok(Vec::new())
            }
            listed => listed,
        }
    }

    pub async fn list_resources(&self) -> Result<Vec<Resource>, McpError> {
        if !self.declares_resources() {
            return Ok(Vec::new());
        }
        self.listing(paginate(|params| async move {
            let page = match self.send(ListResourcesRequest::with_param(params)).await? {
                ServerResult::ListResourcesResult(page) => page,
                other => reparse(&self.name, ListResourcesRequestMethod::VALUE, &other)?,
            };
            Ok((page.resources, page.next_cursor))
        }))
        .await
    }

    pub async fn read_resource(&self, uri: &str) -> Result<Vec<ResourceContents>, McpError> {
        let params = ReadResourceRequestParams::new(uri);
        let result = match within(
            self.timeout,
            &self.name,
            self.send(ReadResourceRequest::new(params)),
        )
        .await?
        {
            ServerResult::ReadResourceResult(result) => result,
            other => reparse(&self.name, ReadResourceRequestMethod::VALUE, &other)?,
        };
        Ok(result.contents)
    }

    pub fn notification_hub(&self) -> Arc<NotificationHub> {
        Arc::clone(&self.notifications)
    }

    /// The configured timeout bounds initialize and catalog requests. Executor
    /// tools instead live until completion or cancellation, as native tools do.
    async fn call_tool_inner(
        &self,
        name: &str,
        args: &Value,
        metadata: Option<CallMetadata>,
        route: Option<RoutedToolCall>,
    ) -> Result<ToolReply, McpError> {
        let metadata = route
            .as_ref()
            .map(|route| route.metadata.clone())
            .or(metadata);
        if self.executor && metadata.is_none() {
            return Err(McpError::Config(format!(
                "executor tools/call {name} needs _meta.maki.call"
            )));
        }
        // Registration precedes send: an immediate first notification cannot
        // outrun its route, and the subscription dies with this raw future.
        let subscription = route.as_ref().map(|route| {
            let route_id = self.notifications.next_route();
            let subscription = self.notifications.subscribe(
                Arc::clone(&route_id),
                Arc::clone(&route.call_id),
                route.notifications.clone(),
            );
            (route_id, subscription)
        });
        let start = Instant::now();
        let mut params = CallToolRequestParams::new(name.to_owned());
        if let Value::Object(arguments) = args {
            params = params.with_arguments(arguments.clone());
        }
        if self.executor {
            let mut meta = metadata
                .expect("checked above")
                .into_meta()
                .map_err(|error| McpError::Config(error.to_string()))?;
            if let Some((route_id, _)) = &subscription {
                meta.0.0.insert(
                    CALL_ROUTE_META_KEY.into(),
                    Value::String(route_id.to_string()),
                );
            }
            params.meta = Some(meta);
        }
        let request = ClientRequest::CallToolRequest(CallToolRequest::new(params));
        let call = async {
            let handle = self
                .peer
                .send_cancellable_request(request, PeerRequestOptions::no_options())
                .await?;
            let _progress = route.as_ref().map(|route| {
                self.notifications.subscribe_progress(
                    handle.progress_token.clone(),
                    Arc::clone(&route.call_id),
                    route.notifications.clone(),
                )
            });
            let mut abandoned = AbandonedRequestGuard::new(&handle);
            let result = handle.await_response().await;
            abandoned.disarm();
            result
        };
        let result = if self.executor {
            call.await
                .map_err(|error| service_error(&self.name, error))?
        } else {
            self.request(call).await?
        };
        let parsed: RawCallToolResult = match &result {
            ServerResult::CallToolResult(_) | ServerResult::CustomResult(_) => {
                reparse(&self.name, CallToolRequestMethod::VALUE, &result)?
            }
            other => {
                return Err(McpError::InvalidReply {
                    server: self.name.to_string(),
                    method: CallToolRequestMethod::VALUE,
                    reason: format!("expected a tools/call result, got {other:?}"),
                });
            }
        };
        if let Some((_, subscription)) = &subscription {
            let count = parsed
                .notification_count()
                .map_err(|error| McpError::InvalidReply {
                    server: self.name.to_string(),
                    method: CallToolRequestMethod::VALUE,
                    reason: format!("_meta.{CALL_EVENTS_META_KEY}: {error}"),
                })?;
            if let Some(count) = count {
                subscription
                    .drained(count, || self.peer.is_transport_closed())
                    .await
                    .map_err(|error| McpError::InvalidReply {
                        server: self.name.to_string(),
                        method: CallToolRequestMethod::VALUE,
                        reason: error.to_string(),
                    })?;
            }
        }
        let is_error = parsed.is_error;
        let reply = parsed
            .into_reply()
            .map_err(|error| McpError::InvalidReply {
                server: self.name.to_string(),
                method: CallToolRequestMethod::VALUE,
                reason: format!("_meta.maki.instructions: {error}"),
            })?;
        if is_error {
            return Err(McpError::RpcError {
                server: self.name.to_string(),
                code: TOOL_ERROR_CODE,
                message: reply.text,
            });
        }
        info!(
            server = &*self.name,
            tool = name,
            duration_ms = start.elapsed().as_millis() as u64,
            image_count = reply.images.len(),
            has_image = !reply.images.is_empty(),
            "MCP tools/call response"
        );
        Ok(reply)
    }

    // TODO: back to `list_all_tools`/`list_all_prompts` when rmcp keeps the parse error:
    // https://github.com/modelcontextprotocol/rust-sdk/issues/1415
    pub(crate) async fn workspace(&self) -> Result<String, McpError> {
        let request = ClientRequest::CustomRequest(CustomRequest::new(
            WORKSPACE_METHOD,
            Some(Value::Object(Default::default())),
        ));
        let result = match self.send(request).await? {
            ServerResult::CustomResult(result) => result,
            other => reparse(&self.name, WORKSPACE_METHOD, &other)?,
        };
        let workspace =
            result
                .result_as::<WorkspaceResult>()
                .map_err(|error| McpError::InvalidReply {
                    server: self.name.to_string(),
                    method: WORKSPACE_METHOD,
                    reason: error.to_string(),
                })?;
        if workspace.cwd.is_empty() || !Path::new(&workspace.cwd).is_absolute() {
            return Err(McpError::InvalidReply {
                server: self.name.to_string(),
                method: WORKSPACE_METHOD,
                reason: "cwd must be a non-empty absolute path".into(),
            });
        }
        Ok(workspace.cwd)
    }

    /// Replaces the executor's downstream stdio MCP servers. Used for dynamic
    /// toggling: the brain sends the full list of enabled stdio servers and
    /// the executor hot-swaps its downstream manager.
    async fn update_downstream_inner(
        &self,
        servers: Vec<super::push::StdioServerPush>,
    ) -> Result<(), McpError> {
        let params = super::executor::UpdateDownstreamParams { servers };
        let request = ClientRequest::CustomRequest(CustomRequest::new(
            super::executor::UPDATE_DOWNSTREAM_METHOD,
            Some(serde_json::to_value(&params).map_err(|e| {
                McpError::Config(format!("serialize update_downstream params: {e}"))
            })?),
        ));
        match self.send(request).await? {
            ServerResult::CustomResult(_) => Ok(()),
            other => {
                reparse::<Value>(
                    &self.name,
                    super::executor::UPDATE_DOWNSTREAM_METHOD,
                    &other,
                )?;
                Ok(())
            }
        }
    }

    /// rmcp's typed requests turn a reply they can't parse into a bare
    /// "unexpected response", so this hands back the raw result for
    /// [`reparse`].
    async fn send(&self, request: impl Into<ClientRequest>) -> Result<ServerResult, McpError> {
        self.peer
            .send_request(request.into())
            .await
            .map_err(|e| service_error(&self.name, e))
    }

    /// Listing runs at startup, so all its pages share the startup timeout,
    /// not the request one meant for long tool calls.
    async fn listing<T>(
        &self,
        pages: impl Future<Output = Result<Vec<T>, McpError>>,
    ) -> Result<Vec<T>, McpError> {
        within(self.startup_timeout, &self.name, pages).await
    }

    /// Bounds a request by the server's timeout. A tool call dropped
    /// mid-flight, by this timeout or a cancelled turn, sends the server
    /// `notifications/cancelled`.
    async fn request<T>(
        &self,
        call: impl Future<Output = Result<T, ServiceError>>,
    ) -> Result<T, McpError> {
        within(self.timeout, &self.name, async {
            call.await.map_err(|e| service_error(&self.name, e))
        })
        .await
    }
}

impl McpTransport for Connection {
    fn call_tool<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
    ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
        Box::pin(async move { self.call_tool_inner(name, args, None, None).await })
    }

    fn call_tool_with_metadata<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
        metadata: CallMetadata,
    ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
        Box::pin(async move { self.call_tool_inner(name, args, Some(metadata), None).await })
    }

    fn call_tool_with_route<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
        route: RoutedToolCall,
    ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
        Box::pin(async move { self.call_tool_inner(name, args, None, Some(route)).await })
    }

    fn notification_hub(&self) -> Option<Arc<NotificationHub>> {
        Some(self.notification_hub())
    }

    fn update_downstream<'a>(
        &'a self,
        servers: Vec<super::push::StdioServerPush>,
    ) -> BoxFuture<'a, Result<(), McpError>> {
        Box::pin(async move { self.update_downstream_inner(servers).await })
    }

    fn take_tools_changed_rx(&self) -> Option<broadcast::Receiver<()>> {
        self.tools_changed_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    fn list_resources(&self) -> BoxFuture<'_, Result<Vec<Resource>, McpError>> {
        Box::pin(Connection::list_resources(self))
    }

    fn read_resource<'a>(
        &'a self,
        uri: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ResourceContents>, McpError>> {
        Box::pin(Connection::read_resource(self, uri))
    }

    fn get_prompt<'a>(
        &'a self,
        name: &'a str,
        arguments: &'a HashMap<String, String>,
    ) -> BoxFuture<'a, Result<Vec<PromptMessage>, McpError>> {
        Box::pin(async move {
            let arguments = arguments
                .iter()
                .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                .collect();
            let params = GetPromptRequestParams::new(name).with_arguments(arguments);
            let result = self.request(self.peer.get_prompt(params)).await?;
            Ok(result
                .messages
                .into_iter()
                .map(|message| PromptMessage {
                    role: match message.role {
                        Role::User => PromptRole::User,
                        Role::Assistant => PromptRole::Assistant,
                    },
                    text: match message.content {
                        ContentBlock::Text(content) => content.text,
                        _ => String::new(),
                    },
                })
                .collect())
        })
    }

    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let service = self
                .service
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(mut service) = service {
                let _ = service.close().await;
            }
        })
    }

    fn child_pids(&self) -> Vec<u32> {
        self.process.iter().map(|p| p.child.id()).collect()
    }
}

fn client_handler(push: Option<&ExecutorPush>) -> Result<ClientHandler, McpError> {
    let mut config = ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new(CLIENT_NAME, env!("CARGO_PKG_VERSION")),
    )
    .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE);
    if let Some(push) = push {
        use super::executor::EXECUTOR_PUSH_META_KEY;

        let mut meta = serde_json::Map::new();
        meta.insert(
            EXECUTOR_PUSH_META_KEY.into(),
            serde_json::to_value(push).map_err(|error| McpError::Config(error.to_string()))?,
        );
        config.meta = Some(RequestMetaObject::from(meta));
    }
    // Only the executor connection needs tools/list_changed forwarding.
    // The broadcast sender stays in the handler; the receiver is taken by
    // Connection at construction and exposed through McpTransport.
    let (tools_changed_tx, tools_changed_rx) = if push.is_some() {
        let (tx, rx) = broadcast::channel(16);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    Ok(ClientHandler {
        info: config,
        notifications: Arc::new(NotificationHub::default()),
        tools_changed_tx,
        tools_changed_rx: Arc::new(Mutex::new(tools_changed_rx)),
    })
}

async fn serve<T, E, A>(
    name: &str,
    transport: T,
    executor_push: Option<&ExecutorPush>,
) -> Result<RunningService<RoleClient, ClientHandler>, McpError>
where
    T: IntoTransport<RoleClient, E, A>,
    E: Error + Send + Sync + 'static,
{
    client_handler(executor_push)?
        .serve(transport)
        .await
        .map_err(|e| init_error(name, e))
}

fn spawn_stdio(
    name: &str,
    program: &str,
    args: &[String],
    environment: &HashMap<String, String>,
) -> Result<(ChildStdout, ChildStdin, StdioProcess), McpError> {
    let mut std_cmd = std::process::Command::new(program);
    strip_provider_keys(&mut std_cmd)
        .args(args)
        .envs(environment);

    #[cfg(unix)]
    unsafe {
        std_cmd.pre_exec(|| {
            let _ = rustix::process::setsid();
            Ok(())
        });
    }

    let mut cmd = Command::from(std_cmd);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().map_err(|e| start_failed(name, e))?;
    let (Some(stdin), Some(stdout), Some(stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        return Err(start_failed(name, "stdio pipes missing"));
    };
    let process = StdioProcess {
        child: ChildGuard::new(child),
        _stderr: AbortOnDropHandle::new(tokio::spawn(log_stderr(Arc::from(name), stderr))),
    };
    Ok((stdout, stdin, process))
}

async fn log_stderr(name: Arc<str>, stderr: ChildStderr) {
    let mut lines = BufReader::new(stderr).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let line = line.trim();
        if !line.is_empty() {
            warn!(server = &*name, "{line}");
        }
    }
}

async fn connect_http(
    name: &str,
    url: &str,
    headers: &HashMap<String, String>,
    ca_file: Option<&Path>,
    storage: Option<&StateDir>,
    executor_push: Option<&ExecutorPush>,
) -> Result<RunningService<RoleClient, ClientHandler>, McpError> {
    let custom_headers = header_map(name, headers).map_err(|reason| start_failed(name, reason))?;
    let oauth_storage = storage.filter(|_| !custom_headers.contains_key(&AUTHORIZATION));
    let refreshes = oauth_storage.is_some();
    let (client, oauth_client) = build_clients(ca_file, move |certs| {
        let client = http_client(certs)?;
        let oauth_client = refreshes
            .then(|| oauth_http_client(certs, oauth::REFRESH_TIMEOUT))
            .transpose()?;
        Ok((client, oauth_client))
    })
    .await
    .map_err(|reason| start_failed(name, reason))?;
    let config = StreamableHttpClientTransportConfig::with_uri(url).custom_headers(custom_headers);

    let stored = match oauth_storage.zip(oauth_client) {
        Some((storage, oauth_client)) => {
            // Without the manager the stored token can't go out, so a new
            // login has to replace it.
            oauth::stored_manager(storage, name, url, oauth_client)
                .await
                .map_err(|e| {
                    warn!(server = name, error = %e, "stored MCP OAuth login unusable");
                    McpError::OAuthRequired {
                        server: name.into(),
                    }
                })?
        }
        None => None,
    };
    // Without stored tokens the manager has none to add, and requests go out
    // as configured. One client type keeps a single copy of rmcp's HTTP worker
    // in the binary.
    let manager = match stored {
        Some(manager) => manager,
        None => AuthorizationManager::new(url)
            .await
            .map_err(|e| start_failed(name, e))?,
    };
    let client = AuthClient::new(client, manager);
    serve(
        name,
        StreamableHttpClientTransport::with_client(client, config),
        executor_push,
    )
    .await
}

/// No timeout: it would also cut off the event streams, whose requests are bounded by the
/// server's timeout instead.
fn http_client(certs: Option<&[Certificate]>) -> Result<Client, String> {
    client_builder(certs).build().map_err(|e| e.to_string())
}

/// rmcp's own client follows a discovery redirect only within one origin, and never one
/// for tokens. A client handed to rmcp keeps its own redirect policy, so reqwest's default
/// would let any server bounce discovery, or a refresh token, to another host.
pub(super) fn oauth_http_client(
    certs: Option<&[Certificate]>,
    timeout: Duration,
) -> Result<Client, String> {
    client_builder(certs)
        .timeout(timeout)
        .redirect(Policy::custom(same_origin_redirect))
        .build()
        .map_err(|e| e.to_string())
}

/// A redirect to another origin comes back as the response, which rmcp then refuses.
fn same_origin_redirect(attempt: Attempt) -> Action {
    let same_origin = attempt
        .previous()
        .last()
        .is_some_and(|from| from.origin() == attempt.url().origin());
    if same_origin {
        Policy::default().redirect(attempt)
    } else {
        attempt.stop()
    }
}

/// Builds the clients for one server on the blocking pool, from one read of `ca_file`.
/// Without one, each build loads the system roots on Linux, which is disk work too.
///
/// We read `ca_file` here and not while parsing the config, so a disabled server with a
/// missing bundle still shows as disabled.
pub(super) async fn build_clients<T: Send + 'static>(
    ca_file: Option<&Path>,
    build: impl FnOnce(Option<&[Certificate]>) -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    let ca_file = ca_file.map(Path::to_path_buf);
    blocking(move || {
        let certs = ca_file.as_deref().map(read_ca_file).transpose()?;
        build(certs.as_deref())
    })
    .await
}

fn read_ca_file(path: &Path) -> Result<Vec<Certificate>, String> {
    let unreadable = |e: &dyn Error| format!("ca_file '{}': {e}", path.display());
    let pem = fs::read(path).map_err(|e| unreadable(&e))?;
    Certificate::from_pem_bundle(&pem).map_err(|e| unreadable(&e))
}

/// The transport and OAuth both start here, so they reach a server the same way.
fn client_builder(certs: Option<&[Certificate]>) -> ClientBuilder {
    let builder = Client::builder().user_agent(CLIENT_NAME);
    match certs {
        Some(certs) => builder.tls_certs_only(certs.iter().cloned()),
        None => with_system_trust(builder),
    }
}

fn header_map(
    server: &str,
    headers: &HashMap<String, String>,
) -> Result<HashMap<HeaderName, HeaderValue>, String> {
    let mut map = HashMap::with_capacity(headers.len());
    for (name, value) in &parse_headers(headers).map_err(|e| e.to_string())? {
        if is_reserved(name) {
            warn!(server, header = %name, "ignoring a header MCP sets itself");
        } else {
            map.insert(name.clone(), value.clone());
        }
    }
    Ok(map)
}

/// rmcp sets these itself and fails every request that also carries one as a
/// custom header.
fn is_reserved(header: &HeaderName) -> bool {
    *header == ACCEPT
        || [HEADER_SESSION_ID, HEADER_LAST_EVENT_ID]
            .iter()
            .any(|reserved| header.as_str().eq_ignore_ascii_case(reserved))
}

async fn within<T>(
    limit: Duration,
    server: &str,
    work: impl Future<Output = Result<T, McpError>>,
) -> Result<T, McpError> {
    timeout(limit, work).await.unwrap_or_else(|_| {
        Err(McpError::Timeout {
            server: server.into(),
            timeout_ms: limit.as_millis() as u64,
        })
    })
}

async fn paginate<T, F>(
    mut page: impl FnMut(PaginatedRequestParams) -> F,
) -> Result<Vec<T>, McpError>
where
    F: Future<Output = Result<(Vec<T>, Option<String>), McpError>>,
{
    let mut items = Vec::new();
    let mut cursor = None;
    loop {
        let (page_items, next_cursor) =
            page(PaginatedRequestParams::default().with_cursor(cursor.clone())).await?;
        items.extend(page_items);
        let advanced = next_cursor.filter(|next| !next.is_empty() && cursor.as_ref() != Some(next));
        let Some(next) = advanced else {
            return Ok(items);
        };
        cursor = Some(next);
    }
}

/// rmcp parses a reply into its untagged `ServerResult` before it knows which
/// request it answers, so a reply that misses a required field lands in
/// another variant, usually the catch-all `CustomResult`. Parsing it again as
/// the expected type says which field is missing and where. A reply that does
/// parse is used, since an untagged union can also file a valid reply under an
/// earlier variant.
fn reparse<T: DeserializeOwned>(
    server: &str,
    method: &'static str,
    result: &ServerResult,
) -> Result<T, McpError> {
    serde_json::to_value(result)
        .map_err(|e| e.to_string())
        .and_then(|value| serde_path_to_error::deserialize(value).map_err(|e| e.to_string()))
        .map_err(|reason| McpError::InvalidReply {
            server: server.into(),
            method,
            reason,
        })
}

/// A tool call's content blocks in the two forms a model takes. `text` has a
/// line for every block: an [`IMAGE_PLACEHOLDER`] where one became an image,
/// and a note where one is binary no model reads, so a reply that only held
/// a file does not look empty.
#[derive(Debug, Default)]
pub struct ToolReply {
    pub text: String,
    pub images: Vec<ImageSource>,
    pub instructions: Vec<InstructionBlock>,
}

impl ToolReply {
    /// Some servers answer only in `structuredContent` and leave the text
    /// block empty, like github's `request_copilot_review`.
    fn or_structured(mut self, structured: Option<Value>) -> Self {
        if self.text.trim().is_empty()
            && let Some(structured) = structured
        {
            self.text = structured.to_string();
        }
        self
    }
}

impl From<Vec<ContentBlock>> for ToolReply {
    fn from(content: Vec<ContentBlock>) -> Self {
        let mut images = Vec::new();
        let mut binary = |mime_type: &str, data: String| -> Cow<'static, str> {
            ImageMediaType::from_mime(mime_type).map_or_else(
                || format!("[{mime_type} omitted]").into(),
                |media_type| {
                    images.push(ImageSource::new(media_type, data.into()));
                    IMAGE_PLACEHOLDER.into()
                },
            )
        };
        let text = content
            .into_iter()
            .map(|block| -> Cow<'static, str> {
                match block {
                    ContentBlock::Text(content) => content.text.into(),
                    ContentBlock::Image(content) => binary(&content.mime_type, content.data),
                    ContentBlock::Audio(content) => binary(&content.mime_type, content.data),
                    ContentBlock::Resource(embedded) => match embedded.resource {
                        ResourceContents::TextResourceContents { text, .. } => text.into(),
                        ResourceContents::BlobResourceContents {
                            mime_type, blob, ..
                        } => binary(mime_type.as_deref().unwrap_or(UNTYPED_BLOB), blob),
                        _ => UNSUPPORTED_BLOCK.into(),
                    },
                    ContentBlock::ResourceLink(link) => {
                        format!("[resource link: {}]", link.uri).into()
                    }
                    _ => UNSUPPORTED_BLOCK.into(),
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        Self {
            text,
            images,
            instructions: Vec::new(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CallToolContent {
    Text(TextContent),
    Image(ImageContent),
    Audio(AudioContent),
    Resource(EmbeddedResource),
    ResourceLink(Resource),
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Deserialize)]
struct RawCallToolResult {
    #[serde(default)]
    content: Vec<CallToolContent>,
    #[serde(default, rename = "isError")]
    is_error: bool,
    #[serde(default, rename = "_meta")]
    meta: Option<MetaObject>,
    #[serde(
        default,
        rename = "structuredContent",
        deserialize_with = "deserialize_present_value"
    )]
    structured_content: Option<Value>,
}

fn deserialize_present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

impl RawCallToolResult {
    fn notification_count(&self) -> Result<Option<u64>, serde_json::Error> {
        self.meta
            .as_ref()
            .and_then(|meta| meta.0.get(CALL_EVENTS_META_KEY).cloned())
            .map(serde_json::from_value::<ToolEventCount>)
            .transpose()
            .map(|count| count.map(|count| count.count))
    }

    fn into_reply(self) -> Result<ToolReply, serde_json::Error> {
        let instructions = self
            .meta
            .and_then(|meta| meta.0.get(INSTRUCTIONS_META_KEY).cloned())
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let content: Vec<ContentBlock> = self
            .content
            .into_iter()
            .filter_map(|block| match block {
                CallToolContent::Text(content) => Some(ContentBlock::Text(content)),
                CallToolContent::Image(content) => Some(ContentBlock::Image(content)),
                CallToolContent::Audio(content) => Some(ContentBlock::Audio(content)),
                CallToolContent::Resource(content) => Some(ContentBlock::Resource(content)),
                CallToolContent::ResourceLink(content) => Some(ContentBlock::ResourceLink(content)),
                CallToolContent::Unknown => None,
            })
            .collect();
        let mut reply = ToolReply::from(content).or_structured(self.structured_content);
        reply.instructions = instructions;
        Ok(reply)
    }
}
fn start_failed(server: &str, reason: impl ToString) -> McpError {
    McpError::StartFailed {
        server: server.into(),
        reason: reason.to_string(),
    }
}

fn rpc_error(server: &str, error: ErrorData) -> McpError {
    McpError::RpcError {
        server: server.into(),
        code: error.code.0.into(),
        message: error.message.into_owned(),
    }
}

/// A 401 reaches the manager as `HttpError`, which it turns into `NeedsAuth`
/// carrying the server's challenge for the login that follows. rmcp only makes
/// a 401 with a challenge `AuthRequired`, and leaves a bare one in its message.
fn unauthorized(server: &str, error: &DynamicTransportError) -> Option<McpError> {
    match error
        .error
        .downcast_ref::<StreamableHttpError<ReqwestError>>()?
    {
        StreamableHttpError::AuthRequired(challenge) => Some(McpError::HttpError {
            server: server.into(),
            status: StatusCode::UNAUTHORIZED.as_u16(),
            reason: challenge.www_authenticate_header.clone(),
        }),
        StreamableHttpError::UnexpectedServerResponse(message)
            if message.starts_with(&format!("HTTP {}", StatusCode::UNAUTHORIZED)) =>
        {
            Some(McpError::OAuthRequired {
                server: server.into(),
            })
        }
        _ => None,
    }
}

/// rmcp keeps a transport's error out of its own `source()` chain, and the
/// HTTP client's error out of the transport's, so both are unwrapped here.
fn transport_chain(error: &DynamicTransportError) -> String {
    match error
        .error
        .downcast_ref::<StreamableHttpError<ReqwestError>>()
    {
        Some(StreamableHttpError::Client(e)) => error_chain(e),
        _ => error_chain(&*error.error),
    }
}

fn init_error(server: &str, error: ClientInitializeError) -> McpError {
    if let ClientInitializeError::ExpectedInitResult(Some(result)) = &error
        && let Err(invalid) =
            reparse::<InitializeResult>(server, InitializeResultMethod::VALUE, result)
    {
        return invalid;
    }
    match error {
        ClientInitializeError::TransportError { error, context } => unauthorized(server, &error)
            .unwrap_or_else(|| {
                start_failed(server, format!("{context}: {}", transport_chain(&error)))
            }),
        ClientInitializeError::JsonRpcError(e) => rpc_error(server, e),
        e => start_failed(server, error_chain(&e)),
    }
}

fn service_error(server: &str, error: ServiceError) -> McpError {
    match error {
        ServiceError::McpError(e) => rpc_error(server, e),
        ServiceError::TransportClosed => McpError::ServerDied {
            server: server.into(),
        },
        ServiceError::TransportSend(e) => {
            unauthorized(server, &e).unwrap_or_else(|| McpError::WriteFailed {
                server: server.into(),
                reason: transport_chain(&e),
            })
        }
        e => McpError::WriteFailed {
            server: server.into(),
            reason: error_chain(&e),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader as StdBufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::channel;
    use std::thread;

    use maki_providers::ImageMediaType;
    use maki_storage::auth::{McpAuthData, OAuthTokens, load_mcp_auth, now_millis, save_mcp_auth};
    use rmcp::model::NumberOrString;
    use rmcp::transport::auth::AuthorizationMetadata;
    use serde_json::json;
    use test_case::test_case;
    use tokio::sync::mpsc::unbounded_channel;
    use url::form_urlencoded;

    const SERVER: &str = "srv";
    /// The server is in-process on loopback, so this only has to catch a
    /// client that never gets an answer at all.
    const TIMEOUT: Duration = Duration::from_secs(10);
    const LISTING_TIMEOUT: Duration = Duration::from_secs(1);
    const SESSION_ID: &str = "session-1";
    const TOOL_TEXT: &str = "hi";
    const STRUCTURED_TEXT: &str = r#"{"status":"requested"}"#;
    const RESOURCE_TEXT: &str = "fn main() {}";
    const IMAGE_DATA: &str = "aGVsbG8=";
    const FIRST_TOOL: &str = "first";
    const LAST_TOOL: &str = "last";
    const NEXT_CURSOR: &str = "page-2";
    const CONFIG_BEARER: &str = "Bearer from-config";
    const OLD_TOKEN: &str = "old-token";
    const NEW_TOKEN: &str = "new-token";
    const STORED_REFRESH: &str = "refresh-1";
    const ROTATED_REFRESH: &str = "refresh-2";
    /// Keeps the first refresh in flight until the second starts. Too short
    /// only hides a missing lock, it never fails a working one.
    const REFRESH_OVERLAP: Duration = Duration::from_millis(200);
    const CHALLENGE: &str =
        r#"Bearer resource_metadata="http://127.0.0.1:1/.well-known/oauth-protected-resource""#;
    const HOUR_MS: u64 = 3_600_000;
    const TOKEN_PATH: &str = "/token";
    const MOVED_TOKEN_ENDPOINT: &str = "https://moved.example.com/token";
    const LOGIN_RESOURCE: &str = "https://resource.example.com/mcp";
    const MCP_PATH: &str = "/mcp";
    const API_ISSUER_PATH: &str = "/api";
    const OTHER_ISSUER_PATH: &str = "/other";
    const PROTECTED_RESOURCE_PATH: &str = "/.well-known/oauth-protected-resource";
    const AUTH_SERVER_METADATA_PATH: &str = "/.well-known/oauth-authorization-server";
    const SPA_HTML: &str = "<!doctype html><div id=\"app\"></div>";
    const REDIRECT_PATH: &str = "/redirect";
    const BAD_PEM: &str = "-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n";

    #[derive(Clone, Default)]
    struct WarningCapture(Arc<Mutex<Vec<u8>>>);

    struct WarningCaptureGuard(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for WarningCaptureGuard {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for WarningCapture {
        type Writer = WarningCaptureGuard;

        fn make_writer(&'a self) -> Self::Writer {
            WarningCaptureGuard(Arc::clone(&self.0))
        }
    }

    fn output_notification(route: &str, sequence: u64, content: &str) -> ToolOutputParams {
        ToolOutputParams {
            id: "executor-outer".into(),
            route: route.into(),
            sequence,
            content: content.into(),
        }
    }

    #[test]
    fn client_info_matches_the_existing_initialize_contract() {
        let config = RmcpClientHandler::get_info(&client_handler(None).unwrap());
        assert_eq!(config.capabilities, ClientCapabilities::default());
        assert_eq!(config.client_info.name, CLIENT_NAME);
        assert_eq!(config.client_info.version, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            config.protocol_version,
            ProtocolVersion::LATEST_WITH_INITIALIZE
        );
    }

    #[test]
    fn routes_are_independent_of_display_ids_and_resequence_per_route() {
        let hub = Arc::new(NotificationHub::default());
        let (first_events, mut first) = mpsc::unbounded_channel();
        let first_call = hub.subscribe(
            Arc::from("route-a"),
            Arc::from("shared-display"),
            first_events,
        );
        let (second_events, mut second) = mpsc::unbounded_channel();
        let second_call = hub.subscribe(
            Arc::from("route-b"),
            Arc::from("shared-display"),
            second_events,
        );

        hub.route_output(output_notification("route-a", 1, "first-late"));
        hub.route_output(output_notification("route-b", 0, "second-early"));
        assert!(matches!(
            second.try_recv().unwrap(),
            ToolNotification::Output(content) if content == "second-early"
        ));
        assert!(first.try_recv().is_err());
        hub.route_output(output_notification("route-a", 0, "first-early"));
        for content in ["first-early", "first-late"] {
            assert!(matches!(
                first.try_recv().unwrap(),
                ToolNotification::Output(actual) if actual == content
            ));
        }
        assert!(second.try_recv().is_err());

        drop(first_call);
        let (third_events, mut third) = mpsc::unbounded_channel();
        let third_call = hub.subscribe(
            Arc::from("route-c"),
            Arc::from("shared-display"),
            third_events,
        );
        hub.route_output(output_notification("route-a", 2, "stale"));
        hub.route_output(output_notification("route-b", 1, "second-late"));
        assert!(third.try_recv().is_err());
        assert!(matches!(
            second.try_recv().unwrap(),
            ToolNotification::Output(content) if content == "second-late"
        ));
        drop((second_call, third_call));
        hub.route_output(output_notification("route-c", 0, "after drop"));
        assert!(third.try_recv().is_err());
        assert!(hub.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn stale_route_drop_cannot_remove_a_reused_route_key() {
        let hub = Arc::new(NotificationHub::default());
        let (stale_events, _stale_receiver) = mpsc::unbounded_channel();
        let stale = hub.subscribe(Arc::from("route"), Arc::from("old"), stale_events);
        let (events, mut receiver) = mpsc::unbounded_channel();
        let current = hub.subscribe(Arc::from("route"), Arc::from("new"), events);

        drop(stale);
        hub.route_output(output_notification("route", 0, "current"));

        assert!(matches!(
            receiver.try_recv().unwrap(),
            ToolNotification::Output(content) if content == "current"
        ));
        drop(current);
        assert!(hub.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn standard_progress_buffers_until_the_actual_token_is_registered() {
        let hub = Arc::new(NotificationHub::default());
        let token = ProgressToken(NumberOrString::String(Arc::from("sdk-token")));
        hub.route_standard_progress(
            ProgressNotificationParam::new(token.clone(), 17.0)
                .with_total(20.0)
                .with_message("full progress content"),
        );
        let (events, mut receiver) = mpsc::unbounded_channel();
        let route = hub.subscribe_progress(token.clone(), Arc::from("outer"), events);

        assert!(matches!(
            receiver.try_recv().unwrap(),
            ToolNotification::Output(content) if content == "full progress content"
        ));
        assert!(receiver.try_recv().is_err());
        hub.route_standard_progress(ProgressNotificationParam::new(token.clone(), 18.0));
        assert!(receiver.try_recv().is_err());
        drop(route);
        hub.route_standard_progress(
            ProgressNotificationParam::new(token, 19.0).with_message("late"),
        );
        assert!(receiver.try_recv().is_err());
    }

    #[allow(deprecated)]
    #[test]
    fn standard_logging_forwards_only_the_exact_flash_object_without_backlog() {
        use rmcp::model::LoggingLevel;

        let hub = Arc::new(NotificationHub::default());
        hub.route_logging(LoggingMessageNotificationParam::new(
            LoggingLevel::Info,
            json!({"flash": "before subscription"}),
        ));
        let mut flashes = hub.subscribe_flash();
        assert!(flashes.drain().is_empty());
        for data in [
            json!("plain logs stay logs"),
            json!({"flash": "x", "extra": true}),
        ] {
            hub.route_logging(LoggingMessageNotificationParam::new(
                LoggingLevel::Info,
                data,
            ));
        }
        assert!(flashes.drain().is_empty());
        hub.route_logging(LoggingMessageNotificationParam::new(
            LoggingLevel::Notice,
            json!({"flash": "visible"}),
        ));
        assert_eq!(flashes.drain(), ["visible"]);
        drop(flashes);
        hub.route_logging(LoggingMessageNotificationParam::new(
            LoggingLevel::Info,
            json!({"flash": "not retained"}),
        ));
        let mut later = hub.subscribe_flash();
        assert!(later.drain().is_empty());

        hub.route_log(json!({"fields": {"message": "file only"}}));
        assert!(later.drain().is_empty());
        assert_eq!(
            hub.logs
                .lock()
                .unwrap()
                .pending
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            [json!({"fields": {"message": "file only"}})]
        );
    }

    #[test]
    fn log_watch_replays_pending_once_and_routes_live_records_to_the_first_watcher() {
        let hub = Arc::new(NotificationHub::default());
        hub.route_log(json!({"sequence": 0, "typed": {"kept": true}}));
        let mut first = hub.watch_logs();
        assert_eq!(
            first.try_recv().unwrap(),
            json!({"sequence": 0, "typed": {"kept": true}})
        );
        let mut second = hub.watch_logs();
        hub.route_log(json!({"sequence": 1}));
        assert_eq!(first.try_recv().unwrap(), json!({"sequence": 1}));
        assert!(second.try_recv().is_err());
        drop(first);
        hub.route_log(json!({"sequence": 2}));
        assert_eq!(second.try_recv().unwrap(), json!({"sequence": 2}));
        drop(second);
        hub.route_log(json!({"sequence": 3}));
        let mut third = hub.watch_logs();
        assert_eq!(third.try_recv().unwrap(), json!({"sequence": 3}));
        assert!(third.try_recv().is_err());
    }

    #[test]
    fn pending_logs_are_capped_and_a_closed_queue_does_not_panic() {
        let hub = Arc::new(NotificationHub::default());
        for sequence in 0..(LOG_PENDING_CAPACITY + 100) {
            hub.route_log(json!({"sequence": sequence}));
        }
        let mut logs = hub.watch_logs();
        for sequence in 100..(LOG_PENDING_CAPACITY + 100) {
            assert_eq!(logs.try_recv().unwrap(), json!({"sequence": sequence}));
        }
        assert!(logs.try_recv().is_err());
        drop(logs);

        let mut closed = hub.watch_logs();
        closed.receiver.close();
        hub.route_log(json!({"closed": true}));
        let mut next = hub.watch_logs();
        assert_eq!(next.try_recv().unwrap(), json!({"closed": true}));
        drop(closed);
    }

    struct Request {
        method: String,
        path: String,
        auth: Option<String>,
        text: String,
        body: Value,
    }

    struct Reply {
        status: u16,
        headers: Vec<(&'static str, String)>,
        body: String,
    }

    impl Reply {
        fn json(body: Value) -> Self {
            Self {
                status: 200,
                headers: vec![
                    ("Content-Type", "application/json".into()),
                    ("Mcp-Session-Id", SESSION_ID.into()),
                ],
                body: body.to_string(),
            }
        }

        fn empty(status: u16) -> Self {
            Self {
                status,
                headers: Vec::new(),
                body: String::new(),
            }
        }

        fn unauthorized() -> Self {
            Self {
                headers: vec![("WWW-Authenticate", CHALLENGE.into())],
                ..Self::empty(401)
            }
        }
    }

    fn token_reply() -> Reply {
        Reply::json(json!({
            "access_token": NEW_TOKEN,
            "token_type": "Bearer",
            "expires_in": 3600,
            "refresh_token": ROTATED_REFRESH,
        }))
    }

    fn form_values(req: &Request, name: &str) -> impl Iterator<Item = String> {
        form_urlencoded::parse(req.text.as_bytes())
            .filter(move |(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
    }

    /// A minimal stateful MCP server with one tool and no SSE stream.
    fn mcp_reply(req: &Request) -> Reply {
        match req.method.as_str() {
            "GET" => return Reply::empty(405),
            "DELETE" => return Reply::empty(200),
            _ => {}
        }
        let Some(id) = req.body.get("id").cloned() else {
            return Reply::empty(202);
        };
        let result = match req.body["method"].as_str() {
            Some("initialize") => json!({
                "protocolVersion": "2025-11-25",
                "capabilities": {"tools": {}, "resources": {}},
                "serverInfo": {"name": "mock", "version": "1"},
            }),
            Some("tools/list") => {
                json!({"tools": [{"name": "echo", "inputSchema": {"type": "object"}}]})
            }
            Some("tools/call") => json!({"content": [{"type": "text", "text": TOOL_TEXT}]}),
            Some("prompts/list") => json!({"prompts": []}),
            Some("resources/list") => json!({"resources": []}),
            Some("resources/read") => json!({"contents": []}),
            _ => json!({}),
        };
        rpc_result(&id, result)
    }

    fn rpc_result(id: &Value, result: Value) -> Reply {
        Reply::json(json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }

    fn spawn_server(handler: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> String {
        spawn_server_with_base(move |_, req| handler(req))
    }

    fn spawn_server_with_base(
        handler: impl Fn(&str, &Request) -> Reply + Send + Sync + 'static,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let handler = Arc::new({
            let base = base.clone();
            move |req: &Request| handler(&base, req)
        });
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                let handler = Arc::clone(&handler);
                thread::spawn(move || serve_connection(stream, &*handler));
            }
        });
        base
    }

    fn serve_connection(mut stream: TcpStream, handler: &dyn Fn(&Request) -> Reply) {
        let mut reader = StdBufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() || line.is_empty() {
            return;
        }
        let mut parts = line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_owned();
        let path = parts.next().unwrap_or("/").to_owned();
        let (mut auth, mut length) = (None, 0);
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).is_err() || header.trim().is_empty() {
                break;
            }
            let (name, value) = header.split_once(':').unwrap_or_default();
            match name.trim().to_ascii_lowercase().as_str() {
                "authorization" => auth = Some(value.trim().to_owned()),
                "content-length" => length = value.trim().parse().unwrap_or(0),
                _ => {}
            }
        }
        let mut body = vec![0; length];
        let _ = reader.read_exact(&mut body);
        let reply = handler(&Request {
            method,
            path,
            auth,
            text: String::from_utf8_lossy(&body).into_owned(),
            body: serde_json::from_slice(&body).unwrap_or(Value::Null),
        });
        let headers: String = reply
            .headers
            .iter()
            .map(|(k, v)| format!("{k}: {v}\r\n"))
            .collect();
        let _ = write!(
            stream,
            "HTTP/1.1 {} X\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
            reply.status,
            reply.body.len(),
            reply.body
        );
    }

    fn http_config(base: &str, headers: &[(&str, &str)]) -> ServerConfig {
        ServerConfig {
            name: SERVER.into(),
            timeout: TIMEOUT,
            startup_timeout: TIMEOUT,
            always_load: false,
            transport: Transport::Http {
                url: format!("{base}{MCP_PATH}"),
                headers: headers
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                oauth: None,
                ca_file: None,
            },
        }
    }

    fn stored_record(base: &str, lifetime_ms: u64) -> McpAuthData {
        let mut metadata = AuthorizationMetadata::default();
        metadata.authorization_endpoint = format!("{base}/authorize");
        metadata.token_endpoint = format!("{base}{TOKEN_PATH}");
        McpAuthData {
            server_url: format!("{base}{MCP_PATH}"),
            tokens: Some(OAuthTokens {
                access: OLD_TOKEN.into(),
                refresh: STORED_REFRESH.into(),
                expires: now_millis() + lifetime_ms,
                account_id: None,
            }),
            client_id: "cid".into(),
            client_secret: None,
            client_secret_expires_at: None,
            redirect_uri: Some(format!("{base}/callback")),
            token_endpoint: Some(metadata.token_endpoint.clone()),
            auth_server: serde_json::to_value(&metadata).ok(),
            resource: None,
        }
    }

    #[tokio::test]
    async fn lists_and_calls_tools_over_http() {
        let base = spawn_server(mcp_reply);
        let connection = connect(&http_config(&base, &[]), None).await.unwrap();
        assert!(connection.declares_tools());
        assert_eq!(connection.list_tools().await.unwrap().len(), 1);
        let reply = connection.call_tool("echo", &json!({})).await.unwrap();
        assert_eq!(reply.text, TOOL_TEXT);
    }

    #[test_case(json!({"type": "resource", "resource": {"uri": "repo://a", "text": RESOURCE_TEXT}}), RESOURCE_TEXT, None ; "embedded_text_resource")]
    #[test_case(json!({"type": "image", "mimeType": "image/png", "data": IMAGE_DATA}), IMAGE_PLACEHOLDER, Some(ImageMediaType::Png) ; "image")]
    #[test_case(json!({"type": "resource", "resource": {"uri": "repo://a", "mimeType": "image/jpeg", "blob": IMAGE_DATA}}), IMAGE_PLACEHOLDER, Some(ImageMediaType::Jpeg) ; "embedded_image_resource")]
    #[test_case(json!({"type": "image", "mimeType": "image/svg+xml", "data": IMAGE_DATA}), "[image/svg+xml omitted]", None ; "image_no_model_reads")]
    #[test_case(json!({"type": "resource", "resource": {"uri": "repo://a", "mimeType": "application/pdf", "blob": "aGk="}}), "[application/pdf omitted]", None ; "embedded_blob_resource")]
    #[test_case(json!({"type": "resource", "resource": {"uri": "repo://a", "blob": "aGk="}}), "[binary resource omitted]", None ; "blob_without_mime_type")]
    #[test_case(json!({"type": "audio", "mimeType": "audio/wav", "data": ""}), "[audio/wav omitted]", None ; "audio")]
    #[test_case(json!({"type": "resource_link", "uri": "repo://big", "name": "big"}), "[resource link: repo://big]", None ; "resource_link")]
    fn tool_reply_keeps_every_block(block: Value, line: &str, image: Option<ImageMediaType>) {
        let content: Vec<ContentBlock> =
            serde_json::from_value(json!([{"type": "text", "text": TOOL_TEXT}, block])).unwrap();
        let reply = ToolReply::from(content);
        assert_eq!(reply.text, format!("{TOOL_TEXT}\n{line}"));
        let images: Vec<_> = reply
            .images
            .iter()
            .map(|source| (source.media_type, &*source.data))
            .collect();
        let expected: Vec<_> = image
            .iter()
            .map(|media_type| (*media_type, IMAGE_DATA))
            .collect();
        assert_eq!(images, expected);
    }

    #[test]
    fn tool_reply_keeps_images_in_block_order() {
        let content: Vec<ContentBlock> = serde_json::from_value(json!([
            {"type": "image", "mimeType": "image/png", "data": IMAGE_DATA},
            {"type": "text", "text": TOOL_TEXT},
            {"type": "image", "mimeType": "image/gif", "data": IMAGE_DATA},
        ]))
        .unwrap();
        let reply = ToolReply::from(content);
        assert_eq!(
            reply.text,
            [IMAGE_PLACEHOLDER, TOOL_TEXT, IMAGE_PLACEHOLDER].join("\n")
        );
        let media_types: Vec<_> = reply.images.iter().map(|s| s.media_type).collect();
        assert_eq!(media_types, [ImageMediaType::Png, ImageMediaType::Gif]);
    }

    #[test_case(json!([{"type": "text", "text": ""}]), STRUCTURED_TEXT ; "empty_text_block")]
    #[test_case(json!([]), STRUCTURED_TEXT ; "no_blocks")]
    #[test_case(json!([{"type": "text", "text": TOOL_TEXT}]), TOOL_TEXT ; "text_wins")]
    #[test_case(json!([{"type": "image", "mimeType": "image/png", "data": IMAGE_DATA}]), IMAGE_PLACEHOLDER ; "image_wins")]
    fn tool_reply_falls_back_to_structured_content(content: Value, text: &str) {
        let content: Vec<ContentBlock> = serde_json::from_value(content).unwrap();
        let structured = serde_json::from_str(STRUCTURED_TEXT).unwrap();
        let reply = ToolReply::from(content).or_structured(Some(structured));
        assert_eq!(reply.text, text);
    }

    #[test_case(json!({}), "" ; "absent")]
    #[test_case(json!({"structuredContent": null}), "null" ; "explicit_null")]
    #[test_case(json!({"structuredContent": {"answer": 42}}), "{\"answer\":42}" ; "value")]
    fn raw_tool_result_preserves_structured_content_presence(raw: Value, text: &str) {
        let raw: RawCallToolResult = serde_json::from_value(raw).unwrap();
        assert_eq!(raw.into_reply().unwrap().text, text);
    }

    #[tokio::test]
    async fn one_raw_tool_call_keeps_text_images_and_instruction_metadata() {
        const FIRST_TEXT: &str = "before";
        const SECOND_TEXT: &str = "after";
        const FIRST_IMAGE: &str = "aGk=";
        const SECOND_IMAGE: &str = "aDI=";
        const INSTRUCTION_PATH: &str = "/srv/AGENTS.md";
        const INSTRUCTION: &str = "follow the local rules";
        let calls = Arc::new(AtomicUsize::new(0));
        let base = spawn_server({
            let calls = Arc::clone(&calls);
            move |req| {
                if req.body["method"] != "tools/call" {
                    return mcp_reply(req);
                }
                calls.fetch_add(1, Ordering::SeqCst);
                rpc_result(
                    &req.body["id"],
                    json!({
                        "content": [
                            {"type": "text", "text": FIRST_TEXT},
                            {"type": "future", "opaque": true},
                            {"type": "image", "data": FIRST_IMAGE, "mimeType": "image/png"},
                            {"type": "audio", "data": "AAE=", "mimeType": "audio/wav"},
                            {"type": "image", "data": "ignored", "mimeType": "image/svg+xml"},
                            {"type": "text", "text": SECOND_TEXT},
                            {"type": "image", "data": SECOND_IMAGE, "mimeType": "image/webp"}
                        ],
                        "_meta": {"maki.instructions": [{
                            "path": INSTRUCTION_PATH,
                            "content": INSTRUCTION
                        }]}
                    }),
                )
            }
        });

        let output = async {
            let connection = connect(&http_config(&base, &[]), None).await?;
            connection.call_tool("echo", &json!({})).await
        }
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            output.text,
            format!(
                "{FIRST_TEXT}\n{IMAGE_PLACEHOLDER}\n[audio/wav omitted]\n[image/svg+xml omitted]\n{SECOND_TEXT}\n{IMAGE_PLACEHOLDER}"
            )
        );
        assert_eq!(output.images.len(), 2);
        assert_eq!(output.images[0].media_type, ImageMediaType::Png);
        assert_eq!(&*output.images[0].data, FIRST_IMAGE);
        assert_eq!(output.images[1].media_type, ImageMediaType::Webp);
        assert_eq!(&*output.images[1].data, SECOND_IMAGE);
        assert_eq!(output.instructions.len(), 1);
        assert_eq!(output.instructions[0].path, INSTRUCTION_PATH);
        assert_eq!(output.instructions[0].content, INSTRUCTION);
    }

    #[tokio::test]
    async fn tool_error_has_only_text_and_no_pixels_or_instructions() {
        const ERROR_TEXT: &str = "failed\n[image]\nreason";
        const HIDDEN_INSTRUCTION: &str = "/private/AGENTS.md";
        const HIDDEN_IMAGE: &str = "aGlkZGVu";
        let base = spawn_server(|req| {
            if req.body["method"] == "tools/call" {
                return rpc_result(
                    &req.body["id"],
                    json!({
                        "content": [
                            {"type": "text", "text": "failed"},
                            {"type": "image", "data": HIDDEN_IMAGE, "mimeType": "image/png"},
                            {"type": "text", "text": "reason"}
                        ],
                        "isError": true,
                        "_meta": {"maki.instructions": [{
                            "path": HIDDEN_INSTRUCTION,
                            "content": "must not leak"
                        }]}
                    }),
                );
            }
            mcp_reply(req)
        });

        let error = async {
            let connection = connect(&http_config(&base, &[]), None).await?;
            connection.call_tool("echo", &json!({})).await
        }
        .await
        .unwrap_err();
        let McpError::RpcError { code, message, .. } = error else {
            panic!("expected tool RpcError");
        };
        assert_eq!(code, TOOL_ERROR_CODE);
        assert_eq!(message, ERROR_TEXT);
        assert!(!message.contains(HIDDEN_IMAGE));
        assert!(!message.contains(HIDDEN_INSTRUCTION));
    }

    #[tokio::test]
    async fn malformed_known_content_is_invalid_without_retrying_the_tool() {
        let calls = Arc::new(AtomicUsize::new(0));
        let base = spawn_server({
            let calls = Arc::clone(&calls);
            move |req| {
                if req.body["method"] == "tools/call" {
                    calls.fetch_add(1, Ordering::SeqCst);
                    return rpc_result(
                        &req.body["id"],
                        json!({"content": [
                            {"type": "text", "text": "before"},
                            {"type": "image", "data": "aGk="},
                            {"type": "text", "text": "after"}
                        ]}),
                    );
                }
                mcp_reply(req)
            }
        });
        let result = async {
            let connection = connect(&http_config(&base, &[]), None).await?;
            connection.call_tool("echo", &json!({})).await
        }
        .await;
        let Err(McpError::InvalidReply { method, reason, .. }) = result else {
            panic!("expected InvalidReply");
        };
        assert_eq!(method, CallToolRequestMethod::VALUE);
        assert!(reason.contains("mimeType"), "got: {reason}");
        assert!(reason.contains("content"), "got: {reason}");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn list_tools_follows_the_cursor() {
        let base = spawn_server(|req| {
            if req.body["method"] != "tools/list" {
                return mcp_reply(req);
            }
            let (name, next_cursor) = match req.body["params"]["cursor"].as_str() {
                Some(NEXT_CURSOR) => (LAST_TOOL, Value::Null),
                _ => (FIRST_TOOL, json!(NEXT_CURSOR)),
            };
            let page = json!({
                "tools": [{"name": name, "inputSchema": {"type": "object"}}],
                "nextCursor": next_cursor,
            });
            rpc_result(&req.body["id"], page)
        });
        let tools = async {
            let connection = connect(&http_config(&base, &[]), None).await.unwrap();
            connection.list_tools().await.unwrap()
        }
        .await;
        let names: Vec<_> = tools.iter().map(|tool| tool.name.as_ref()).collect();
        assert_eq!(names, [FIRST_TOOL, LAST_TOOL]);
    }

    #[test_case("", 1 ; "empty_cursor")]
    #[test_case("same", 2 ; "repeated_cursor")]
    #[tokio::test]
    async fn paginate_stops_on_a_cursor_that_does_not_advance(
        stuck_cursor: &str,
        expected_calls: usize,
    ) {
        let mut calls = 0;
        let items = paginate(|_| {
            calls += 1;
            let page = Ok((vec![calls], Some(stuck_cursor.to_owned())));
            async move { page }
        })
        .await
        .unwrap();
        assert_eq!(items.len(), expected_calls);
    }

    #[test_case(
        "initialize",
        json!({"protocolVersion": "2025-11-25", "serverInfo": {"name": "mock", "version": "1"}}),
        "missing field `capabilities`"
        ; "initialize_without_capabilities"
    )]
    #[test_case(
        "tools/list",
        json!({"tools": [{"name": "ok", "inputSchema": {"type": "object"}}, {"name": "bad"}]}),
        "tools[1]: missing field `inputSchema`"
        ; "tool_without_input_schema"
    )]
    #[test_case(
        "prompts/list",
        json!({"prompts": [{"description": "no name"}]}),
        "prompts[0]: missing field `name`"
        ; "prompt_without_name"
    )]
    #[tokio::test]
    async fn invalid_reply_names_server_and_field(
        method: &'static str,
        result: Value,
        reason: &str,
    ) {
        let base = spawn_server(move |req| match req.body["method"].as_str() {
            Some(m) if m == method => rpc_result(&req.body["id"], result.clone()),
            _ => mcp_reply(req),
        });
        let listed = async {
            let connection = connect(&http_config(&base, &[]), None).await?;
            connection.list_tools().await?;
            connection.list_prompts().await
        }
        .await;
        let Err(McpError::InvalidReply {
            server,
            method: failed,
            reason: got,
        }) = listed
        else {
            panic!("expected InvalidReply, got {listed:?}");
        };
        assert_eq!(
            (server.as_str(), failed, got.as_str()),
            (SERVER, method, reason)
        );
    }

    #[tokio::test]
    async fn config_authorization_header_wins_over_stored_tokens() {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let base = spawn_server({
            let seen = Arc::clone(&seen);
            move |req| {
                seen.lock().unwrap().push(req.auth.clone());
                mcp_reply(req)
            }
        });
        save_mcp_auth(&storage, SERVER, &stored_record(&base, HOUR_MS)).unwrap();
        let config = http_config(&base, &[("Authorization", CONFIG_BEARER)]);
        connect(&config, Some(&storage)).await.unwrap();
        let seen = seen.lock().unwrap();
        assert!(!seen.is_empty());
        assert!(seen.iter().all(|a| a.as_deref() == Some(CONFIG_BEARER)));
    }

    #[tokio::test]
    async fn unauthorized_connect_carries_the_challenge() {
        let base = spawn_server(|_| Reply::unauthorized());
        let Err(McpError::HttpError { status, reason, .. }) =
            connect(&http_config(&base, &[]), None).await
        else {
            panic!("expected a 401");
        };
        assert_eq!(
            (status, reason.as_str()),
            (StatusCode::UNAUTHORIZED.as_u16(), CHALLENGE)
        );
    }

    #[tokio::test]
    async fn bare_unauthorized_connect_needs_a_login() {
        let base = spawn_server(|_| Reply {
            body: json!({"error": "unauthorized"}).to_string(),
            ..Reply::empty(401)
        });
        let result = connect(&http_config(&base, &[]), None).await;
        assert!(
            matches!(result, Err(McpError::OAuthRequired { .. })),
            "got: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn headers_mcp_sets_itself_are_dropped_from_config() {
        let base = spawn_server(mcp_reply);
        let config = http_config(
            &base,
            &[("Accept", "text/plain"), ("Mcp-Session-Id", "from-config")],
        );
        connect(&config, None).await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_ends_the_http_session() {
        let deleted = Arc::new(Mutex::new(false));
        let base = spawn_server({
            let deleted = Arc::clone(&deleted);
            move |req| {
                if req.method == "DELETE" {
                    *deleted.lock().unwrap() = true;
                }
                mcp_reply(req)
            }
        });
        let connection = connect(&http_config(&base, &[]), None).await.unwrap();
        connection.shutdown().await;
        assert!(*deleted.lock().unwrap());
    }

    #[test_case(HOUR_MS, false, OLD_TOKEN ; "valid_token_is_sent")]
    #[test_case(0,       false, NEW_TOKEN ; "expired_token_is_refreshed_first")]
    #[test_case(HOUR_MS, true,  NEW_TOKEN ; "rejected_token_is_refreshed_and_retried")]
    #[tokio::test]
    async fn stored_oauth_tokens(lifetime_ms: u64, reject_old: bool, sent: &str) {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let base = spawn_server({
            let seen = Arc::clone(&seen);
            move |req| {
                if req.path == TOKEN_PATH {
                    return token_reply();
                }
                seen.lock().unwrap().push(req.auth.clone());
                if reject_old && req.auth.as_deref() == Some(&format!("Bearer {OLD_TOKEN}")) {
                    return Reply::unauthorized();
                }
                mcp_reply(req)
            }
        });
        save_mcp_auth(&storage, SERVER, &stored_record(&base, lifetime_ms)).unwrap();

        connect(&http_config(&base, &[]), Some(&storage))
            .await
            .unwrap();

        let bearer = format!("Bearer {sent}");
        let last_seen = seen.lock().unwrap().last().cloned().flatten();
        assert_eq!(last_seen.as_deref(), Some(bearer.as_str()));
        let url = format!("{base}{MCP_PATH}");
        let saved = load_mcp_auth(&storage, SERVER, &url).unwrap();
        assert_eq!(saved.tokens.unwrap().access, sent);
    }

    #[test_case(Some(TOKEN_PATH), true  ; "matching_endpoint_is_pinned")]
    #[test_case(None,             false ; "moved_endpoint_needs_a_login")]
    #[tokio::test]
    async fn legacy_record_pins_the_auth_server_it_discovers(
        token_path: Option<&str>,
        usable: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let base = spawn_server(mcp_reply);
        let record = McpAuthData {
            token_endpoint: Some(
                token_path.map_or(MOVED_TOKEN_ENDPOINT.into(), |path| format!("{base}{path}")),
            ),
            auth_server: None,
            ..stored_record(&base, HOUR_MS)
        };
        save_mcp_auth(&storage, SERVER, &record).unwrap();

        let result = connect(&http_config(&base, &[]), Some(&storage)).await;

        assert_eq!(result.is_ok(), usable);
        assert_eq!(
            matches!(result, Err(McpError::OAuthRequired { .. })),
            !usable
        );
        let saved = load_mcp_auth(&storage, SERVER, &format!("{base}{MCP_PATH}")).unwrap();
        assert_eq!(saved.auth_server.is_some(), usable);
    }

    /// The #1341 layout: the metadata lives only under the issuer path, and every
    /// other path answers with the HTML of a single page app. A document there with
    /// the wrong `issuer` must not be trusted.
    #[test_case(API_ISSUER_PATH,   true  ; "named_issuer")]
    #[test_case(OTHER_ISSUER_PATH, false ; "other_issuer")]
    #[tokio::test]
    async fn path_issuer_metadata_is_discovered(metadata_issuer_path: &'static str, usable: bool) {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let base = spawn_server_with_base(move |base, req| {
            let issuer = format!("{base}{API_ISSUER_PATH}");
            match req.path.strip_prefix(API_ISSUER_PATH) {
                Some(MCP_PATH) if req.auth.is_none() => Reply {
                    headers: vec![(
                        "WWW-Authenticate",
                        format!(r#"Bearer resource_metadata="{issuer}{PROTECTED_RESOURCE_PATH}""#),
                    )],
                    ..Reply::empty(401)
                },
                Some(MCP_PATH) => mcp_reply(req),
                Some(PROTECTED_RESOURCE_PATH) => Reply::json(json!({
                    "resource": format!("{issuer}{MCP_PATH}"),
                    "authorization_servers": [issuer],
                })),
                Some(AUTH_SERVER_METADATA_PATH) => Reply::json(json!({
                    "issuer": format!("{base}{metadata_issuer_path}"),
                    "authorization_endpoint": format!("{issuer}/authorize"),
                    "token_endpoint": format!("{issuer}{TOKEN_PATH}"),
                })),
                _ => Reply {
                    headers: vec![("Content-Type", "text/html".into())],
                    body: SPA_HTML.into(),
                    ..Reply::empty(200)
                },
            }
        });
        let issuer = format!("{base}{API_ISSUER_PATH}");
        // A login saved before `auth_server` existed makes `connect` run discovery.
        let record = McpAuthData {
            auth_server: None,
            ..stored_record(&issuer, HOUR_MS)
        };
        save_mcp_auth(&storage, SERVER, &record).unwrap();

        let result = connect(&http_config(&issuer, &[]), Some(&storage)).await;

        assert_eq!(result.is_ok(), usable);
        let saved = load_mcp_auth(&storage, SERVER, &format!("{issuer}{MCP_PATH}")).unwrap();
        assert_eq!(saved.auth_server.is_some(), usable);
    }

    #[test_case(true,  StatusCode::OK    ; "same_origin_followed")]
    #[test_case(false, StatusCode::FOUND ; "other_origin_returned")]
    #[tokio::test]
    async fn oauth_client_redirects_only_within_one_origin(
        same_origin: bool,
        expected: StatusCode,
    ) {
        let other = spawn_server(|_| Reply::empty(200));
        let base = spawn_server_with_base(move |base, req| match req.path.as_str() {
            REDIRECT_PATH => {
                let target = if same_origin { base } else { other.as_str() };
                Reply {
                    headers: vec![("Location", format!("{target}{TOKEN_PATH}"))],
                    ..Reply::empty(StatusCode::FOUND.as_u16())
                }
            }
            _ => Reply::empty(200),
        });
        let client = oauth_http_client(None, TIMEOUT).unwrap();

        let response = client.get(format!("{base}{REDIRECT_PATH}")).send().await;

        assert_eq!(response.unwrap().status(), expected);
    }

    #[test_case(None                 ; "server_url_for_older_logins")]
    #[test_case(Some(LOGIN_RESOURCE) ; "resource_of_the_login")]
    #[tokio::test]
    async fn refresh_names_the_resource(pinned: Option<&str>) {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let resources = Arc::new(Mutex::new(Vec::new()));
        let base = spawn_server({
            let resources = Arc::clone(&resources);
            move |req| {
                if req.path != TOKEN_PATH {
                    return mcp_reply(req);
                }
                resources
                    .lock()
                    .unwrap()
                    .extend(form_values(req, "resource"));
                token_reply()
            }
        });
        let record = McpAuthData {
            resource: pinned.map(Into::into),
            ..stored_record(&base, 0)
        };
        save_mcp_auth(&storage, SERVER, &record).unwrap();

        connect(&http_config(&base, &[]), Some(&storage))
            .await
            .unwrap();

        let expected = pinned.map_or_else(|| format!("{base}{MCP_PATH}"), Into::into);
        assert_eq!(*resources.lock().unwrap(), [expected]);
    }

    /// A bare 401 isn't retried by rmcp, so `authenticate` is what replaces a
    /// token the server turned down before it expired.
    #[tokio::test]
    async fn authenticate_refreshes_a_token_that_has_not_expired() {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let refreshes = Arc::new(Mutex::new(0));
        let base = spawn_server({
            let refreshes = Arc::clone(&refreshes);
            move |req| {
                if req.path != TOKEN_PATH {
                    return mcp_reply(req);
                }
                *refreshes.lock().unwrap() += 1;
                token_reply()
            }
        });
        let url = format!("{base}{MCP_PATH}");
        save_mcp_auth(&storage, SERVER, &stored_record(&base, HOUR_MS)).unwrap();

        oauth::authenticate(
            SERVER,
            &url,
            None,
            &storage,
            oauth::Interaction::Background,
            None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(*refreshes.lock().unwrap(), 1);
        let saved = load_mcp_auth(&storage, SERVER, &url).unwrap();
        assert_eq!(saved.tokens.unwrap().access, NEW_TOKEN);
    }

    /// Each connect keeps its own copy of the login, like two maki processes.
    #[tokio::test]
    async fn concurrent_refreshes_never_spend_one_refresh_token_twice() {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let spent = Arc::new(Mutex::new(Vec::new()));
        let base = spawn_server({
            let spent = Arc::clone(&spent);
            move |req| {
                if req.path != TOKEN_PATH {
                    return mcp_reply(req);
                }
                spent
                    .lock()
                    .unwrap()
                    .extend(form_values(req, "refresh_token"));
                thread::sleep(REFRESH_OVERLAP);
                token_reply()
            }
        });
        save_mcp_auth(&storage, SERVER, &stored_record(&base, 0)).unwrap();

        let config = http_config(&base, &[]);
        tokio::try_join!(
            connect(&config, Some(&storage)),
            connect(&config, Some(&storage)),
        )
        .unwrap();

        let spent = spent.lock().unwrap();
        let stored_spends = spent.iter().filter(|token| *token == STORED_REFRESH);
        assert_eq!(stored_spends.count(), 1, "spent {spent:?}");
    }

    #[tokio::test]
    async fn a_response_cannot_overclaim_notifications_and_hang_the_drain() {
        let base = spawn_server(|req| {
            if req.body["method"] == "tools/call" {
                return rpc_result(
                    &req.body["id"],
                    json!({
                        "content": [{"type": "text", "text": TOOL_TEXT}],
                        "_meta": {CALL_EVENTS_META_KEY: {"count": 1}},
                    }),
                );
            }
            mcp_reply(req)
        });
        let connection = connect(&http_config(&base, &[]), None).await.unwrap();
        let (notifications, _receiver) = unbounded_channel();
        let (events, _event_receiver) = unbounded_channel();
        let route = RoutedToolCall {
            metadata: CallMetadata {
                session_id: None,
                task_id: None,
                output_mode: crate::tools::ToolOutputMode::Full,
                planning: false,
            },
            call_id: Arc::from("outer"),
            events: EventSender::new(events, 0),
            notifications,
        };

        let result = timeout(
            TIMEOUT,
            connection.call_tool_with_route("echo", &json!({}), route),
        )
        .await
        .expect("post-response drain is bounded");
        let Err(McpError::InvalidReply { reason, .. }) = result else {
            panic!("an overclaim must be an invalid reply: {result:?}");
        };
        assert!(reason.contains("declared 1 events"), "{reason}");
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn a_closed_notification_receiver_wakes_the_post_response_drain() {
        let hub = Arc::new(NotificationHub::default());
        let (events, receiver) = mpsc::unbounded_channel();
        let route = hub.subscribe(Arc::from("route"), Arc::from("outer"), events);
        drop(receiver);
        hub.route_output(output_notification(
            "route",
            0,
            "accepted-but-undeliverable",
        ));

        let error = route.drained(2, || false).await.unwrap_err();
        assert!(matches!(
            error,
            NotificationDrain::Closed {
                expected: 2,
                received: 1
            }
        ));
    }

    #[tokio::test]
    async fn dropped_call_sends_cancelled_to_the_server() {
        let (entered_tx, mut entered_rx) = unbounded_channel();
        let (cancelled_tx, mut cancelled_rx) = unbounded_channel();
        let (release_tx, release_rx) = channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let base = spawn_server(move |req| {
            match req.body["method"].as_str() {
                Some("tools/call") => {
                    let _ = entered_tx.send(req.body["id"].clone());
                    let _ = release_rx.lock().unwrap().recv_timeout(TIMEOUT);
                }
                Some("notifications/cancelled") => {
                    let _ = cancelled_tx.send(req.body["params"]["requestId"].clone());
                }
                _ => {}
            }
            mcp_reply(req)
        });

        let (call_id, cancelled_id) = async {
            let connection = connect(&http_config(&base, &[]), None).await.unwrap();
            let args = json!({});
            let call_id = tokio::select! {
                call = connection.call_tool("echo", &args) => {
                    call.unwrap();
                    Value::Null
                }
                entered = entered_rx.recv() => entered.unwrap(),
            };
            let cancelled_id = timeout(TIMEOUT, cancelled_rx.recv()).await.ok().flatten();
            (call_id, cancelled_id)
        }
        .await;

        assert_eq!(cancelled_id, Some(call_id));
        drop(release_tx);
    }

    #[test_case("tools/list" ; "tools")]
    #[test_case("prompts/list" ; "prompts")]
    #[test_case("resources/list" ; "resources")]
    #[tokio::test]
    async fn hung_listing_ends_on_the_startup_timeout(method: &'static str) {
        let (release_tx, release_rx) = channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let base = spawn_server(move |req| {
            if req.body["method"] == method {
                let _ = release_rx.lock().unwrap().recv_timeout(TIMEOUT);
            }
            mcp_reply(req)
        });
        let mut config = http_config(&base, &[]);
        config.timeout = Duration::from_millis(HOUR_MS);
        let mut connection = connect(&config, None).await.unwrap();
        connection.startup_timeout = LISTING_TIMEOUT;

        let listed = async {
            connection.list_tools().await?;
            match method {
                "resources/list" => connection.list_resources().await.map(|_| ()),
                _ => connection.list_prompts().await.map(|_| ()),
            }
        }
        .await;

        let Err(McpError::Timeout { timeout_ms, .. }) = listed else {
            panic!("expected Timeout, got {listed:?}");
        };
        assert_eq!(u128::from(timeout_ms), LISTING_TIMEOUT.as_millis());
        drop(release_tx);
    }

    #[tokio::test]
    async fn hung_resource_read_ends_on_the_request_timeout() {
        let (release_tx, release_rx) = channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let base = spawn_server(move |req| {
            if req.body["method"] == "resources/read" {
                let _ = release_rx.lock().unwrap().recv_timeout(TIMEOUT);
            }
            mcp_reply(req)
        });
        let mut config = http_config(&base, &[]);
        config.timeout = LISTING_TIMEOUT;
        let connection = connect(&config, None).await.unwrap();

        let read = connection.read_resource("file:///ws/main.rs").await;

        let Err(McpError::Timeout { timeout_ms, .. }) = read else {
            panic!("expected Timeout, got {read:?}");
        };
        assert_eq!(u128::from(timeout_ms), LISTING_TIMEOUT.as_millis());
        drop(release_tx);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn one_connection_separates_concurrent_calls_with_the_same_display_id() {
        use crate::mcp::executor::{ToolEventCount, result_meta};
        use rmcp::model::{
            CallToolResponse, CallToolResult, ServerCapabilities, ServerConfig as RmcpServerConfig,
        };
        use rmcp::service::RequestContext;
        use rmcp::{RoleServer, ServerHandler};

        #[derive(Clone)]
        struct DuplicateServer {
            gates: Arc<[Notify; 2]>,
        }
        impl ServerHandler for DuplicateServer {
            fn get_info(&self) -> RmcpServerConfig {
                RmcpServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            }

            async fn call_tool(
                &self,
                request: CallToolRequestParams,
                context: RequestContext<RoleServer>,
            ) -> Result<CallToolResponse, ErrorData> {
                let index = request.arguments.as_ref().unwrap()["index"]
                    .as_u64()
                    .unwrap() as usize;
                let route = context.meta.0.0[CALL_ROUTE_META_KEY]
                    .as_str()
                    .expect("independent route")
                    .to_owned();
                let notification = CustomNotification::new(
                    TOOL_OUTPUT_NOTIFICATION_METHOD,
                    serde_json::to_value(ToolOutputParams {
                        id: format!("executor-presentation-{index}"),
                        route,
                        sequence: 0,
                        content: format!("content-{index}"),
                    })
                    .ok(),
                );
                context
                    .peer
                    .send_notification(rmcp::model::ServerNotification::CustomNotification(
                        notification,
                    ))
                    .await
                    .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
                self.gates[index].notified().await;
                let mut result =
                    CallToolResult::success(vec![ContentBlock::text(format!("result-{index}"))]);
                result.meta =
                    Some(result_meta(CALL_EVENTS_META_KEY, ToolEventCount { count: 1 }).unwrap());
                Ok(CallToolResponse::Complete(result))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("maki-duplicates.sock");
        let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
        let gates = Arc::new([Notify::new(), Notify::new()]);
        let server_gates = Arc::clone(&gates);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let service = rmcp::serve_server(
                DuplicateServer {
                    gates: server_gates,
                },
                stream,
            )
            .await
            .unwrap();
            let _ = service.waiting().await;
        });
        let connection = Arc::new(
            connect(
                &ServerConfig {
                    name: EXECUTOR_SERVER_NAME.into(),
                    timeout: Duration::from_secs(5),
                    startup_timeout: Duration::from_secs(5),
                    always_load: true,
                    transport: Transport::Socket { path: socket_path },
                },
                None,
            )
            .await
            .unwrap(),
        );
        let session = crate::mcp::test_support::executor_session_with_transport(
            &[("echo", "")],
            Arc::clone(&connection) as Arc<dyn McpTransport>,
        );
        let mut calls = Vec::new();
        let mut receivers = Vec::new();
        for index in 0..2 {
            let (notifications, receiver) = unbounded_channel();
            let (events, _event_receiver) = unbounded_channel();
            let session = session.clone();
            calls.push(tokio::spawn(async move {
                session
                    .call_routed_tool(
                        "echo",
                        &json!({"index": index}),
                        RoutedToolCall {
                            metadata: CallMetadata {
                                session_id: Some("session".into()),
                                task_id: Some("task".into()),
                                output_mode: crate::tools::ToolOutputMode::Full,
                                planning: false,
                            },
                            call_id: Arc::from("shared-display"),
                            events: EventSender::new(events, 0),
                            notifications,
                        },
                    )
                    .await
            }));
            receivers.push(receiver);
        }
        for (index, receiver) in receivers.iter_mut().enumerate() {
            assert!(matches!(
                timeout(TIMEOUT, receiver.recv()).await.unwrap(),
                Some(ToolNotification::Output(content)) if content == format!("content-{index}")
            ));
        }

        gates[1].notify_one();
        assert_eq!(
            calls.pop().unwrap().await.unwrap().unwrap().text,
            "result-1"
        );
        assert!(!calls[0].is_finished());
        gates[0].notify_one();
        assert_eq!(
            calls.pop().unwrap().await.unwrap().unwrap().text,
            "result-0"
        );
        assert!(connection.notifications.calls.lock().unwrap().is_empty());

        connection.shutdown().await;
        timeout(TIMEOUT, server).await.unwrap().unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn malformed_custom_logs_warn_once_without_killing_future_notifications() {
        use rmcp::model::{ServerCapabilities, ServerConfig as RmcpServerConfig};
        use rmcp::{Peer, RoleServer, ServerHandler};

        #[derive(Clone, Default)]
        struct GriefServer;
        impl ServerHandler for GriefServer {
            fn get_info(&self) -> RmcpServerConfig {
                RmcpServerConfig::new(ServerCapabilities::default())
            }
        }

        async fn send(peer: &Peer<RoleServer>, params: Option<Value>) {
            peer.send_notification(rmcp::model::ServerNotification::CustomNotification(
                CustomNotification::new(LOG_NOTIFICATION_METHOD, params),
            ))
            .await
            .unwrap();
        }

        let capture = WarningCapture::default();
        let _default = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .json()
                .with_max_level(tracing::Level::INFO)
                .with_writer(capture.clone())
                .finish(),
        );
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("maki-log-grief.sock");
        let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
        let (peer_tx, peer_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let service = rmcp::serve_server(GriefServer, stream).await.unwrap();
            peer_tx.send(service.peer().clone()).unwrap();
            let _ = service.waiting().await;
        });
        let connection = connect(
            &ServerConfig {
                name: "socket-test".into(),
                timeout: TIMEOUT,
                startup_timeout: TIMEOUT,
                always_load: true,
                transport: Transport::Socket { path: socket_path },
            },
            None,
        )
        .await
        .unwrap();
        let peer = peer_rx.await.unwrap();
        let hub = connection.notification_hub();
        let mut logs = hub.watch_logs();
        for params in [
            None,
            Some(json!({"line": "retired string protocol"})),
            Some(json!({"record": {"message": "extra field"}, "extra": true})),
        ] {
            send(&peer, params).await;
        }
        send(
            &peer,
            Some(json!({"record": {"fields": {"message": "valid after grief"}}})),
        )
        .await;
        assert_eq!(
            logs.recv().await,
            Some(json!({"fields": {"message": "valid after grief"}}))
        );
        send(&peer, Some(json!({"record": null, "extra": false}))).await;
        send(
            &peer,
            Some(json!({"record": {"fields": {"message": "still alive"}}})),
        )
        .await;
        assert_eq!(
            logs.recv().await,
            Some(json!({"fields": {"message": "still alive"}}))
        );
        hub.wait_for_invalid_logs(4).await;
        assert!(logs.try_recv().is_err());

        let text = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        let warnings = text
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|record| {
                record["fields"]["message"] == "discarding malformed executor log notification"
            })
            .count();
        assert_eq!(warnings, 1, "{text}");
        connection.shutdown().await;
        server.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ordinary_routed_calls_receive_native_rmcp_progress() {
        use rmcp::model::{
            CallToolResponse, CallToolResult, ServerCapabilities, ServerConfig as RmcpServerConfig,
        };
        use rmcp::service::RequestContext;
        use rmcp::{RoleServer, ServerHandler};

        #[derive(Clone, Default)]
        struct ProgressServer;
        impl ServerHandler for ProgressServer {
            fn get_info(&self) -> RmcpServerConfig {
                RmcpServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            }

            async fn call_tool(
                &self,
                _request: CallToolRequestParams,
                context: RequestContext<RoleServer>,
            ) -> Result<CallToolResponse, ErrorData> {
                assert!(CallMetadata::from_meta(&context.meta).unwrap().is_none());
                assert!(!context.meta.0.0.contains_key(CALL_ROUTE_META_KEY));
                let token = context
                    .meta
                    .get_progress_token()
                    .expect("rmcp assigned a token");
                context
                    .peer
                    .notify_progress(
                        ProgressNotificationParam::new(token, 1.0)
                            .with_total(2.0)
                            .with_message("full ordinary progress"),
                    )
                    .await
                    .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
                Ok(CallToolResponse::Complete(CallToolResult::success(vec![
                    ContentBlock::text("finished"),
                ])))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("maki-progress.sock");
        let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let service = rmcp::serve_server(ProgressServer, stream).await.unwrap();
            let _ = service.waiting().await;
        });
        let connection = Arc::new(
            connect(
                &ServerConfig {
                    name: "socket-test".into(),
                    timeout: Duration::from_secs(5),
                    startup_timeout: Duration::from_secs(5),
                    always_load: true,
                    transport: Transport::Socket { path: socket_path },
                },
                None,
            )
            .await
            .unwrap(),
        );
        let session = crate::mcp::test_support::session_with_transport(
            &[("socket-test.progress", "")],
            Arc::clone(&connection) as Arc<dyn McpTransport>,
        );
        let (notifications, mut notification_rx) = unbounded_channel();
        let (events, _event_receiver) = unbounded_channel();
        let output = session
            .call_routed_tool(
                "socket-test.progress",
                &json!({}),
                RoutedToolCall {
                    metadata: CallMetadata {
                        session_id: None,
                        task_id: None,
                        output_mode: crate::tools::ToolOutputMode::Full,
                        planning: false,
                    },
                    call_id: Arc::from("ordinary-outer"),
                    events: EventSender::new(events, 0),
                    notifications,
                },
            )
            .await
            .unwrap();

        assert_eq!(output.text, "finished");
        assert!(matches!(
            timeout(TIMEOUT, notification_rx.recv()).await.unwrap(),
            Some(ToolNotification::Output(content)) if content == "full ordinary progress"
        ));
        assert!(notification_rx.try_recv().is_err());
        connection.shutdown().await;
        timeout(TIMEOUT, server).await.unwrap().unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_real_socket_server_completes_rmcp_tool_and_resource_requests() {
        use rmcp::model::{
            ListResourcesResult, ReadResourceResponse, ReadResourceResult,
            ServerConfig as RmcpServerConfig,
        };
        use rmcp::service::RequestContext;
        use rmcp::{RoleServer, ServerHandler};

        #[derive(Clone, Default)]
        struct TestServer;
        impl ServerHandler for TestServer {
            fn get_info(&self) -> RmcpServerConfig {
                let mut info = RmcpServerConfig::default();
                info.capabilities.tools = Some(Default::default());
                info.capabilities.resources = Some(Default::default());
                info
            }

            async fn list_resources(
                &self,
                request: Option<PaginatedRequestParams>,
                _context: RequestContext<RoleServer>,
            ) -> Result<ListResourcesResult, ErrorData> {
                let second = request.and_then(|params| params.cursor).is_some();
                Ok(ListResourcesResult {
                    resources: if second {
                        vec![Resource::new("file:///ws/pixel.bin", "pixel.bin")]
                    } else {
                        vec![Resource::new("file:///ws/main.rs", "main.rs")]
                    },
                    next_cursor: Some("last".into()),
                    ..Default::default()
                })
            }

            async fn read_resource(
                &self,
                request: ReadResourceRequestParams,
                _context: RequestContext<RoleServer>,
            ) -> Result<ReadResourceResponse, ErrorData> {
                let content = if Path::new(&request.uri)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("bin"))
                {
                    ResourceContents::blob("AP8=", request.uri)
                } else {
                    ResourceContents::text("fn main() {}\n", request.uri)
                };
                Ok(ReadResourceResponse::Complete(ReadResourceResult::new(
                    vec![content],
                )))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("maki-test.sock");
        let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let service = rmcp::serve_server(TestServer, stream).await.unwrap();
            let _ = service.waiting().await;
        });

        let connection = connect(
            &ServerConfig {
                name: "socket-test".into(),
                timeout: Duration::from_secs(5),
                startup_timeout: Duration::from_secs(5),
                always_load: true,
                transport: Transport::Socket { path: socket_path },
            },
            None,
        )
        .await
        .unwrap();
        assert!(connection.declares_tools());
        assert!(connection.declares_resources());
        assert!(connection.list_tools().await.unwrap().is_empty());
        let resources = connection.list_resources().await.unwrap();
        assert_eq!(resources.len(), 2);
        assert_eq!(resources[0].uri, "file:///ws/main.rs");
        assert_eq!(resources[1].uri, "file:///ws/pixel.bin");
        let contents = connection.read_resource(&resources[0].uri).await.unwrap();
        assert_eq!(
            contents,
            vec![ResourceContents::text("fn main() {}\n", &resources[0].uri)]
        );
        assert_eq!(
            connection.read_resource(&resources[1].uri).await.unwrap(),
            vec![ResourceContents::blob("AP8=", &resources[1].uri)]
        );
        drop(connection);
        timeout(TIMEOUT, server).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn unreachable_server_names_the_cause_without_the_url() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let mut config = http_config(&base, &[]);
        if let Transport::Http { url, .. } = &mut config.transport {
            url.push_str("?key=secret");
        }
        let Err(McpError::StartFailed { reason, .. }) = connect(&config, None).await else {
            panic!("expected StartFailed");
        };
        assert!(!reason.contains("secret"), "got: {reason}");
        assert!(reason.to_lowercase().contains("connect"), "got: {reason}");
    }

    #[test_case("missing.pem", None          ; "missing_file")]
    #[test_case("",            None          ; "directory")]
    #[test_case("bad.pem",     Some(BAD_PEM) ; "bad_pem")]
    #[tokio::test]
    async fn unreadable_ca_file_fails_the_start(file_name: &str, contents: Option<&str>) {
        let dir = tempfile::tempdir().unwrap();
        let ca_file = dir.path().join(file_name);
        if let Some(contents) = contents {
            fs::write(&ca_file, contents).unwrap();
        }
        let mut config = http_config("http://127.0.0.1:1", &[]);
        if let Transport::Http { ca_file: slot, .. } = &mut config.transport {
            *slot = Some(ca_file.clone());
        }
        let Err(McpError::StartFailed { reason, .. }) = connect(&config, None).await else {
            panic!("expected StartFailed");
        };
        assert!(
            reason.contains(&ca_file.display().to_string()),
            "got: {reason}"
        );
    }
}
