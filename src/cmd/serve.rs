use std::borrow::Cow;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use maki_agent::agent::tool_dispatch;
use maki_agent::mcp::{
    EXECUTOR_MAX_LINE_BYTES, INSTRUCTIONS_META_KEY, TOOL_OUTPUT_NOTIFICATION_METHOD,
    ToolOutputParams, WORKSPACE_METHOD, WorkspaceResult,
};
use maki_agent::permissions::PermissionManager;
use maki_agent::tools::schema::sanitize_tool_input_schema;
use maki_agent::tools::{
    CallOrigin, DescriptionContext, FileAccess, ToolAudience, ToolContext, ToolFilter, ToolRegistry,
};
use maki_agent::{AgentEvent, AgentMode, CancelToken, Envelope, EventSender};
use maki_config::{PermissionsConfig, PluginsConfig, ProjectConfig};
use maki_lua::{Interaction, PluginHost};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, CustomNotification,
    CustomRequest, CustomResult, ErrorCode, ErrorData, ListResourcesResult, ListToolsResult,
    MetaObject, PaginatedRequestParams, ProtocolVersion, ReadResourceRequestParams,
    ReadResourceResponse, ReadResourceResult, ResourceContents, ServerCapabilities, ServerConfig,
    ServerNotification,
};
use rmcp::service::{RequestContext, ServerInitializeError, serve_server_with_ct};
use rmcp::transport::async_rw::AsyncRwTransport;
use rmcp::{RoleServer, ServerHandler};
use serde_json::{Value, json};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info, warn};

const SOCKET_MODE: u32 = 0o660;
const DIRECTORY_MODE: u32 = 0o700;
const CANCELLED: &str = "cancelled";

const EXECUTOR_BUILTINS: &[&str] = &[
    "bash",
    "code_execution",
    "edit",
    "glob",
    "grep",
    "index",
    "list",
    "read",
    "skill",
    "view_image",
    "write",
];

static EXECUTOR_PROTOCOL_VERSIONS: [ProtocolVersion; 1] = [ProtocolVersion::LATEST_WITH_INITIALIZE];

struct Executor {
    workspace: PathBuf,
    registry: Arc<ToolRegistry>,
    host: PluginHost,
    file_access: Arc<FileAccess>,
    next_call: AtomicU64,
}

impl Executor {
    fn load(workspace: &Path) -> Result<Arc<Self>> {
        let workspace = workspace
            .canonicalize()
            .with_context(|| format!("canonicalize workspace {}", workspace.display()))?;
        let registry = Arc::clone(ToolRegistry::global_arc());
        let mut host = PluginHost::start(Arc::clone(&registry), Interaction::None, true)
            .context("initialize lua plugin host")?;
        host.load_builtins(&PluginsConfig {
            enabled: true,
            names: EXECUTOR_BUILTINS
                .iter()
                .map(|name| (*name).to_owned())
                .collect(),
            packages: Vec::new(),
            opts: Default::default(),
        })
        .context("load executor builtins")?;
        Ok(Arc::new(Self {
            workspace,
            registry,
            host,
            file_access: FileAccess::fresh(),
            next_call: AtomicU64::new(1),
        }))
    }

    fn context(&self, events: &EventSender, cancel: CancelToken) -> ToolContext {
        ToolContext {
            attach_instructions: false,
            ..maki_agent::tools::interpreter_ctx(
                &AgentMode::Build,
                events,
                cancel,
                Arc::new(PermissionManager::new(
                    PermissionsConfig {
                        yolo: true,
                        ..Default::default()
                    },
                    self.workspace.clone(),
                    ProjectConfig::discover(&self.workspace),
                    self.host.plugin_rules(),
                )),
                Arc::clone(&self.file_access),
                None,
                Arc::clone(&self.registry),
            )
        }
    }
}

async fn forward_event(peer: &rmcp::service::Peer<RoleServer>, event: AgentEvent) -> bool {
    let AgentEvent::ToolOutput { id, content } = event else {
        return true;
    };
    let notification = CustomNotification::new(
        TOOL_OUTPUT_NOTIFICATION_METHOD,
        Some(json!(ToolOutputParams { id, content })),
    );
    peer.send_notification(ServerNotification::CustomNotification(notification))
        .await
        .is_ok()
}

#[derive(Clone)]
struct ExecutorHandler {
    executor: Arc<Executor>,
}

impl ExecutorHandler {
    async fn execute(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let name = request.name.into_owned();
        if !self.executor.registry.has(&name) {
            return Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                format!("unknown tool: {name}"),
                None,
            ));
        }
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        let run_id = self.executor.next_call.fetch_add(1, Ordering::Relaxed);
        let id = format!("executor-{run_id}");
        let (trigger, cancel) = CancelToken::new();
        let handle = trigger.handle();
        let request_ct = context.ct.clone();
        let watcher = AbortOnDropHandle::new(tokio::spawn(async move {
            request_ct.cancelled().await;
            handle.fire();
        }));
        if context.ct.is_cancelled() {
            trigger.handle().fire();
            stop_task(watcher).await;
            return Ok(CallToolResult::error(vec![ContentBlock::text(CANCELLED)]).into());
        }

        let (event_tx_raw, mut event_rx) = tokio::sync::mpsc::unbounded_channel::<Envelope>();
        let event_tx = EventSender::new(event_tx_raw, run_id);
        let peer = context.peer.clone();
        let ctx = self.executor.context(&event_tx, cancel);
        let mut dispatch = Box::pin(tool_dispatch::run(
            id,
            &name,
            &arguments,
            &ctx,
            CallOrigin::Model,
        ));
        let mut receiving = true;
        let done = loop {
            tokio::select! {
                done = &mut dispatch => {
                    while let Ok(envelope) = event_rx.try_recv() {
                        if !forward_event(&peer, envelope.event).await {
                            break;
                        }
                    }
                    break done;
                }
                envelope = event_rx.recv(), if receiving => match envelope {
                    Some(envelope) => {
                        receiving = forward_event(&peer, envelope.event).await;
                    }
                    None => receiving = false,
                }
            }
        };
        // Plugins can retain senders, so completion explicitly drops the drain
        // instead of waiting for the channel to reach EOF.
        drop(event_rx);
        drop(dispatch);
        let instructions = ctx.call_instructions.take();
        drop(ctx);
        drop(event_tx);
        drop(trigger);
        stop_task(watcher).await;

        let text = if done.is_error {
            done.output.as_display_text()
        } else {
            done.output.as_text()
        };
        let mut content = vec![ContentBlock::text(text)];
        if !done.is_error {
            content.extend(done.image_sources().map(|source| {
                ContentBlock::image(source.data.to_string(), source.media_type.mime())
            }));
        }
        let mut result = if done.is_error {
            CallToolResult::error(content)
        } else {
            CallToolResult::success(content)
        };
        if !done.is_error && !instructions.is_empty() {
            let mut meta = serde_json::Map::new();
            meta.insert(
                INSTRUCTIONS_META_KEY.into(),
                serde_json::to_value(instructions).expect("instruction blocks serialize"),
            );
            result.meta = Some(MetaObject(meta));
        }
        Ok(CallToolResponse::Complete(result))
    }
}

impl ServerHandler for ExecutorHandler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build(),
        )
        .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&EXECUTOR_PROTOCOL_VERSIONS)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let description = DescriptionContext {
            filter: &ToolFilter::All,
            audience: ToolAudience::MAIN,
            workflow: false,
            mcp: false,
        };
        let registry = self.executor.registry.iter();
        let mut tools = registry
            .iter()
            .filter(|entry| entry.tool.audience().contains(ToolAudience::MAIN))
            .filter(|entry| description.filter.matches(entry.name()))
            .filter_map(|entry| {
                let schema = entry.tool.offered_schema(false)?;
                let Value::Object(schema) = sanitize_tool_input_schema(schema) else {
                    unreachable!("sanitized tool schemas are objects");
                };
                Some(rmcp::model::Tool::new(
                    entry.name().to_owned(),
                    entry.tool.description(&description).into_owned(),
                    schema,
                ))
            })
            .collect::<Vec<_>>();
        tools.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.execute(request, context).await
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        Ok(ListResourcesResult::with_all_items(Vec::new()))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let path = request
            .uri
            .strip_prefix("file://")
            .ok_or_else(|| ErrorData::invalid_params("only file:// URIs are served", None))?;
        let path = Path::new(path);
        if !path.is_absolute() {
            return Err(ErrorData::invalid_params(
                "resource path must be absolute",
                None,
            ));
        }
        let canonical = path.canonicalize().map_err(|error| {
            ErrorData::invalid_params(format!("cannot read resource: {error}"), None)
        })?;
        if !canonical.starts_with(&self.executor.workspace) {
            return Err(ErrorData::invalid_params(
                "resource is outside the workspace",
                None,
            ));
        }
        let text = fs::read_to_string(&canonical).map_err(|error| {
            ErrorData::invalid_params(format!("cannot read resource: {error}"), None)
        })?;
        Ok(ReadResourceResponse::Complete(ReadResourceResult::new(
            vec![ResourceContents::text(text, request.uri)],
        )))
    }

    async fn on_custom_request(
        &self,
        request: CustomRequest,
        _context: RequestContext<RoleServer>,
    ) -> Result<CustomResult, ErrorData> {
        if request.method != WORKSPACE_METHOD {
            return Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                request.method,
                None,
            ));
        }
        let empty = match request.params {
            None | Some(Value::Null) => true,
            Some(Value::Object(params)) => params.is_empty(),
            _ => false,
        };
        if !empty {
            return Err(ErrorData::invalid_params(
                "maki.workspace expects empty params",
                None,
            ));
        }
        Ok(CustomResult::new(json!(WorkspaceResult {
            cwd: self.executor.workspace.to_string_lossy().into_owned(),
        })))
    }
}

struct SocketGuard {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let Ok(metadata) = fs::symlink_metadata(&self.path) else {
            return;
        };
        if !metadata.file_type().is_socket()
            || metadata.dev() != self.device
            || metadata.ino() != self.inode
        {
            return;
        }
        if let Err(error) = fs::remove_file(&self.path)
            && error.kind() != ErrorKind::NotFound
        {
            warn!(socket = %self.path.display(), %error, "cannot remove executor socket");
        }
    }
}

struct BoundSocket {
    listener: UnixListener,
    _guard: SocketGuard,
}

fn create_parent(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(DIRECTORY_MODE);
    builder
        .create(path)
        .with_context(|| format!("create socket directory {}", path.display()))
}

fn bind_socket(path: &Path) -> Result<BoundSocket> {
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::path::absolute(path).with_context(|| format!("resolve socket {}", path.display()))?
    };
    let file_name = path
        .file_name()
        .ok_or_else(|| color_eyre::eyre::eyre!("socket path needs a file name"))?;
    let parent = path
        .parent()
        .ok_or_else(|| color_eyre::eyre::eyre!("socket path needs a parent"))?;
    create_parent(parent)?;
    let parent = parent
        .canonicalize()
        .with_context(|| format!("canonicalize socket directory {}", parent.display()))?;
    let path = parent.join(file_name);
    match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.file_type().is_socket() => {
            fs::remove_file(&path)
                .with_context(|| format!("remove stale socket {}", path.display()))?;
        }
        Ok(_) => bail!(
            "refusing to replace non-socket at {}; move it away or choose another path",
            path.display()
        ),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| format!("inspect socket {}", path.display()));
        }
    }

    let listener = UnixListener::bind(&path)
        .with_context(|| format!("bind executor socket {}", path.display()))?;
    let metadata = fs::symlink_metadata(&path)
        .with_context(|| format!("inspect bound executor socket {}", path.display()))?;
    let guard = SocketGuard {
        device: metadata.dev(),
        inode: metadata.ino(),
        path: path.clone(),
    };
    fs::set_permissions(&path, fs::Permissions::from_mode(SOCKET_MODE))
        .with_context(|| format!("chmod executor socket {}", path.display()))?;
    info!(socket = %path.display(), "executor listening");
    Ok(BoundSocket {
        listener,
        _guard: guard,
    })
}

async fn stop_task(task: AbortOnDropHandle<()>) {
    task.abort();
    match task.await {
        Ok(()) => {}
        Err(error) if error.is_cancelled() => {}
        Err(error) => warn!(%error, "executor cleanup task failed"),
    }
}

async fn serve_connection(stream: UnixStream, executor: Arc<Executor>, ct: CancellationToken) {
    let (read, write) = stream.into_split();
    let transport = AsyncRwTransport::<RoleServer, _, _>::new_server(read, write)
        .with_max_line_length(EXECUTOR_MAX_LINE_BYTES);
    let handler = ExecutorHandler { executor };
    match serve_server_with_ct(handler, transport, ct).await {
        Ok(service) => {
            if let Err(error) = service.waiting().await {
                warn!(%error, "executor connection task failed");
            }
        }
        Err(ServerInitializeError::Cancelled) => debug!("executor connection cancelled"),
        Err(error) => debug!(%error, "executor connection did not initialize"),
    }
}

async fn serve_bound(bound: BoundSocket, executor: Arc<Executor>, ct: CancellationToken) {
    let BoundSocket { listener, _guard } = bound;
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            () = ct.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(serve_connection(
                        stream,
                        Arc::clone(&executor),
                        ct.child_token(),
                    ));
                }
                Err(error) => warn!(%error, "executor accept failed"),
            },
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = completed {
                    warn!(%error, "executor connection task failed");
                }
            }
        }
    }

    ct.cancel();
    while let Some(completed) = connections.join_next().await {
        if let Err(error) = completed {
            warn!(%error, "executor connection task failed during shutdown");
        }
    }
}

fn prepare_workspace(workspace: Option<PathBuf>) -> Result<PathBuf> {
    let workspace = match workspace {
        Some(workspace) => workspace,
        None => std::env::current_dir().context("resolve current directory")?,
    };
    fs::create_dir_all(&workspace)
        .with_context(|| format!("create workspace {}", workspace.display()))?;
    let workspace = workspace
        .canonicalize()
        .with_context(|| format!("canonicalize workspace {}", workspace.display()))?;
    if !workspace.is_dir() {
        bail!("workspace is not a directory: {}", workspace.display());
    }
    std::env::set_current_dir(&workspace).context("chdir workspace")?;
    Ok(workspace)
}

pub async fn run(socket: PathBuf, workspace: Option<PathBuf>) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let socket = std::path::absolute(socket).context("resolve executor socket")?;
    let workspace = prepare_workspace(workspace)?;
    let executor = Executor::load(&workspace)?;
    let bound = bind_socket(&socket)?;
    let ct = CancellationToken::new();
    let signal_ct = ct.clone();
    let signal = AbortOnDropHandle::new(tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => signal_ct.cancel(),
            Err(error) => warn!(%error, "cannot watch Ctrl-C"),
        }
    }));
    serve_bound(bound, executor, ct).await;
    stop_task(signal).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;
    use std::time::{Duration, SystemTime};

    use maki_agent::tools::{
        ExecFuture, HeaderFuture, HeaderResult, ParseError, ToolExecResult, ToolInvocation,
        ToolSource,
    };
    use maki_agent::{ImageMediaType, ImageSource, InstructionBlock, TextOutput, ToolOutput};
    use maki_providers::test_support::isolated_home;
    use rmcp::model::{
        ClientCapabilities, ClientConfig, Implementation, ReadResourceRequestParams, Tool,
    };
    use rmcp::service::{NotificationContext, Peer, RunningService, ServiceError};
    use rmcp::{ClientHandler, RoleClient, ServiceExt};
    use tempfile::TempDir;
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
    use tokio::time::timeout;

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(5);
    static EXECUTOR_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct OutputTool;
    struct OutputInvocation;

    impl maki_agent::tools::Tool for OutputTool {
        fn name(&self) -> &str {
            "output_probe"
        }

        fn description(&self, _context: &DescriptionContext) -> Cow<'_, str> {
            "Forward two accumulated output snapshots".into()
        }

        fn schema(&self) -> Value {
            json!({ "type": "object", "properties": {} })
        }

        fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(OutputInvocation))
        }
    }

    impl ToolInvocation for OutputInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("output probe".into()))
        }

        fn execute<'a>(self: Box<Self>, context: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                for content in ["stream-", "stream-ready"] {
                    context
                        .event_tx
                        .send(AgentEvent::ToolOutput {
                            id: "probe-output".into(),
                            content: content.into(),
                        })
                        .expect("output receiver is active");
                }
                ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain("done".into())))
            })
        }
    }

    struct MediaTool;
    struct MediaInvocation {
        nested: bool,
        is_error: bool,
    }

    impl maki_agent::tools::Tool for MediaTool {
        fn name(&self) -> &str {
            "media_probe"
        }

        fn description(&self, _context: &DescriptionContext) -> Cow<'_, str> {
            "Return images and instruction metadata".into()
        }

        fn schema(&self) -> Value {
            json!({
                "type": "object",
                "properties": {
                    "nested": {"type": "boolean"},
                    "error": {"type": "boolean"}
                }
            })
        }

        fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(MediaInvocation {
                nested: input["nested"].as_bool().unwrap_or(false),
                is_error: input["error"].as_bool().unwrap_or(false),
            }))
        }
    }

    impl ToolInvocation for MediaInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("media probe".into()))
        }

        fn execute<'a>(self: Box<Self>, context: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                const CAPTION: &str = "shot";
                const FIRST_IMAGE: &str = "aGk=";
                const SECOND_IMAGE: &str = "aDI=";
                const INSTRUCTION_PATH: &str = "/executor/AGENTS.md";
                context.call_instructions.record(vec![InstructionBlock {
                    path: INSTRUCTION_PATH.into(),
                    content: "executor rules".into(),
                }]);
                if self.is_error {
                    return ToolExecResult::from(Err::<ToolOutput, _>("media failed".to_owned()));
                }
                if self.nested {
                    let child = tool_dispatch::run(
                        "nested-image".into(),
                        "media_probe",
                        &json!({}),
                        context,
                        CallOrigin::Nested,
                    )
                    .await;
                    return ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain(
                        format!("nested: {}", child.output.as_display_text()).into(),
                    )));
                }
                ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain(TextOutput {
                    images: vec![
                        ImageSource::new(ImageMediaType::Png, Arc::from(FIRST_IMAGE)),
                        ImageSource::new(ImageMediaType::Jpeg, Arc::from(SECOND_IMAGE)),
                    ],
                    ..TextOutput::from(CAPTION)
                })))
            })
        }
    }

    struct RecordingClient {
        notifications: UnboundedSender<CustomNotification>,
    }

    impl ClientHandler for RecordingClient {
        fn get_info(&self) -> ClientConfig {
            ClientConfig::new(
                ClientCapabilities::default(),
                Implementation::new("maki-executor-test", env!("CARGO_PKG_VERSION")),
            )
            .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
        }

        async fn on_custom_notification(
            &self,
            notification: CustomNotification,
            _context: NotificationContext<RoleClient>,
        ) {
            let _ = self.notifications.send(notification);
        }
    }

    struct TestClient {
        service: Option<RunningService<RoleClient, RecordingClient>>,
        notifications: UnboundedReceiver<CustomNotification>,
    }

    impl TestClient {
        async fn connect(socket: &Path) -> Self {
            let stream = timeout(TIMEOUT, UnixStream::connect(socket))
                .await
                .expect("socket connect timed out")
                .expect("socket connect failed");
            let (read, write) = stream.into_split();
            let transport = AsyncRwTransport::<RoleClient, _, _>::new_client(read, write);
            let (notifications, receiver) = unbounded_channel();
            let service = timeout(TIMEOUT, RecordingClient { notifications }.serve(transport))
                .await
                .expect("handshake timed out")
                .expect("handshake failed");
            Self {
                service: Some(service),
                notifications: receiver,
            }
        }

        fn peer(&self) -> Peer<RoleClient> {
            self.service
                .as_ref()
                .expect("client is open")
                .peer()
                .clone()
        }

        async fn close(mut self) {
            let mut service = self.service.take().expect("client is open");
            timeout(TIMEOUT, service.close())
                .await
                .expect("client close timed out")
                .expect("client close failed");
        }
    }

    struct ServerFixture {
        socket: PathBuf,
        ct: CancellationToken,
        task: Option<AbortOnDropHandle<()>>,
    }

    impl ServerFixture {
        fn start(socket: &Path, workspace: &Path) -> Self {
            Self::start_with(socket, workspace, |_| {})
        }

        fn start_with(
            socket: &Path,
            workspace: &Path,
            register: impl FnOnce(&ToolRegistry),
        ) -> Self {
            let executor = Executor::load(workspace).expect("load executor");
            register(&executor.registry);
            let bound = bind_socket(socket).expect("bind executor");
            let ct = CancellationToken::new();
            let task = tokio::spawn(serve_bound(bound, executor, ct.clone()));
            Self {
                socket: socket.to_path_buf(),
                ct,
                task: Some(AbortOnDropHandle::new(task)),
            }
        }

        async fn shutdown(mut self) {
            self.ct.cancel();
            timeout(TIMEOUT, self.task.take().expect("server is running"))
                .await
                .expect("server shutdown timed out")
                .expect("server task failed");
            assert!(!self.socket.exists(), "socket was not removed");
        }
    }

    async fn call_tool(
        peer: &Peer<RoleClient>,
        name: &str,
        arguments: Value,
    ) -> Result<CallToolResult, ServiceError> {
        let Value::Object(arguments) = arguments else {
            panic!("test tool arguments must be an object");
        };
        let params = CallToolRequestParams::new(name.to_owned()).with_arguments(arguments);
        peer.call_tool(params).await
    }

    async fn custom(
        peer: &Peer<RoleClient>,
        method: &str,
        params: Option<Value>,
    ) -> Result<CustomResult, ServiceError> {
        match peer
            .send_request(rmcp::model::ClientRequest::CustomRequest(
                CustomRequest::new(method, params),
            ))
            .await?
        {
            rmcp::model::ServerResult::CustomResult(result) => Ok(result),
            _ => Err(ServiceError::UnexpectedResponse),
        }
    }

    fn tool_text(result: &CallToolResult) -> String {
        result
            .content
            .iter()
            .filter_map(ContentBlock::as_text)
            .map(|text| text.text.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn expect_rpc_error<T: Debug>(result: Result<T, ServiceError>, code: ErrorCode) -> ErrorData {
        let Err(ServiceError::McpError(error)) = result else {
            panic!("expected JSON-RPC error {code:?}");
        };
        assert_eq!(error.code, code);
        error
    }

    fn read_arguments(path: &Path) -> Value {
        json!({ "path": path, "offset": 1, "limit": 0 })
    }

    #[tokio::test]
    async fn handshake_catalog_resources_and_workspace_request() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let real_workspace = temp.path().join("real-workspace");
        fs::create_dir(&real_workspace).unwrap();
        let workspace_link = temp.path().join("workspace-link");
        std::os::unix::fs::symlink(&real_workspace, &workspace_link).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &workspace_link);
        let client = TestClient::connect(&socket).await;
        let peer = client.peer();

        let info = peer.peer_info().expect("server info after initialize");
        assert_eq!(
            info.protocol_version,
            ProtocolVersion::LATEST_WITH_INITIALIZE
        );
        assert!(info.capabilities.tools.is_some());
        assert!(info.capabilities.resources.is_some());

        let tools = peer.list_tools(None).await.unwrap().tools;
        let names = tools
            .iter()
            .map(|tool| tool.name.as_ref())
            .collect::<Vec<_>>();
        assert!(names.windows(2).all(|pair| pair[0] < pair[1]), "{names:?}");
        for name in EXECUTOR_BUILTINS {
            assert!(names.contains(name), "missing {name}: {names:?}");
        }
        assert!(!names.contains(&"batch"));
        assert!(!names.contains(&"task"));
        assert!(
            tools
                .iter()
                .all(|tool: &Tool| tool.input_schema["type"] == "object")
        );
        assert!(
            peer.list_resources(None)
                .await
                .unwrap()
                .resources
                .is_empty()
        );

        let result = custom(&peer, WORKSPACE_METHOD, Some(json!({})))
            .await
            .unwrap()
            .result_as::<WorkspaceResult>()
            .unwrap();
        assert_eq!(
            result.cwd,
            real_workspace.canonicalize().unwrap().to_string_lossy()
        );
        expect_rpc_error(
            custom(&peer, "maki.unknown", None).await,
            ErrorCode::METHOD_NOT_FOUND,
        );
        expect_rpc_error(
            custom(&peer, WORKSPACE_METHOD, Some(json!({"cwd": "/other"}))).await,
            ErrorCode::INVALID_PARAMS,
        );

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn read_success_and_tool_errors_stay_in_tool_results() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let file = workspace.join("note.txt");
        fs::write(&file, "alpha\nbeta\n").unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &workspace);
        let client = TestClient::connect(&socket).await;
        let peer = client.peer();

        let read = call_tool(&peer, "read", read_arguments(&file))
            .await
            .expect("read response");
        assert_eq!(read.is_error, Some(false));
        assert_eq!(tool_text(&read), "1: alpha\n2: beta");
        let uri = format!("file://{}", file.display());
        let resource = peer
            .read_resource(ReadResourceRequestParams::new(&uri))
            .await
            .expect("resource response");
        assert_eq!(
            resource.contents,
            vec![ResourceContents::text("alpha\nbeta\n", uri)]
        );
        expect_rpc_error(
            peer.read_resource(ReadResourceRequestParams::new(format!(
                "file://{}/etc/passwd",
                workspace.parent().unwrap().display()
            )))
            .await,
            ErrorCode::INVALID_PARAMS,
        );

        let invalid = call_tool(&peer, "read", json!({ "path": file, "offset": 1 }))
            .await
            .expect("invalid input is still a tool response");
        assert_eq!(invalid.is_error, Some(true));
        assert!(
            tool_text(&invalid).contains("limit"),
            "{}",
            tool_text(&invalid)
        );
        let missing = workspace.join("missing.txt");
        let failed = call_tool(&peer, "read", read_arguments(&missing))
            .await
            .expect("execution failure is still a tool response");
        assert_eq!(failed.is_error, Some(true));
        assert!(tool_text(&failed).contains("path not found"));
        expect_rpc_error(
            call_tool(&peer, "not-a-tool", json!({})).await,
            ErrorCode::METHOD_NOT_FOUND,
        );

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn direct_and_nested_images_and_instructions_cross_the_socket() {
        const FIRST_IMAGE: &str = "aGk=";
        const SECOND_IMAGE: &str = "aDI=";
        const INSTRUCTION_PATH: &str = "/executor/AGENTS.md";
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start_with(&socket, &workspace, |registry| {
            registry
                .register(
                    Arc::new(MediaTool),
                    ToolSource {
                        plugin: Arc::from("executor-media-test"),
                    },
                )
                .unwrap();
        });
        let client = TestClient::connect(&socket).await;
        let peer = client.peer();

        for nested in [false, true] {
            let result = call_tool(&peer, "media_probe", json!({"nested": nested}))
                .await
                .unwrap();
            assert_eq!(result.is_error, Some(false));
            assert_eq!(result.content.len(), 3);
            assert_eq!(
                result.content[0].as_text().map(|text| text.text.as_str()),
                Some(if nested { "nested: shot" } else { "shot" })
            );
            let first = result.content[1].as_image().unwrap();
            let second = result.content[2].as_image().unwrap();
            assert_eq!(
                (&*first.data, &*first.mime_type),
                (FIRST_IMAGE, "image/png")
            );
            assert_eq!(
                (&*second.data, &*second.mime_type),
                (SECOND_IMAGE, "image/jpeg")
            );
            let metadata = &result.meta.as_ref().unwrap().0;
            assert!(metadata[INSTRUCTIONS_META_KEY].is_array());
            assert_eq!(metadata[INSTRUCTIONS_META_KEY][0]["path"], INSTRUCTION_PATH);
            assert!(!tool_text(&result).contains("Instructions from:"));
        }

        let error = call_tool(&peer, "media_probe", json!({"error": true}))
            .await
            .unwrap();
        assert_eq!(error.is_error, Some(true));
        assert_eq!(error.content.len(), 1);
        assert_eq!(tool_text(&error), "media failed");
        assert!(error.meta.is_none());
        assert!(!tool_text(&error).contains(INSTRUCTION_PATH));

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn connections_share_stale_reads_and_file_locks() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let file = workspace.join("shared.txt");
        fs::write(&file, "original\n").unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &workspace);
        let first = TestClient::connect(&socket).await;
        let second = TestClient::connect(&socket).await;

        assert_eq!(
            call_tool(&first.peer(), "read", read_arguments(&file))
                .await
                .unwrap()
                .is_error,
            Some(false)
        );
        fs::write(&file, "changed\n").unwrap();
        fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(10))
            .unwrap();
        let stale = call_tool(
            &second.peer(),
            "edit",
            json!({
                "path": file,
                "old_string": "original",
                "new_string": "should-not-land"
            }),
        )
        .await
        .expect("stale edit returned a tool result");
        assert_eq!(stale.is_error, Some(true));
        assert!(tool_text(&stale).contains("file changed since last read"));
        assert_eq!(fs::read_to_string(&file).unwrap(), "changed\n");

        assert_eq!(
            call_tool(&second.peer(), "read", read_arguments(&file))
                .await
                .unwrap()
                .is_error,
            Some(false)
        );
        let first_peer = first.peer();
        let second_peer = second.peer();
        let left = call_tool(
            &first_peer,
            "edit",
            json!({"path": file, "old_string": "changed", "new_string": "left"}),
        );
        let right = call_tool(
            &second_peer,
            "edit",
            json!({"path": file, "old_string": "changed", "new_string": "right"}),
        );
        let (left, right) = tokio::join!(left, right);
        let results = [left.unwrap(), right.unwrap()];
        assert_eq!(
            results
                .iter()
                .filter(|result| result.is_error == Some(false))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| result.is_error == Some(true))
                .count(),
            1
        );
        assert!(matches!(
            fs::read_to_string(&file).unwrap().as_str(),
            "left\n" | "right\n"
        ));

        first.close().await;
        second.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn tool_output_notification_has_explicit_id_and_accumulated_text() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start_with(&socket, &workspace, |registry| {
            registry
                .register(
                    Arc::new(OutputTool),
                    ToolSource {
                        plugin: Arc::from("executor-output-test"),
                    },
                )
                .unwrap();
        });
        let mut client = TestClient::connect(&socket).await;
        let peer = client.peer();
        let call = call_tool(&peer, "output_probe", json!({}));
        let notifications = timeout(TIMEOUT, async {
            for expected in ["stream-", "stream-ready"] {
                loop {
                    let notification = client
                        .notifications
                        .recv()
                        .await
                        .expect("notification stream");
                    if notification.method != TOOL_OUTPUT_NOTIFICATION_METHOD {
                        continue;
                    }
                    let params = notification
                        .params_as::<ToolOutputParams>()
                        .unwrap()
                        .expect("notification params");
                    assert_eq!(params.id, "probe-output");
                    assert_eq!(params.content, expected);
                    break;
                }
            }
        });
        let (result, notifications) = tokio::join!(call, notifications);
        notifications.expect("tool output notifications timed out");
        assert_eq!(result.unwrap().is_error, Some(false));

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn stale_socket_replacement_preserves_existing_parent_modes() {
        let temp = TempDir::new().unwrap();
        let existing = temp.path().join("existing");
        fs::create_dir(&existing).unwrap();
        fs::set_permissions(&existing, fs::Permissions::from_mode(0o750)).unwrap();
        let private = existing.join("private");
        let nested = private.join("nested");
        let socket = nested.join("executor.sock");
        create_parent(&nested).unwrap();
        let stale = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        drop(stale);

        let bound = bind_socket(&socket).unwrap();
        assert!(socket.exists());
        assert_eq!(
            fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
            0o660
        );
        assert_eq!(
            fs::metadata(&private).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&nested).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&existing).unwrap().permissions().mode() & 0o777,
            0o750
        );
        drop(bound);
        assert!(!socket.exists());
    }

    #[test]
    fn regular_files_and_symlinks_are_never_replaced_as_stale_sockets() {
        let temp = TempDir::new().unwrap();
        let file = temp.path().join("keep.txt");
        fs::write(&file, "keep").unwrap();
        assert!(bind_socket(&file).is_err());
        assert_eq!(fs::read_to_string(&file).unwrap(), "keep");

        let link = temp.path().join("executor.sock");
        std::os::unix::fs::symlink(&file, &link).unwrap();
        assert!(bind_socket(&link).is_err());
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read_to_string(&file).unwrap(), "keep");
    }

    #[tokio::test]
    async fn cancellation_joins_an_uninitialized_connection_and_removes_socket() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &workspace);
        let _uninitialized = UnixStream::connect(&socket).await.unwrap();
        tokio::task::yield_now().await;
        server.shutdown().await;
    }
}
