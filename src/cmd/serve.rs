use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{ErrorKind, Read};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use base64::Engine;
use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use maki_agent::agent::tool_dispatch;
use maki_agent::mcp::config::{McpConfig, RawServerConfig, RawStdioFields, RawTransport};
use maki_agent::mcp::executor::{
    CALL_EVENTS_META_KEY, CALL_META_KEY, CALL_ROUTE_META_KEY, CallMetadata, EXECUTOR_PUSH_META_KEY,
    INSTRUCTIONS_META_KEY, TOOL_OUTPUT_NOTIFICATION_METHOD, TOOL_PROGRESS_NOTIFICATION_METHOD,
    ToolEventCount, ToolOutputParams, ToolProgressParams, UPDATE_DOWNSTREAM_METHOD,
    WORKSPACE_METHOD, WorkspaceResult, result_meta,
};
#[cfg(test)]
use maki_agent::mcp::push::{DenyRule, PluginPush};
use maki_agent::mcp::push::{ExecutorPush, StdioServerPush};
use maki_agent::mcp::{self, EXECUTOR_MAX_LINE_BYTES, McpHandle, McpSession};
use maki_agent::permissions::PermissionManager;
#[cfg(test)]
use maki_agent::tools::ToolOutputMode;
use maki_agent::tools::schema::sanitize_tool_input_schema;
use maki_agent::tools::{
    CallOrigin, DescriptionContext, FileAccess, ToolAudience, ToolContext, ToolFilter, ToolRegistry,
};
use maki_agent::{
    AgentEvent, AgentMode, CancelToken, CancelTrigger, Envelope, EventSender, FileIndex,
    ToolDoneEvent, file_index,
};
use maki_config::{
    Effect, PermissionRule, PermissionsConfig, PluginsConfig, ProjectConfig, ToolKey, project,
};
use maki_lua::{PluginHost, check_plugin_sources};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, CustomNotification,
    CustomRequest, CustomResult, ErrorCode, ErrorData, InitializeRequestParams, InitializeResult,
    ListResourcesResult, ListToolsResult, PaginatedRequestParams, ProtocolVersion,
    ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
    ResourceContents, ServerCapabilities, ServerConfig, ServerNotification,
};
use rmcp::service::{RequestContext, ServerInitializeError, serve_server_with_ct};
use rmcp::transport::async_rw::AsyncRwTransport;
use rmcp::{RoleServer, ServerHandler};
use serde_json::{Value, json};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::RwLock;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info, warn};

use crate::executor_log::{BrainTargets, forward_flashes, start_log_dispatcher};
use crate::setup;
use url::Url;

const SOCKET_MODE: u32 = 0o660;
const DIRECTORY_MODE: u32 = 0o700;
const CANCELLED: &str = "cancelled";
const EXECUTOR_NOT_INITIALIZED: &str =
    "executor is not initialized: initialize with _meta.maki.executor first";
const RESOURCE_WALK_TIMEOUT: Duration = Duration::from_secs(5);
const REMOTE_PLAN_PATH: &str = "/dev/null/maki-plan.md";

static EXECUTOR_PROTOCOL_VERSIONS: [ProtocolVersion; 1] = [ProtocolVersion::LATEST_WITH_INITIALIZE];

struct Generation {
    registry: Arc<ToolRegistry>,
    host: PluginHost,
    permissions: PermissionsConfig,
    trusted: bool,
    cancel: CancelToken,
    cancel_trigger: CancelTrigger,
    _flashes: AbortOnDropHandle<()>,
    /// Downstream stdio MCP servers spawned by the executor. Behind an RwLock
    /// so dynamic updates (maki/update_downstream) can hot-swap without
    /// rebuilding the entire generation.
    downstream_mcp: tokio::sync::RwLock<Option<McpHandle>>,
}

/// Builds an McpConfig for the executor's downstream stdio servers from the
/// pushed server definitions. Environment values are already expanded by the
/// brain. The downstream manager runs in non-split mode (split_mode=false)
/// since it is not itself a brain.
fn build_downstream_config(servers: &[StdioServerPush]) -> McpConfig {
    let mcp = servers
        .iter()
        .map(|server| {
            let raw = RawServerConfig {
                enabled: server.enabled,
                timeout: server.timeout_ms,
                startup_timeout: server.startup_timeout_ms,
                always_load: server.always_load,
                transport: RawTransport::Stdio(RawStdioFields {
                    command: server.command.clone(),
                    environment: server
                        .environment
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                }),
            };
            (server.name.clone(), raw)
        })
        .collect();
    McpConfig {
        mcp,
        ..Default::default()
    }
}

struct Executor {
    workspace: PathBuf,
    current: RwLock<Option<Arc<Generation>>>,
    file_access: Arc<FileAccess>,
    next_call: AtomicU64,
    targets: Arc<BrainTargets>,
}

impl Executor {
    #[cfg(test)]
    fn load(workspace: &Path) -> Result<Arc<Self>> {
        Self::load_with_targets(workspace, BrainTargets::disconnected())
    }

    fn load_with_targets(workspace: &Path, targets: Arc<BrainTargets>) -> Result<Arc<Self>> {
        let workspace = workspace
            .canonicalize()
            .with_context(|| format!("canonicalize workspace {}", workspace.display()))?;
        Ok(Arc::new(Self {
            workspace,
            current: RwLock::new(None),
            file_access: FileAccess::fresh(),
            next_call: AtomicU64::new(1),
            targets,
        }))
    }

    #[cfg(test)]
    async fn reload(&self, push: ExecutorPush) -> Result<(), String> {
        self.reload_with_cancel(push, CancellationToken::new())
            .await
    }

    async fn reload_with_cancel(
        &self,
        push: ExecutorPush,
        cancel: CancellationToken,
    ) -> Result<(), String> {
        push.validate().map_err(|error| error.to_string())?;
        // A write lock both serializes reloads and stops a new list/call from
        // adopting the cancelled generation while its replacement is built.
        let mut current = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(CANCELLED.into()),
            current = self.current.write() => current,
        };
        let old = current.take();
        if let Some(old) = &old {
            old.cancel_trigger.handle().fire();
            // Shut down the old generation's downstream MCP servers.
            let downstream = old.downstream_mcp.write().await.take();
            if let Some(handle) = downstream {
                handle.shutdown().await;
            }
        }
        drop(old);

        let generation = self.build(push, &cancel).await?;
        if cancel.is_cancelled() {
            return Err(CANCELLED.into());
        }
        *current = Some(Arc::new(generation));
        Ok(())
    }

    async fn build(
        &self,
        push: ExecutorPush,
        cancel: &CancellationToken,
    ) -> Result<Generation, String> {
        if cancel.is_cancelled() {
            return Err(CANCELLED.into());
        }
        // Fresh registry plus a fresh host is deliberate: shared brains see one
        // generation, and no old Lua tool can outlive its registry by accident.
        check_plugin_sources(&push).map_err(|error| format!("invalid pushed Lua: {error}"))?;
        let registry = Arc::new(ToolRegistry::new());
        let mut host = PluginHost::executor(Arc::clone(&registry))
            .map_err(|error| format!("initialize executor Lua host: {error}"))?;
        let flashes = AbortOnDropHandle::new(tokio::spawn(forward_flashes(
            host.take_ui_action_rx()
                .expect("executor UI actions are taken once per generation"),
            Arc::clone(&self.targets),
        )));
        let options: HashMap<_, _> = push
            .options
            .iter()
            .map(|(name, options)| (name.clone(), options.clone()))
            .collect();
        host.load_builtins(&PluginsConfig {
            enabled: true,
            names: push.builtins.clone(),
            packages: Vec::new(),
            opts: options,
        })
        .map_err(|error| format!("load executor builtins: {error}"))?;
        for plugin in &push.plugins {
            host.load_pushed_plugin(
                plugin,
                push.options.get(&plugin.name).cloned().unwrap_or_default(),
                &push.lua_modules,
            )
            .map_err(|error| format!("load pushed plugin {}: {error}", plugin.name))?;
        }

        let deny = push
            .deny
            .iter()
            .map(|rule| {
                Ok(PermissionRule {
                    tool: ToolKey::parse(&rule.tool)
                        .map_err(|error| format!("invalid deny tool {:?}: {error}", rule.tool))?,
                    scope: rule.scope.clone(),
                    effect: Effect::Deny,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let permissions = PermissionsConfig {
            yolo: true,
            rules: deny,
            ..Default::default()
        };
        let (cancel_trigger, generation_cancel) = CancelToken::new();

        // Start downstream stdio MCP servers if any were pushed. Await
        // readiness so the initialize response only returns once downstream
        // tools are listed — otherwise the brain's first list_tools races
        // the async connect and sees an empty tool set.
        let downstream_mcp = if push.mcp_servers.is_empty() {
            None
        } else {
            let config = build_downstream_config(&push.mcp_servers);
            let handle = mcp::start_with_config(config, false);
            if let Some(h) = &handle {
                h.ready().await;
            }
            handle
        };

        Ok(Generation {
            registry,
            host,
            permissions,
            trusted: push.trusted,
            cancel: generation_cancel,
            cancel_trigger,
            _flashes: flashes,
            downstream_mcp: tokio::sync::RwLock::new(downstream_mcp),
        })
    }

    async fn current(&self) -> Option<Arc<Generation>> {
        self.current.read().await.clone()
    }

    async fn context(
        &self,
        generation: &Generation,
        events: &EventSender,
        cancel: CancelToken,
        metadata: CallMetadata,
        tool_use_id: String,
    ) -> Result<ToolContext, ErrorData> {
        let permission_project = if generation.trusted {
            project::resolve_noninteractive(&self.workspace, project::TrustMode::Session)
                .project_config
        } else {
            ProjectConfig::discover(&self.workspace)
        };
        let mode = if metadata.planning {
            AgentMode::Plan(PathBuf::from(REMOTE_PLAN_PATH))
        } else {
            AgentMode::Build
        };
        let mut context = maki_agent::tools::interpreter_ctx(
            &mode,
            events,
            cancel,
            Arc::new(PermissionManager::new(
                generation.permissions.clone(),
                self.workspace.clone(),
                permission_project,
                generation.host.plugin_rules(),
            )),
            Arc::clone(&self.file_access),
            None,
            Arc::clone(&generation.registry),
        );
        // Wire downstream MCP tools into dispatch.
        let downstream = generation.downstream_mcp.read().await;
        if let Some(handle) = downstream.as_ref() {
            context.mcp = Some(McpSession::new(handle.clone(), &[]));
        }
        drop(downstream);
        context.attach_instructions = false;
        context.output_mode = metadata.output_mode;
        // The session's cwd is the executor workspace, so a relative path in
        // any call resolves against it, not the executor's process cwd.
        context.cwd_override = Some(
            self.workspace
                .canonicalize()
                .unwrap_or_else(|_| self.workspace.clone())
                .to_string_lossy()
                .into_owned(),
        );
        context.tool_use_id = Some(tool_use_id);
        context.session_id = metadata
            .session_id
            .map(|raw| {
                raw.parse().map_err(|_| {
                    ErrorData::invalid_params(format!("invalid session_id {raw:?}"), None)
                })
            })
            .transpose()?;
        context.task_id = metadata.task_id.map(Arc::from);
        Ok(context)
    }

    async fn shutdown(&self) {
        let old = self.current.write().await.take();
        if let Some(old) = old {
            old.cancel_trigger.handle().fire();
            let downstream = old.downstream_mcp.write().await.take();
            if let Some(handle) = downstream {
                handle.shutdown().await;
            }
        }
    }
}

async fn forward_event(
    peer: &rmcp::service::Peer<RoleServer>,
    outer_id: &str,
    route: &str,
    sequence: u64,
    event: AgentEvent,
) -> Option<bool> {
    // An event's own id can belong to any nested tool. Only this request's
    // server-side id and the client's explicit route may cross the connection.
    let (method, params) = match event {
        AgentEvent::ToolOutput { content, .. } => (
            TOOL_OUTPUT_NOTIFICATION_METHOD,
            json!(ToolOutputParams {
                id: outer_id.to_owned(),
                route: route.to_owned(),
                sequence,
                content,
            }),
        ),
        AgentEvent::ToolProgress { payload, .. } => (
            TOOL_PROGRESS_NOTIFICATION_METHOD,
            json!(ToolProgressParams {
                id: outer_id.to_owned(),
                route: route.to_owned(),
                sequence,
                payload,
            }),
        ),
        _ => return None,
    };
    Some(
        peer.send_notification(ServerNotification::CustomNotification(
            CustomNotification::new(method, Some(params)),
        ))
        .await
        .is_ok(),
    )
}

#[derive(Clone)]
struct ExecutorHandler {
    executor: Arc<Executor>,
    pushed: Arc<AtomicBool>,
}

impl ExecutorHandler {
    async fn execute(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let Some(generation) = self.executor.current().await else {
            return Err(ErrorData::invalid_request(EXECUTOR_NOT_INITIALIZED, None));
        };
        let name = request.name.into_owned();
        let metadata = CallMetadata::from_meta(&context.meta)
            .map_err(|error| {
                ErrorData::invalid_params(format!("invalid _meta.{CALL_META_KEY}: {error}"), None)
            })?
            .ok_or_else(|| {
                ErrorData::invalid_params(
                    format!("executor tools/call needs _meta.{CALL_META_KEY}"),
                    None,
                )
            })?;
        let notification_route = match context.meta.0.0.get(CALL_ROUTE_META_KEY) {
            None => None,
            Some(Value::String(route)) => Some(route.clone()),
            Some(_) => {
                return Err(ErrorData::invalid_params(
                    format!("_meta.{CALL_ROUTE_META_KEY} must be a string"),
                    None,
                ));
            }
        };
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        let mut known = name != mcp::TOOL_SEARCH_TOOL_NAME && generation.registry.has(&name);
        if !known {
            let downstream = generation.downstream_mcp.read().await;
            if let Some(handle) = downstream.as_ref() {
                known = handle.resolve(&name).is_some();
            }
        }
        if !known {
            return Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                format!("unknown tool: {name}"),
                None,
            ));
        }

        let run_id = self.executor.next_call.fetch_add(1, Ordering::Relaxed);
        let id = format!("executor-{run_id}");
        let notification_route = notification_route.unwrap_or_else(|| id.clone());
        let (trigger, cancel) = generation.cancel.child();
        let handle = trigger.handle();
        let request_ct = context.ct.clone();
        let watcher = AbortOnDropHandle::new(tokio::spawn(async move {
            request_ct.cancelled().await;
            handle.fire();
        }));
        if context.ct.is_cancelled() || generation.cancel.is_cancelled() {
            trigger.handle().fire();
            stop_task(watcher).await;
            return Ok(CallToolResult::error(vec![ContentBlock::text(CANCELLED)]).into());
        }

        let (event_tx_raw, mut event_rx) = tokio::sync::mpsc::unbounded_channel::<Envelope>();
        let event_tx = EventSender::new(event_tx_raw, run_id);
        let peer = context.peer.clone();
        let ctx = self
            .executor
            .context(&generation, &event_tx, cancel, metadata, id.clone())
            .await?;
        let mut dispatch = Box::pin(tool_dispatch::run(
            id.clone(),
            &name,
            &arguments,
            &ctx,
            CallOrigin::Model,
        ));
        let mut receiving = true;
        let mut notification_count = 0;
        let done = loop {
            tokio::select! {
                done = &mut dispatch => {
                    while let Ok(envelope) = event_rx.try_recv() {
                        if let Some(sent) = forward_event(
                            &peer,
                            &id,
                            &notification_route,
                            notification_count,
                            envelope.event,
                        )
                        .await
                        {
                            notification_count += 1;
                            if !sent {
                                break;
                            }
                        }
                    }
                    break done;
                }
                envelope = event_rx.recv(), if receiving => match envelope {
                    Some(envelope) => {
                        if let Some(sent) = forward_event(
                            &peer,
                            &id,
                            &notification_route,
                            notification_count,
                            envelope.event,
                        )
                        .await
                        {
                            notification_count += 1;
                            receiving = sent;
                        }
                    }
                    None => receiving = false,
                }
            }
        };
        // Senders may outlive the call. The pending queue is drained above;
        // dropping the receiver explicitly ends that drain before the reply.
        drop(event_rx);
        drop(dispatch);
        let instructions = ctx.call_instructions.take();
        drop(ctx);
        drop(event_tx);
        drop(trigger);
        stop_task(watcher).await;
        Ok(CallToolResponse::Complete(done_result(
            done,
            instructions,
            notification_count,
        )))
    }

    async fn read_callback(
        &self,
        generation: &Generation,
        uri: &str,
        request_ct: CancellationToken,
    ) -> Result<Option<String>, String> {
        let (trigger, cancel) = generation.cancel.child();
        let handle = trigger.handle();
        let already_cancelled = request_ct.is_cancelled() || generation.cancel.is_cancelled();
        let watcher = AbortOnDropHandle::new(tokio::spawn(async move {
            request_ct.cancelled().await;
            handle.fire();
        }));
        if already_cancelled {
            trigger.handle().fire();
        }
        let result = generation.host.read_registered_resource(uri, cancel).await;
        stop_task(watcher).await;
        drop(trigger);
        result
    }
}

impl ServerHandler for ExecutorHandler {
    #[allow(deprecated)]
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .enable_logging()
                .build(),
        )
        .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&EXECUTOR_PROTOCOL_VERSIONS)
    }

    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, ErrorData> {
        let pushed = context.meta.0.0.contains_key(EXECUTOR_PUSH_META_KEY);
        if let Some(raw) = context.meta.0.0.get(EXECUTOR_PUSH_META_KEY).cloned() {
            let push: ExecutorPush = serde_json::from_value(raw).map_err(|error| {
                ErrorData::invalid_params(
                    format!("invalid _meta.{EXECUTOR_PUSH_META_KEY}: {error}"),
                    None,
                )
            })?;
            self.executor
                .reload_with_cancel(push, context.ct.clone())
                .await
                .map_err(|error| {
                    ErrorData::internal_error(
                        format!("executor initialization failed: {error}"),
                        None,
                    )
                })?;
        }
        context.peer.set_peer_info(request.clone());
        let result = self.negotiate_initialize(&request);
        if pushed && result.is_ok() {
            self.pushed.store(true, Ordering::Release);
        }
        result
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let Some(generation) = self.executor.current().await else {
            return Ok(ListToolsResult::with_all_items(Vec::new()));
        };
        let description = DescriptionContext {
            filter: &ToolFilter::All,
            audience: ToolAudience::MAIN,
            workflow: false,
            mcp: false,
        };
        let vars = maki_agent::template::env_vars(Some(&self.executor.workspace.to_string_lossy()));
        let registry = generation.registry.iter();
        let mut tools = Vec::new();
        for entry in registry
            .iter()
            .filter(|entry| entry.tool.audience().intersects(ToolAudience::MODEL))
            .filter(|entry| entry.name() != mcp::TOOL_SEARCH_TOOL_NAME)
            .filter(|entry| description.filter.matches(entry.name()))
        {
            let Some(schema) = entry.tool.offered_schema(false) else {
                continue;
            };
            let Value::Object(schema) = sanitize_tool_input_schema(schema) else {
                unreachable!("sanitized tool schemas are objects");
            };
            let text = match entry.tool.describe(&description) {
                Some(describe) => describe
                    .await
                    .unwrap_or_else(|| entry.tool.description(&description).into_owned()),
                None => entry.tool.description(&description).into_owned(),
            };
            let mut tool = rmcp::model::Tool::new(
                entry.name().to_owned(),
                vars.apply(&text).into_owned(),
                schema,
            );
            tool.meta = Some(
                maki_agent::mcp::executor::ExecutorToolPolicy {
                    audiences: entry.tool.audience().bits(),
                    always_load: true,
                    deferrable: false,
                }
                .into_meta()
                .expect("a bitflag audience always serializes"),
            );
            tools.push(tool);
        }

        // Include downstream stdio MCP server tools.
        let downstream = generation.downstream_mcp.read().await;
        if let Some(handle) = downstream.as_ref() {
            for published in handle.published_tools() {
                if published.wire_name.is_empty()
                    || published.wire_name == mcp::TOOL_SEARCH_TOOL_NAME
                {
                    continue;
                }
                let Value::Object(schema_map) = published.input_schema else {
                    continue;
                };
                let mut tool = rmcp::model::Tool::new(
                    published.wire_name,
                    published.description,
                    Arc::new(schema_map),
                );
                tool.meta = Some(
                    maki_agent::mcp::executor::ExecutorToolPolicy {
                        audiences: published.audience_bits,
                        always_load: published.always_load,
                        deferrable: published.deferrable,
                    }
                    .into_meta()
                    .expect("a bitflag audience always serializes"),
                );
                tools.push(tool);
            }
        }
        drop(downstream);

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
        let Some(generation) = self.executor.current().await else {
            return Ok(ListResourcesResult::with_all_items(Vec::new()));
        };
        let mut resources = workspace_resources(&self.executor.workspace).await?;
        for uri in generation
            .host
            .registered_resources()
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?
        {
            resources.insert(uri.clone(), Resource::new(uri.clone(), uri));
        }
        Ok(ListResourcesResult::with_all_items(
            resources.into_values().collect(),
        ))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let Some(generation) = self.executor.current().await else {
            return Err(ErrorData::resource_not_found(
                format!("resource not found: {}", request.uri),
                None,
            ));
        };
        let uri = request.uri;
        let parsed = Url::parse(&uri).map_err(|error| {
            ErrorData::invalid_params(format!("invalid resource URI: {error}"), None)
        })?;
        if parsed.scheme() != "file" {
            let read = self
                .read_callback(&generation, &uri, context.ct.clone())
                .await
                .map_err(|error| ErrorData::internal_error(error, None))?
                .ok_or_else(|| {
                    ErrorData::resource_not_found(format!("no resource registered for {uri}"), None)
                })?;
            return Ok(ReadResourceResponse::Complete(ReadResourceResult::new(
                vec![plain_text(read, uri)],
            )));
        }
        let path = parsed.to_file_path().map_err(|_| {
            ErrorData::invalid_params("file resource must be an absolute local path", None)
        })?;
        let canonical = path.canonicalize().map_err(|error| {
            let message = format!("cannot read resource {}: {error}", path.display());
            if error.kind() == ErrorKind::NotFound {
                ErrorData::resource_not_found(message, None)
            } else {
                ErrorData::invalid_params(message, None)
            }
        })?;
        if !canonical.starts_with(&self.executor.workspace) {
            return Err(ErrorData::invalid_params(
                "resource is outside the workspace",
                None,
            ));
        }
        if generation
            .host
            .registered_resources()
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?
            .contains(&uri)
        {
            let read = self
                .read_callback(&generation, &uri, context.ct.clone())
                .await
                .map_err(|error| ErrorData::invalid_params(error, None))?
                .expect("a listed file resource remains in its generation");
            return Ok(ReadResourceResponse::Complete(ReadResourceResult::new(
                vec![plain_text(read, uri)],
            )));
        }
        let bytes = read_resource_bytes(&canonical)?;
        let contents = match String::from_utf8(bytes) {
            Ok(text) => plain_text(text, uri),
            Err(error) => ResourceContents::blob(
                base64::engine::general_purpose::STANDARD.encode(error.into_bytes()),
                uri,
            ),
        };
        Ok(ReadResourceResponse::Complete(ReadResourceResult::new(
            vec![contents],
        )))
    }

    async fn on_custom_request(
        &self,
        request: CustomRequest,
        context: RequestContext<RoleServer>,
    ) -> Result<CustomResult, ErrorData> {
        match request.method.as_str() {
            WORKSPACE_METHOD => {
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
            UPDATE_DOWNSTREAM_METHOD => {
                let Some(generation) = self.executor.current().await else {
                    return Err(ErrorData::invalid_request(EXECUTOR_NOT_INITIALIZED, None));
                };
                let params: maki_agent::mcp::executor::UpdateDownstreamParams =
                    serde_json::from_value(request.params.unwrap_or(Value::Null)).map_err(
                        |error| {
                            ErrorData::invalid_params(
                                format!("invalid maki.update_downstream params: {error}"),
                                None,
                            )
                        },
                    )?;

                // Hot-swap the downstream manager. start_with_config returns
                // before servers connect; the caller refreshes on the
                // tools/list_changed notification sent below.
                let mut downstream = generation.downstream_mcp.write().await;
                let old = downstream.take();
                if let Some(handle) = old {
                    handle.shutdown().await;
                }
                let new_handle = if !params.servers.is_empty() {
                    let config = build_downstream_config(&params.servers);
                    let handle = mcp::start_with_config(config, false);
                    *downstream = handle.clone();
                    handle
                } else {
                    None
                };
                drop(downstream);

                if let Some(handle) = new_handle {
                    handle.ready().await;
                }
                let _ = context.peer.notify_tool_list_changed().await;

                Ok(CustomResult::new(json!({ "ok": true })))
            }
            _ => Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                request.method,
                None,
            )),
        }
    }
}

fn read_resource_bytes(path: &Path) -> Result<Vec<u8>, ErrorData> {
    let file = fs::File::open(path).map_err(|error| {
        ErrorData::resource_not_found(
            format!("cannot read resource {}: {error}", path.display()),
            None,
        )
    })?;
    let mut bytes = Vec::new();
    file.take(EXECUTOR_MAX_LINE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| {
            ErrorData::resource_not_found(
                format!("cannot read resource {}: {error}", path.display()),
                None,
            )
        })?;
    if bytes.len() > EXECUTOR_MAX_LINE_BYTES {
        return Err(ErrorData::invalid_params(
            format!(
                "resource {} exceeds the 64 MiB executor payload limit",
                path.display()
            ),
            None,
        ));
    }
    Ok(bytes)
}

fn plain_text(text: String, uri: String) -> ResourceContents {
    let mut contents = ResourceContents::text(text, uri);
    if let ResourceContents::TextResourceContents { mime_type, .. } = &mut contents {
        *mime_type = None;
    }
    contents
}

async fn workspace_resources(workspace: &Path) -> Result<BTreeMap<String, Resource>, ErrorData> {
    workspace_resources_from(file_index(workspace), workspace, |_| {}).await
}

async fn workspace_resources_from(
    index: FileIndex,
    workspace: &Path,
    after_rescan: impl FnOnce(&FileIndex),
) -> Result<BTreeMap<String, Resource>, ErrorData> {
    let reader = index.clone().reader();
    let previous_generation = reader.corpus().generation();
    index.rescan();
    after_rescan(&index);
    let deadline = Instant::now() + RESOURCE_WALK_TIMEOUT;
    loop {
        reader.scanning();
        let corpus = reader.corpus();
        if corpus.complete && corpus.generation() != previous_generation {
            let mut resources = BTreeMap::new();
            for relative in corpus.iter() {
                let path = workspace.join(relative);
                let Ok(canonical) = path.canonicalize() else {
                    continue;
                };
                if !canonical.starts_with(workspace) || !canonical.is_file() {
                    continue;
                }
                let Ok(url) = Url::from_file_path(&canonical) else {
                    continue;
                };
                let uri = url.to_string();
                resources.insert(uri.clone(), Resource::new(uri, relative.to_owned()));
            }
            return Ok(resources);
        }
        if Instant::now() >= deadline {
            return Err(ErrorData::internal_error(
                "workspace index did not finish in time",
                None,
            ));
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn done_result(
    done: ToolDoneEvent,
    instructions: Vec<maki_agent::InstructionBlock>,
    notification_count: u64,
) -> CallToolResult {
    let text = if done.is_error {
        done.output.as_display_text()
    } else {
        done.output.as_text()
    };
    let mut content = vec![ContentBlock::text(text)];
    if !done.is_error {
        content.extend(
            done.image_sources().map(|source| {
                ContentBlock::image(source.data.to_string(), source.media_type.mime())
            }),
        );
    }
    let mut result = if done.is_error {
        CallToolResult::error(content)
    } else {
        CallToolResult::success(content)
    };
    let mut meta = result_meta(
        CALL_EVENTS_META_KEY,
        ToolEventCount {
            count: notification_count,
        },
    )
    .expect("notification metadata serializes");
    if !done.is_error && !instructions.is_empty() {
        meta.0.extend(
            result_meta(INSTRUCTIONS_META_KEY, instructions)
                .expect("instruction metadata serializes")
                .0,
        );
    }
    result.meta = Some(meta);
    result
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
    let targets = Arc::clone(&executor.targets);
    let pushed = Arc::new(AtomicBool::new(false));
    let handler = ExecutorHandler {
        executor,
        pushed: Arc::clone(&pushed),
    };
    match serve_server_with_ct(handler, transport, ct).await {
        Ok(service) => {
            let lease = pushed
                .load(Ordering::Acquire)
                .then(|| targets.acquire(service.peer().clone(), service.cancellation_token()));
            if let Err(error) = service.waiting().await {
                warn!(%error, "executor connection task failed");
            }
            drop(lease);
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
    let (logs, targets, log_worker) = start_log_dispatcher();
    setup::init_remote_logging(logs)?;
    let socket = std::path::absolute(socket).context("resolve executor socket")?;
    let workspace = prepare_workspace(workspace)?;
    let executor = Executor::load_with_targets(&workspace, targets)?;
    let bound = bind_socket(&socket)?;
    let ct = CancellationToken::new();
    let signal_ct = ct.clone();
    let signal = AbortOnDropHandle::new(tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => signal_ct.cancel(),
            Err(error) => warn!(%error, "cannot watch Ctrl-C"),
        }
    }));
    serve_bound(bound, Arc::clone(&executor), ct).await;
    executor.shutdown().await;
    stop_task(signal).await;
    log_worker.stop().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;
    use std::os::fd::AsRawFd;
    use std::sync::Mutex;
    use std::time::{Duration, SystemTime};

    use maki_agent::mcp::transport::{
        LogSubscription, McpTransport, RoutedToolCall, ToolNotification,
    };
    use maki_agent::tools::{
        ExecFuture, HeaderFuture, HeaderResult, ParseError, ToolExecResult, ToolInvocation,
        ToolSource, VIEW_IMAGE_TOOL_NAME,
    };
    use maki_agent::{ImageMediaType, ImageSource, InstructionBlock, TextOutput, ToolOutput};
    use maki_lua::{HostRole, Interaction};
    use maki_providers::test_support::isolated_home;
    #[allow(deprecated)]
    use rmcp::model::LoggingMessageNotificationParam;
    use rmcp::model::{
        ClientCapabilities, ClientConfig, ClientRequest, Implementation, ReadResourceRequest,
        ReadResourceRequestParams, Tool,
    };
    use rmcp::service::{
        NotificationContext, Peer, PeerRequestOptions, RunningService, ServiceError,
    };
    use rmcp::{ClientHandler, RoleClient, ServiceExt};
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
    use tokio::time::timeout;

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(5);
    const EXECUTOR_BUILTINS: &[&str] = &[
        "bash",
        "code_execution",
        "edit",
        "glob",
        "grep",
        "index",
        "list",
        "read",
        "write",
    ];
    static EXECUTOR_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct BlockingTool {
        started: Arc<tokio::sync::Notify>,
    }
    struct BlockingInvocation {
        started: Arc<tokio::sync::Notify>,
    }

    impl maki_agent::tools::Tool for BlockingTool {
        fn name(&self) -> &str {
            "blocking_probe"
        }
        fn description(&self, _: &DescriptionContext) -> Cow<'_, str> {
            "Wait for generation cancellation".into()
        }
        fn schema(&self) -> Value {
            json!({"type": "object", "properties": {}})
        }
        fn parse(&self, _: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(BlockingInvocation {
                started: Arc::clone(&self.started),
            }))
        }
    }

    impl ToolInvocation for BlockingInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("blocking probe".into()))
        }

        fn execute<'a>(self: Box<Self>, context: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                self.started.notify_one();
                context.cancel.cancelled().await;
                ToolExecResult::from(Err::<ToolOutput, _>(CANCELLED.into()))
            })
        }
    }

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
                context
                    .event_tx
                    .send(AgentEvent::ToolProgress {
                        id: "probe-output".into(),
                        payload: json!({"step": 2}),
                    })
                    .expect("progress receiver is active");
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
        flashes: UnboundedSender<Value>,
        push: Option<Value>,
    }

    impl ClientHandler for RecordingClient {
        fn get_info(&self) -> ClientConfig {
            let mut config = ClientConfig::new(
                ClientCapabilities::default(),
                Implementation::new("maki-executor-test", env!("CARGO_PKG_VERSION")),
            )
            .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE);
            if let Some(push) = &self.push {
                config.meta = Some(rmcp::model::RequestMetaObject::from(
                    serde_json::Map::from_iter([(EXECUTOR_PUSH_META_KEY.into(), push.clone())]),
                ));
            }
            config
        }

        async fn on_custom_notification(
            &self,
            notification: CustomNotification,
            _context: NotificationContext<RoleClient>,
        ) {
            let _ = self.notifications.send(notification);
        }

        #[allow(deprecated)]
        async fn on_logging_message(
            &self,
            params: LoggingMessageNotificationParam,
            _context: NotificationContext<RoleClient>,
        ) {
            let _ = self.flashes.send(params.data);
        }
    }

    struct TestClient {
        service: Option<RunningService<RoleClient, RecordingClient>>,
        notifications: UnboundedReceiver<CustomNotification>,
        flashes: UnboundedReceiver<Value>,
    }

    impl TestClient {
        async fn connect(socket: &Path) -> Self {
            Self::connect_with_push(socket, None).await
        }

        async fn connect_with_push(socket: &Path, push: Option<ExecutorPush>) -> Self {
            Self::try_connect_with_push(socket, push)
                .await
                .unwrap_or_else(|error| panic!("executor handshake failed: {error}"))
        }

        async fn try_connect_with_push(
            socket: &Path,
            push: Option<ExecutorPush>,
        ) -> Result<Self, String> {
            Self::try_connect_with_push_value(
                socket,
                push.map(|push| serde_json::to_value(push).unwrap()),
            )
            .await
        }

        async fn try_connect_with_push_value(
            socket: &Path,
            push: Option<Value>,
        ) -> Result<Self, String> {
            let stream = timeout(TIMEOUT, UnixStream::connect(socket))
                .await
                .map_err(|_| "socket connect timed out".to_owned())?
                .map_err(|error| error.to_string())?;
            let (read, write) = stream.into_split();
            let transport = AsyncRwTransport::<RoleClient, _, _>::new_client(read, write);
            let (notifications, receiver) = unbounded_channel();
            let (flashes, flash_receiver) = unbounded_channel();
            let service = timeout(
                TIMEOUT,
                RecordingClient {
                    notifications,
                    flashes,
                    push,
                }
                .serve(transport),
            )
            .await
            .map_err(|_| "handshake timed out".to_owned())?
            .map_err(|error| error.to_string())?;
            Ok(Self {
                service: Some(service),
                notifications: receiver,
                flashes: flash_receiver,
            })
        }

        fn peer(&self) -> Peer<RoleClient> {
            self.service
                .as_ref()
                .expect("client is open")
                .peer()
                .clone()
        }

        async fn next_log(&mut self) -> Value {
            loop {
                let notification = self
                    .notifications
                    .recv()
                    .await
                    .expect("executor notification stream closed");
                if notification.method == mcp::LOG_NOTIFICATION_METHOD {
                    return notification
                        .params_as::<mcp::LogPayload>()
                        .expect("typed executor log")
                        .expect("executor log params")
                        .record;
                }
            }
        }

        async fn next_matching_log(&mut self, message: &str) -> Value {
            loop {
                let record = self.next_log().await;
                if record["fields"]["message"] == message {
                    return record;
                }
            }
        }

        async fn next_flash(&mut self) -> Value {
            self.flashes
                .recv()
                .await
                .expect("executor flash stream closed")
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
        fn unconfigured(socket: &Path, workspace: &Path) -> Self {
            Self::unconfigured_with_targets(socket, workspace, BrainTargets::disconnected())
        }

        fn unconfigured_with_targets(
            socket: &Path,
            workspace: &Path,
            targets: Arc<BrainTargets>,
        ) -> Self {
            let executor = Executor::load_with_targets(workspace, targets).expect("load executor");
            let bound = bind_socket(socket).expect("bind executor");
            let ct = CancellationToken::new();
            let task = tokio::spawn(serve_bound(bound, Arc::clone(&executor), ct.clone()));
            Self {
                socket: socket.to_path_buf(),
                ct,
                task: Some(AbortOnDropHandle::new(task)),
            }
        }

        async fn start(socket: &Path, workspace: &Path) -> Self {
            Self::start_with(socket, workspace, |_| {}).await
        }

        async fn start_with(
            socket: &Path,
            workspace: &Path,
            register: impl FnOnce(&ToolRegistry),
        ) -> Self {
            let executor = Executor::load(workspace).expect("load executor");
            executor.reload(default_executor_push()).await.unwrap();
            let generation = executor.current().await.expect("pushed generation");
            register(&generation.registry);
            drop(generation);
            let bound = bind_socket(socket).expect("bind executor");
            let ct = CancellationToken::new();
            let task = tokio::spawn(serve_bound(bound, Arc::clone(&executor), ct.clone()));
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

    fn default_executor_push() -> ExecutorPush {
        ExecutorPush {
            builtins: maki_config::DEFAULT_BUILTINS
                .iter()
                .filter(|name| !maki_config::is_brain_role_builtin(name))
                .map(|name| (*name).to_owned())
                .collect(),
            trusted: true,
            ..Default::default()
        }
    }

    fn default_call_metadata() -> CallMetadata {
        CallMetadata {
            session_id: None,
            task_id: None,
            output_mode: ToolOutputMode::Full,
            planning: false,
        }
    }

    fn routed_call(
        metadata: CallMetadata,
        call_id: &str,
    ) -> (RoutedToolCall, UnboundedReceiver<ToolNotification>) {
        let (notifications, receiver) = unbounded_channel();
        let (events, _event_receiver) = unbounded_channel();
        (
            RoutedToolCall {
                metadata,
                call_id: Arc::from(call_id),
                events: EventSender::new(events, 0),
                notifications,
            },
            receiver,
        )
    }

    async fn call_tool_with_metadata(
        peer: &Peer<RoleClient>,
        name: &str,
        arguments: Value,
        metadata: CallMetadata,
    ) -> Result<CallToolResult, ServiceError> {
        let Value::Object(arguments) = arguments else {
            panic!("test tool arguments must be an object");
        };
        let mut params = CallToolRequestParams::new(name.to_owned()).with_arguments(arguments);
        params.meta = Some(metadata.into_meta().unwrap());
        peer.call_tool(params).await
    }

    async fn call_tool(
        peer: &Peer<RoleClient>,
        name: &str,
        arguments: Value,
    ) -> Result<CallToolResult, ServiceError> {
        let Value::Object(arguments) = arguments else {
            panic!("test tool arguments must be an object");
        };
        let mut params = CallToolRequestParams::new(name.to_owned()).with_arguments(arguments);
        params.meta = Some(default_call_metadata().into_meta().unwrap());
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

    async fn wait_for_path(path: &Path) {
        timeout(TIMEOUT, async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} was not created", path.display()));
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
        let server = ServerFixture::start(&socket, &workspace_link).await;
        let client = TestClient::connect(&socket).await;
        let peer = client.peer();

        let info = peer.peer_info().expect("server info after initialize");
        assert_eq!(
            info.protocol_version,
            ProtocolVersion::LATEST_WITH_INITIALIZE
        );
        assert!(info.capabilities.tools.is_some());
        assert!(info.capabilities.resources.is_some());
        assert!(info.capabilities.logging.is_some());

        let tools = peer.list_tools(None).await.unwrap().tools;
        let names = tools
            .iter()
            .map(|tool| tool.name.as_ref())
            .collect::<Vec<_>>();
        assert!(names.windows(2).all(|pair| pair[0] < pair[1]), "{names:?}");
        for name in EXECUTOR_BUILTINS {
            assert!(names.contains(name), "missing {name}: {names:?}");
        }
        // Vision gating happens on the brain (capability_exclusions), never
        // here: the executor's catalog is model-agnostic, and the session's
        // cwd is the executor workspace, so a direct call resolves paths
        // against the same root as nested executor work.
        assert!(
            names.contains(&VIEW_IMAGE_TOOL_NAME),
            "view_image must be published: {names:?}"
        );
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
    async fn pushed_tool_descriptions_expand_executor_vars_once() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("{platform}");
        fs::create_dir(&workspace).unwrap();
        let source = |name: &str, describe: &str| PluginPush {
            name: name.into(),
            source: format!(
                r#"maki.api.register_tool({{
  name = {name:?},
  description = "static cwd={{cwd}}",
  schema = {{ type = "object", properties = {{}} }},
  {describe}
  handler = function() return "ok" end,
}})"#
            ),
        };
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let client = TestClient::connect_with_push(
            &socket,
            Some(ExecutorPush {
                plugins: vec![
                    source("static_description", ""),
                    source(
                        "dynamic_description",
                        r#"describe = function() return "dynamic cwd={cwd} platform={platform}" end,"#,
                    ),
                ],
                ..Default::default()
            }),
        )
        .await;
        let tools = client.peer().list_tools(None).await.unwrap().tools;
        let expected = workspace
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let static_description = tools
            .iter()
            .find(|tool| tool.name == "static_description")
            .unwrap();
        assert_eq!(
            static_description.description.as_deref(),
            Some(format!("static cwd={expected}").as_str())
        );
        let dynamic_description = tools
            .iter()
            .find(|tool| tool.name == "dynamic_description")
            .unwrap();
        assert_eq!(
            dynamic_description.description.as_deref(),
            Some(format!("dynamic cwd={expected} platform={}", std::env::consts::OS).as_str())
        );
        assert!(
            dynamic_description
                .description
                .as_deref()
                .is_some_and(|description| description.contains("{platform}"))
        );
        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn pushed_catalog_strips_background_only_tools_and_parameters() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let plugin = PluginPush {
            name: "background_schema".into(),
            source: r#"
maki.api.register_tool({
    name = "mixed_background",
    description = "has one foreground and one background parameter",
    schema = {
        type = "object",
        properties = {
            value = { type = "string" },
            background = { type = "boolean", needs_background = true },
        },
    },
    handler = function() return "ok" end,
})
maki.api.register_tool({
    name = "background_only_remote",
    description = "must leave the foreground catalog",
    needs_background = true,
    schema = { type = "object", properties = {} },
    handler = function() return "ok" end,
})
"#
            .into(),
        };
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let client = TestClient::connect_with_push(
            &socket,
            Some(ExecutorPush {
                plugins: vec![plugin],
                ..Default::default()
            }),
        )
        .await;
        let tools = client.peer().list_tools(None).await.unwrap().tools;
        assert!(
            !tools
                .iter()
                .any(|tool| tool.name == "background_only_remote")
        );
        let mixed = tools
            .iter()
            .find(|tool| tool.name == "mixed_background")
            .unwrap();
        assert!(mixed.input_schema["properties"].get("value").is_some());
        assert!(mixed.input_schema["properties"].get("background").is_none());
        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn split_startup_delegates_stdio_mcp_to_executor() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let config_dir = maki_storage::paths::config_dir().unwrap();
        fs::create_dir_all(&config_dir).unwrap();
        fs::write(
            config_dir.join("mcp.toml"),
            "[mcp.zeta]\ncommand = [\"zeta\"]\n[mcp.alpha]\ncommand = [\"alpha\"]\nenabled = false\n",
        )
        .unwrap();
        let config = maki_config::RawConfig::default().into_config(&[]).unwrap();
        let project = ProjectConfig::discover(temp.path());
        assert!(
            mcp::split_declaration(temp.path(), &config, &project, None)
                .unwrap()
                .is_none()
        );
        let (socket, push) = mcp::split_declaration(
            temp.path(),
            &config,
            &project,
            Some(temp.path().join("executor.sock")),
        )
        .unwrap()
        .expect("split declaration should succeed");
        assert!(socket.ends_with("executor.sock"));
        // Only the enabled stdio server is delegated; the disabled one is not.
        assert_eq!(push.mcp_servers.len(), 1);
        assert_eq!(push.mcp_servers[0].name, "zeta");
        assert_eq!(push.mcp_servers[0].command, vec!["zeta".to_string()]);
    }

    #[tokio::test]
    async fn split_startup_probes_and_uses_one_overridden_executor() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let executor_workspace = temp.path().join("exec/project");
        let brain_workspace = temp.path().join("brain/project");
        fs::create_dir_all(&executor_workspace).unwrap();
        fs::create_dir_all(&brain_workspace).unwrap();
        let file = executor_workspace.join("note.txt");
        fs::write(&file, "from executor\n").unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &executor_workspace).await;

        let probed = mcp::probe_executor_workspace(&socket).await.unwrap();
        assert_eq!(
            PathBuf::from(probed),
            executor_workspace.canonicalize().unwrap()
        );
        let config = maki_storage::paths::config_dir().unwrap();
        fs::create_dir_all(&config).unwrap();
        fs::write(
            config.join("mcp.toml"),
            format!(
                "[mcp.executor]\npath = {:?}\n",
                temp.path().join("configured-but-dead.sock")
            ),
        )
        .unwrap();
        let brain_config = maki_config::RawConfig::default().into_config(&[]).unwrap();
        let trusted =
            project::resolve_noninteractive(&brain_workspace, project::TrustMode::Session)
                .project_config;
        let declaration = mcp::split_declaration(
            &brain_workspace,
            &brain_config,
            &trusted,
            Some(socket.clone()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(declaration.0, socket);
        assert!(declaration.1.trusted);
        let untrusted = mcp::split_declaration(
            &brain_workspace,
            &brain_config,
            &ProjectConfig::discover(&brain_workspace),
            Some(socket.clone()),
        )
        .unwrap()
        .unwrap();
        assert!(!untrusted.1.trusted);

        let (handle, errors) = mcp::start_connected_split(
            &brain_workspace,
            ProjectConfig::discover(&brain_workspace),
            Some((socket, default_executor_push())),
        )
        .await
        .unwrap();
        assert!(errors.is_empty());
        let handle = handle.expect("split startup keeps an executor handle");
        let (route, _notifications) = routed_call(default_call_metadata(), "split-read");
        let output = handle
            .call_routed_tool("read", &read_arguments(&file), route)
            .await
            .unwrap();
        assert_eq!(output.text, "1: from executor");

        handle.shutdown().await;
        server.shutdown().await;
        let dead = temp.path().join("dead.sock");
        let error = mcp::probe_executor_workspace(&dead).await.unwrap_err();
        assert!(error.contains(&dead.display().to_string()), "{error}");
        assert!(error.contains("did not answer"), "{error}");
    }

    #[tokio::test]
    async fn print_mode_runs_an_offline_model_call_on_the_executor() {
        const EXECUTOR_RESULT: &str = "executor tool ran";
        const TOOL_SSE: &str = "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"offline-call\",\"function\":{\"name\":\"workspace_probe\",\"arguments\":\"{}\"}}]}}]}\n\ndata: {\"choices\":[{\"finish_reason\":\"tool_calls\",\"delta\":{}}]}\n\ndata: [DONE]\n\n";
        const TEXT_SSE: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"frontend done\"}}]}\n\ndata: {\"choices\":[{\"finish_reason\":\"stop\",\"delta\":{}}]}\n\ndata: [DONE]\n\n";
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("executor/project");
        let brain = temp.path().join("brain/project");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(&brain).unwrap();
        const PROVIDER_SCRIPT: &[maki_providers::test_support::Canned] = &[
            maki_providers::test_support::Canned::sse(TOOL_SSE),
            maki_providers::test_support::Canned::sse(TEXT_SSE),
        ];
        let (provider_url, requests) = maki_providers::test_support::serve(PROVIDER_SCRIPT);
        maki_providers::test_support::register_bundled(
            json!({
                "slug": "offline-print",
                "display_name": "Offline print",
                "codec": "openai",
                "base_url": provider_url,
                "accepts_arbitrary_models": false,
                "models": [{
                    "prefixes": ["print-model"],
                    "tier": "strong",
                    "context_window": 200000
                }]
            }),
            "127.0.0.1",
        );
        let model = maki_providers::Model::from_spec("offline-print/print-model").unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let session_cwd = mcp::probe_executor_workspace(&socket).await.unwrap();
        let split = (
            socket,
            ExecutorPush {
                plugins: vec![PluginPush {
                    name: "workspace_probe".into(),
                    source: r#"maki.api.register_tool({
  name = "workspace_probe",
  description = "confirm executor dispatch",
  schema = { type = "object", properties = {} },
  handler = function() return "executor tool ran" end,
})"#
                    .into(),
                }],
                ..Default::default()
            },
        );
        let storage = maki_storage::StateDir::from_path(temp.path().join("state"));
        let session = maki_storage::id::SessionRef::generate();
        let claim = maki_storage::sessions::SessionClaim::acquire(session.id(), &storage).unwrap();
        crate::print::run(crate::print::PrintParams {
            model,
            prompt: Some("probe the workspace".into()),
            image_paths: Vec::new(),
            format: crate::print::OutputFormat::Text,
            verbose: false,
            config: Default::default(),
            permissions_config: maki_config::PermissionsConfig {
                yolo: true,
                ..Default::default()
            },
            timeouts: Default::default(),
            lua_handle: maki_lua::EventHandle::disconnected_for_test(),
            defaults: Default::default(),
            model_policy: Arc::default(),
            plugin_rules: Arc::default(),
            project_config: ProjectConfig::discover(&brain),
            host_prompt: Default::default(),
            resumed: maki_agent::session::Resumed::empty(session.clone()),
            claim,
            background_wait: None,
            executor: Some(split),
            session_cwd: session_cwd.clone(),
            log_sink: None,
        })
        .await
        .unwrap();

        assert_eq!(requests.lock().unwrap().len(), 2);
        let first = requests.lock().unwrap()[0].json().to_string();
        assert!(first.contains(&session_cwd), "{first}");
        let second = requests.lock().unwrap()[1].json();
        let second = serde_json::to_string(&second).unwrap();
        assert!(second.contains("offline-call"), "{second}");
        assert!(second.contains(EXECUTOR_RESULT), "{second}");
        let stored = maki_agent::session::StoredSession::read_only(session.id(), &storage).unwrap();
        assert_eq!(stored.cwd, session_cwd);
        let history = serde_json::to_string(stored.messages()).unwrap();
        assert!(history.contains("frontend done"), "{history}");
        assert!(history.contains(EXECUTOR_RESULT), "{history}");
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
        let outside = temp.path().join("outside.txt");
        fs::write(&outside, "outside").unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &workspace).await;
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
            vec![plain_text("alpha\nbeta\n".into(), uri)]
        );
        expect_rpc_error(
            peer.read_resource(ReadResourceRequestParams::new(format!(
                "file://{}",
                outside.display()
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
        })
        .await;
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
        let metadata = &error.meta.as_ref().unwrap().0;
        assert!(!metadata.contains_key(INSTRUCTIONS_META_KEY));
        assert_eq!(metadata[CALL_EVENTS_META_KEY]["count"], 0);
        assert!(!tool_text(&error).contains(INSTRUCTION_PATH));

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn view_image_returns_the_image_over_the_socket() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let image = image::RgbaImage::from_pixel(2, 2, image::Rgba([10, 120, 200, 255]));
        image.save(workspace.join("pixel.png")).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &workspace).await;
        let client = TestClient::connect(&socket).await;

        // The system prompt names the executor workspace absolutely, so a
        // direct call carries an absolute path, as in production.
        let path = workspace.canonicalize().unwrap().join("pixel.png");
        let result = call_tool(
            &client.peer(),
            "view_image",
            json!({"path": path.to_string_lossy()}),
        )
        .await
        .unwrap();
        assert_eq!(result.is_error, Some(false), "{result:?}");
        let image = result
            .content
            .iter()
            .find_map(|block| block.as_image())
            .expect("the result carries the image");
        assert_eq!(&*image.mime_type, "image/png");
        assert!(!image.data.is_empty());
        assert!(tool_text(&result).contains("pixel.png"));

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
        let server = ServerFixture::start(&socket, &workspace).await;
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
        })
        .await;
        let mut client = TestClient::connect(&socket).await;
        let peer = client.peer();
        let call = call_tool(&peer, "output_probe", json!({}));
        let notifications = timeout(TIMEOUT, async {
            for (sequence, expected) in ["stream-", "stream-ready"].into_iter().enumerate() {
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
                    assert!(params.id.starts_with("executor-"));
                    assert_eq!(params.route, params.id);
                    assert_eq!(params.sequence, sequence as u64);
                    assert_eq!(params.content, expected);
                    break;
                }
            }
            let notification = client
                .notifications
                .recv()
                .await
                .expect("progress notification");
            assert_eq!(notification.method, TOOL_PROGRESS_NOTIFICATION_METHOD);
            let params = notification
                .params_as::<ToolProgressParams>()
                .unwrap()
                .unwrap();
            assert!(params.id.starts_with("executor-"));
            assert_eq!(params.route, params.id);
            assert_eq!(params.sequence, 2);
            assert_eq!(params.payload, json!({"step": 2}));
        });
        let (result, notifications) = tokio::join!(call, notifications);
        notifications.expect("tool output and progress notifications timed out");
        let result = result.unwrap();
        assert_eq!(result.is_error, Some(false));
        let counts: ToolEventCount =
            serde_json::from_value(result.meta.unwrap().0[CALL_EVENTS_META_KEY].clone()).unwrap();
        assert_eq!(counts.count, 3);

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn brain_view_streams_real_socket_events_before_finishing() {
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
        })
        .await;
        let brain = brain_connection(&socket).await;
        let (event_tx_raw, mut events) = unbounded_channel();
        let event_tx = EventSender::new(event_tx_raw, 0);
        let mut ctx = maki_agent::tools::test_support::stub_ctx_with(
            &AgentMode::Build,
            Some(&event_tx),
            None,
        );
        ctx.mcp = Some(mcp::McpSession::new(brain.clone(), &[]));
        let callbacks = Arc::new(Mutex::new(Vec::new()));
        let start_calls = Arc::clone(&callbacks);
        let progress_calls = Arc::clone(&callbacks);
        let done_calls = Arc::clone(&callbacks);
        ctx.registry.set_view(
            "output_probe",
            Arc::from("view-test"),
            maki_agent::tools::ViewRegistration::new(),
            maki_agent::tools::ViewHook {
                start: Arc::new(move |_| {
                    start_calls.lock().unwrap().push("start".into());
                    Box::pin(async {
                        Some(maki_agent::tools::ViewStartOutcome {
                            header: HeaderResult::plain("stream header".into()),
                            body: None,
                        })
                    })
                }),
                progress: Arc::new(move |_, _, payload| {
                    progress_calls
                        .lock()
                        .unwrap()
                        .push(format!("progress:{payload}"));
                    Box::pin(async {})
                }),
                done: Arc::new(move |done| {
                    done_calls
                        .lock()
                        .unwrap()
                        .push(format!("done:{}:{}", done.output, done.is_error));
                    Box::pin(async {})
                }),
            },
        );

        let done = tool_dispatch::run(
            "brain-output".into(),
            "output_probe",
            &json!({}),
            &ctx,
            CallOrigin::Model,
        )
        .await;

        assert!(!done.is_error, "{}", done.output.as_text());
        let envelopes: Vec<Envelope> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        let output: Vec<String> = envelopes
            .iter()
            .filter_map(|envelope| match &envelope.event {
                AgentEvent::ToolOutput { id, content } if id == "brain-output" => {
                    Some(content.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(output, ["stream-", "stream-ready"]);
        assert_eq!(
            envelopes
                .iter()
                .filter(|envelope| matches!(
                    &envelope.event,
                    AgentEvent::ToolProgress { id, payload }
                        if id == "brain-output" && *payload == json!({"step": 2})
                ))
                .count(),
            1
        );
        assert!(matches!(
            &envelopes[0].event,
            AgentEvent::ToolStart(start) if start.summary == "stream header"
        ));
        assert_eq!(
            callbacks.lock().unwrap().as_slice(),
            [
                "start".to_owned(),
                "progress:{\"step\":2}".to_owned(),
                "done:done:false".to_owned(),
            ]
        );
        brain.shutdown().await;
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

    fn text_plugin(name: &str, output: &str) -> PluginPush {
        PluginPush {
            name: name.into(),
            source: format!(
                r#"maki.api.register_tool({{
    name = {name:?},
    description = "pushed test tool",
    schema = {{ type = "object", properties = {{}} }},
    handler = function() return {output:?} end,
}})"#
            ),
        }
    }

    #[tokio::test]
    async fn no_push_leaves_an_explicitly_uninitialized_executor() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let client = TestClient::connect(&socket).await;
        assert!(
            client
                .peer()
                .list_tools(None)
                .await
                .unwrap()
                .tools
                .is_empty()
        );
        assert!(
            client
                .peer()
                .list_resources(None)
                .await
                .unwrap()
                .resources
                .is_empty()
        );
        let error = expect_rpc_error(
            call_tool(&client.peer(), "read", json!({})).await,
            ErrorCode::INVALID_REQUEST,
        );
        assert!(error.message.contains(EXECUTOR_NOT_INITIALIZED), "{error}");
        client.close().await;
        server.shutdown().await;
    }

    async fn next_matching_log(logs: &mut LogSubscription, message: &str) -> Value {
        loop {
            let record = logs.recv().await.expect("log watcher closed");
            assert!(
                !record["fields"]["message"].is_null(),
                "executor record had no message: {record}"
            );
            if record["fields"]["message"] == message {
                return record;
            }
        }
    }

    fn executor_connection_config(socket: &Path) -> mcp::config::ServerConfig {
        mcp::config::ServerConfig {
            name: mcp::EXECUTOR_SERVER_NAME.into(),
            timeout: TIMEOUT,
            startup_timeout: TIMEOUT,
            always_load: true,
            transport: mcp::config::Transport::Socket {
                path: socket.to_path_buf(),
            },
        }
    }

    #[tokio::test]
    async fn structured_logs_replay_fail_and_hand_off_only_between_pushed_brains() {
        const BOOT: &str = "boot-before-brain";
        const BARE: &str = "bare-probe-does-not-acquire";
        const RETAINED: &str = "failed-record-retained-exactly";
        const REPLACEMENT: &str = "replacement-owns-current-target";
        const AFTER_OLD_CLOSE: &str = "old-farewell-cannot-retire-replacement";
        const AFTER_PROBE: &str = "workspace-probe-cannot-replace-current";
        const AFTER_FAILURE: &str = "failed-push-cannot-replace-current";
        const OFFLINE: &str = "offline-record-replays-to-next-brain";

        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let (sender, targets, worker) = start_log_dispatcher();
        let _default = tracing::subscriber::set_default(setup::remote_logging_subscriber(sender));
        tracing::info!(boot = true, "{BOOT}");
        let server =
            ServerFixture::unconfigured_with_targets(&socket, &workspace, Arc::clone(&targets));

        assert_eq!(
            PathBuf::from(mcp::probe_executor_workspace(&socket).await.unwrap()),
            workspace.canonicalize().unwrap()
        );
        let bare = TestClient::connect(&socket).await;
        custom(&bare.peer(), WORKSPACE_METHOD, Some(json!({})))
            .await
            .unwrap();
        tracing::info!(probe = "bare", "{BARE}");

        let config = executor_connection_config(&socket);
        let push = ExecutorPush::default();
        let first = mcp::transport::connect_with_push(&config, None, Some(&push))
            .await
            .unwrap();
        let mut first_logs = first.notification_hub().watch_logs();
        assert_eq!(
            next_matching_log(&mut first_logs, BOOT).await["fields"]["boot"],
            true
        );
        assert_eq!(
            next_matching_log(&mut first_logs, BARE).await["fields"]["probe"],
            "bare"
        );

        let first_id = targets.current_id().unwrap();
        targets.fail_next_log();
        tracing::info!(answer = 99, retained = true, "{RETAINED}");
        targets.wait_until_disconnected().await;
        while let Ok(record) = first_logs.try_recv() {
            assert_ne!(record["fields"]["message"], RETAINED);
        }

        let second = mcp::transport::connect_with_push(&config, None, Some(&push))
            .await
            .unwrap();
        let mut second_logs = second.notification_hub().watch_logs();
        let retained = next_matching_log(&mut second_logs, RETAINED).await;
        assert_eq!(retained["fields"]["answer"], 99);
        assert_eq!(retained["fields"]["retained"], true);
        let second_id = targets.current_id().unwrap();
        targets.force_stale_retirement(first_id);
        assert_eq!(targets.current_id(), Some(second_id));
        tracing::info!(owner = 2, "{REPLACEMENT}");
        let replacement = timeout(TIMEOUT, next_matching_log(&mut second_logs, REPLACEMENT))
            .await
            .expect("a stale retirement must not strand the replacement's record");
        assert_eq!(replacement["fields"]["owner"], 2);

        first.shutdown().await;
        tracing::info!(phase = "farewell", "{AFTER_OLD_CLOSE}");
        assert_eq!(
            next_matching_log(&mut second_logs, AFTER_OLD_CLOSE).await["fields"]["phase"],
            "farewell"
        );
        mcp::probe_executor_workspace(&socket).await.unwrap();
        tracing::info!(phase = "probe", "{AFTER_PROBE}");
        assert_eq!(
            next_matching_log(&mut second_logs, AFTER_PROBE).await["fields"]["phase"],
            "probe"
        );

        let broken = ExecutorPush {
            plugins: vec![PluginPush {
                name: "broken".into(),
                source: "this is not valid Lua (".into(),
            }],
            ..Default::default()
        };
        assert!(
            TestClient::try_connect_with_push(&socket, Some(broken))
                .await
                .is_err()
        );
        tracing::info!(phase = "failed push", "{AFTER_FAILURE}");
        assert_eq!(
            next_matching_log(&mut second_logs, AFTER_FAILURE).await["fields"]["phase"],
            "failed push"
        );

        second.shutdown().await;
        targets.wait_until_disconnected().await;
        tracing::info!(offline = true, "{OFFLINE}");
        let third = mcp::transport::connect_with_push(&config, None, Some(&push))
            .await
            .unwrap();
        let mut third_logs = third.notification_hub().watch_logs();
        assert_eq!(
            next_matching_log(&mut third_logs, OFFLINE).await["fields"]["offline"],
            true
        );

        bare.close().await;
        third.shutdown().await;
        server.shutdown().await;
        worker.stop().await;
    }

    #[tokio::test]
    async fn replacing_an_unread_brain_interrupts_its_blocked_write_without_losing_the_record() {
        const MARKER: &str = "held-while-old-brain-is-blocked";
        const RECORDS: usize = 16;
        const PAYLOAD_BYTES: usize = 512 * 1024;
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let (sender, targets, worker) = start_log_dispatcher();
        let server =
            ServerFixture::unconfigured_with_targets(&socket, &workspace, Arc::clone(&targets));
        let unread = timeout(
            TIMEOUT,
            initialize_unread_brain(&socket, ExecutorPush::default()),
        )
        .await
        .expect("raw brain initialize timed out");
        timeout(TIMEOUT, targets.wait_until_connected())
            .await
            .expect("raw brain did not become current");

        let held = json!({
            "level": "INFO",
            "fields": {"message": MARKER, "answer": 42, "payload": "x".repeat(PAYLOAD_BYTES)},
            "target": "blocked-peer-test",
        });
        sender.try_send(held.clone()).unwrap();
        for sequence in 0..RECORDS {
            sender
                .try_send(json!({
                    "level": "INFO",
                    "fields": {"message": "flood", "sequence": sequence, "payload": "x".repeat(PAYLOAD_BYTES)},
                }))
                .unwrap();
        }
        tokio::task::yield_now().await;

        let mut replacement = timeout(
            TIMEOUT,
            TestClient::connect_with_push(&socket, Some(ExecutorPush::default())),
        )
        .await
        .expect("replacement initialize timed out");
        let received = timeout(TIMEOUT, replacement.next_matching_log(MARKER))
            .await
            .expect("blocked record did not reach the replacement");
        assert_eq!(received, held);

        drop(unread);
        replacement.close().await;
        server.shutdown().await;
        worker.stop().await;
    }

    fn notifying_executor_push() -> ExecutorPush {
        ExecutorPush {
            plugins: vec![PluginPush {
                name: "notify_probe".into(),
                source: r#"
maki.api.register_tool({
    name = "notify_probe",
    description = "send an actual plugin notification",
    schema = { type = "object", properties = { text = { type = "string" } } },
    handler = function(input)
        maki.notify(input.text)
        return "notified"
    end,
})
"#
                .into(),
            }],
            ..Default::default()
        }
    }

    async fn notify(client: &TestClient, text: &str) {
        assert_eq!(
            tool_text(
                &call_tool(&client.peer(), "notify_probe", json!({"text": text}))
                    .await
                    .unwrap()
            ),
            "notified"
        );
    }

    #[tokio::test]
    async fn plugin_notify_flashes_only_live_current_brains_and_never_replays_stale_text() {
        const FIRST_FLASH: &str = "old-live";
        const SECOND_FLASH: &str = "new-live";
        const STALE_FLASH: &str = "stale-offline";
        const ORDERING_FLASH: &str = "after-log";
        const LOG_ONLY: &str = "structured-file-only";

        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let (sender, targets, worker) = start_log_dispatcher();
        let _default = tracing::subscriber::set_default(setup::remote_logging_subscriber(sender));
        let server =
            ServerFixture::unconfigured_with_targets(&socket, &workspace, Arc::clone(&targets));
        let push = notifying_executor_push();
        let mut first = TestClient::connect_with_push(&socket, Some(push.clone())).await;
        notify(&first, FIRST_FLASH).await;
        assert_eq!(first.next_flash().await, json!({"flash": FIRST_FLASH}));

        tracing::info!(file_only = true, "{LOG_ONLY}");
        assert_eq!(
            first.next_matching_log(LOG_ONLY).await["fields"]["file_only"],
            true
        );
        notify(&first, ORDERING_FLASH).await;
        assert_eq!(first.next_flash().await, json!({"flash": ORDERING_FLASH}));
        assert!(first.flashes.try_recv().is_err());

        first.close().await;
        targets.wait_until_disconnected().await;
        let mut offline = TestClient::connect(&socket).await;
        notify(&offline, STALE_FLASH).await;
        targets.wait_for_dropped_flash().await;
        assert!(offline.flashes.try_recv().is_err());

        let mut second = TestClient::connect_with_push(&socket, Some(push)).await;
        assert!(second.flashes.try_recv().is_err());
        notify(&second, SECOND_FLASH).await;
        assert_eq!(second.next_flash().await, json!({"flash": SECOND_FLASH}));
        assert!(second.flashes.try_recv().is_err());

        offline.close().await;
        second.close().await;
        server.shutdown().await;
        worker.stop().await;
    }

    #[tokio::test]
    async fn every_pushed_handshake_reloads_and_a_bare_handshake_does_not() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let push = |text| ExecutorPush {
            plugins: vec![text_plugin("version", text)],
            ..Default::default()
        };
        let first = TestClient::connect_with_push(&socket, Some(push("v1"))).await;
        assert_eq!(
            tool_text(
                &call_tool(&first.peer(), "version", json!({}))
                    .await
                    .unwrap()
            ),
            "v1"
        );

        let second = TestClient::connect(&socket).await;
        assert_eq!(
            tool_text(
                &call_tool(&second.peer(), "version", json!({}))
                    .await
                    .unwrap()
            ),
            "v1"
        );
        let third = TestClient::connect_with_push(&socket, Some(push("v2"))).await;
        assert!(
            call_tool(&first.peer(), "version", json!({}))
                .await
                .is_err()
        );
        for peer in [second.peer(), third.peer()] {
            assert_eq!(
                tool_text(&call_tool(&peer, "version", json!({})).await.unwrap()),
                "v2"
            );
        }

        let broken = ExecutorPush {
            plugins: vec![PluginPush {
                name: "broken".into(),
                source: "this is not valid Lua (".into(),
            }],
            ..Default::default()
        };
        let Err(error) = TestClient::try_connect_with_push(&socket, Some(broken)).await else {
            panic!("invalid pushed Lua initialized successfully");
        };
        assert!(error.contains("broken"), "{error}");
        let error = expect_rpc_error(
            call_tool(&second.peer(), "version", json!({})).await,
            ErrorCode::INVALID_REQUEST,
        );
        assert!(error.message.contains("not initialized"), "{error}");

        first.close().await;
        second.close().await;
        third.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn pushed_lua_requires_only_its_current_in_memory_module_generation() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        let config_dir = temp.path().join("config");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(config_dir.join("lua/nested")).unwrap();
        fs::create_dir_all(config_dir.join("autoload/executor")).unwrap();
        fs::write(
            config_dir.join("lua/nested/helper.lua"),
            "return function(value) return 'v1:' .. value end",
        )
        .unwrap();
        fs::write(config_dir.join("lua/old.lua"), "return true").unwrap();
        fs::write(
            config_dir.join("autoload/executor/modules.lua"),
            r#"
local helper = require("nested.helper")
local old_loaded = pcall(require, "old")
maki.api.register_tool({
    name = "module_tree",
    description = "test pushed module loading",
    schema = { type = "object", properties = { value = { type = "string" } } },
    handler = function(input) return helper(input.value) .. "/old=" .. tostring(old_loaded) end,
})
"#,
        )
        .unwrap();
        let config = maki_config::RawConfig::default().into_config(&[]).unwrap();
        let mut push = mcp::push::build_from(&config, true, &config_dir).unwrap();
        assert!(push.lua_modules.contains_key("nested/helper.lua"));
        fs::remove_dir_all(&config_dir).unwrap();

        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let first = TestClient::connect_with_push(&socket, Some(push.clone())).await;
        assert_eq!(
            tool_text(
                &call_tool(&first.peer(), "module_tree", json!({"value": "one"}))
                    .await
                    .unwrap()
            ),
            "v1:one/old=true"
        );

        push.lua_modules.insert(
            "nested/helper.lua".into(),
            "return function(value) return 'v2:' .. value end".into(),
        );
        push.lua_modules.remove("old.lua");
        let second = TestClient::connect_with_push(&socket, Some(push)).await;
        assert_eq!(
            tool_text(
                &call_tool(&second.peer(), "module_tree", json!({"value": "two"}))
                    .await
                    .unwrap()
            ),
            "v2:two/old=false"
        );

        first.close().await;
        second.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn executor_calls_require_exact_metadata_and_restore_ids_and_mode() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let push = ExecutorPush {
            plugins: vec![PluginPush {
                name: "identity".into(),
                source: r#"maki.api.register_tool({
    name = "identity",
    description = "return the call context",
    schema = { type = "object", properties = {} },
    handler = function(_, ctx)
        return (ctx:session_id() or "nil") .. "/" .. ctx:task_id() .. "/" .. ctx:output_mode()
    end,
})"#
                .into(),
            }],
            ..Default::default()
        };
        let client = TestClient::connect_with_push(&socket, Some(push)).await;
        let missing = CallToolRequestParams::new("identity");
        let error = expect_rpc_error(
            client.peer().call_tool(missing).await,
            ErrorCode::INVALID_PARAMS,
        );
        assert!(error.message.contains(CALL_META_KEY), "{error}");
        let mut invalid = CallToolRequestParams::new("identity");
        invalid.meta = Some(rmcp::model::RequestMetaObject::from(
            serde_json::Map::from_iter([(
                CALL_META_KEY.into(),
                json!({"session_id": null, "task_id": null, "output_mode": "brief"}),
            )]),
        ));
        expect_rpc_error(
            client.peer().call_tool(invalid).await,
            ErrorCode::INVALID_PARAMS,
        );

        let raw = "01965087-4c71-7f00-8000-000000000000";
        let canonical = raw
            .parse::<maki_storage::id::SessionRef>()
            .unwrap()
            .id()
            .to_string();
        let result = call_tool_with_metadata(
            &client.peer(),
            "identity",
            json!({}),
            CallMetadata {
                session_id: Some(raw.into()),
                task_id: Some("task-9".into()),
                output_mode: ToolOutputMode::Compact,
                planning: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(tool_text(&result), format!("{canonical}/task-9/compact"));
        let result = call_tool(&client.peer(), "identity", json!({}))
            .await
            .unwrap();
        assert_eq!(tool_text(&result), "nil/main/full");

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn split_plan_writes_stay_on_the_brain_and_custom_mutators_stay_gated() {
        const PLAN_DENIED: &str = "write restricted to plan file in plan mode";
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("executor");
        let brain_workspace = temp.path().join("brain");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(&brain_workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let mut push = default_executor_push();
        push.plugins.push(PluginPush {
            name: "custom_mutator".into(),
            source: r#"---@permissions fs_write
maki.api.register_tool({
    name = "custom_mutator",
    description = "write through a pushed custom tool",
    mutable_path = "path",
    permission = "fs_write",
    permission_scopes = "path",
    schema = {
        type = "object",
        properties = { path = { type = "string" } },
        required = { "path" },
    },
    handler = function(input)
        local ok, err = maki.fs.write(input.path, "custom")
        if not ok then return { llm_output = err, is_error = true } end
        return "custom wrote"
    end,
})"#
            .into(),
        });
        let client = TestClient::connect_with_push(&socket, Some(push)).await;

        let plan_registry = Arc::new(ToolRegistry::new());
        let mut brain_host = PluginHost::with_role(
            Arc::clone(&plan_registry),
            HostRole::Brain,
            Interaction::None,
            true,
        )
        .unwrap();
        brain_host
            .load_brain_plan_tools(&maki_config::PluginsConfig {
                names: vec!["edit".into(), "write".into()],
                ..Default::default()
            })
            .unwrap();
        let brain = brain_connection(&socket).await;
        let mut ctx = maki_agent::tools::test_support::stub_ctx(&AgentMode::Plan(
            brain_workspace.join("plan.md"),
        ));
        ctx.registry = plan_registry;
        ctx.mcp = Some(mcp::McpSession::new(brain.clone(), &[]));
        let plan = ctx.mode.plan_path().unwrap().to_path_buf();

        let written = tool_dispatch::run(
            "brain-plan-write".into(),
            "write",
            &json!({"path": plan, "content": "# draft\n"}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert!(!written.is_error, "{}", written.output.as_text());
        assert_eq!(written.written_path(), Some(plan.to_str().unwrap()));
        assert_eq!(fs::read_to_string(&plan).unwrap(), "# draft\n");
        let edited = tool_dispatch::run(
            "brain-plan-edit".into(),
            "edit",
            &json!({"path": plan, "old_string": "draft", "new_string": "ready"}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert!(!edited.is_error, "{}", edited.output.as_text());
        assert_eq!(fs::read_to_string(&plan).unwrap(), "# ready\n");

        let other = workspace.join("forbidden");
        let refused = tool_dispatch::run(
            "brain-other-write".into(),
            "write",
            &json!({"path": other, "content": "no"}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert_eq!(refused.output.as_text(), PLAN_DENIED);
        assert!(!other.exists());
        let custom = workspace.join("custom.txt");
        let refused = tool_dispatch::run(
            "executor-custom-plan".into(),
            "custom_mutator",
            &json!({"path": custom}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert!(refused.output.as_text().ends_with(PLAN_DENIED));
        assert!(!custom.exists());

        brain_host
            .load_builtins(&maki_config::PluginsConfig {
                names: vec!["plan".into()],
                ..Default::default()
            })
            .unwrap();
        let native = tool_dispatch::run(
            "native-plan-after-plugin".into(),
            "write",
            &json!({"path": plan, "content": "must not bypass the tools"}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert_eq!(
            native.output.as_text(),
            maki_agent::tools::PLAN_WRITE_TOOLS_ONLY
        );
        let planned = tool_dispatch::run(
            "brain-plugin-plan-write".into(),
            "plan_write",
            &json!({"content": "# plugin draft\n"}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert!(!planned.is_error, "{}", planned.output.as_text());
        assert_eq!(planned.written_path(), Some(plan.to_str().unwrap()));
        assert_eq!(fs::read_to_string(&plan).unwrap(), "# plugin draft\n");
        assert!(
            !planned
                .output
                .as_text()
                .contains(&plan.display().to_string())
        );

        ctx.mode = AgentMode::Build;
        let built = tool_dispatch::run(
            "executor-build-write".into(),
            "write",
            &json!({"path": other, "content": "built"}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert!(!built.is_error, "{}", built.output.as_text());
        assert_eq!(fs::read_to_string(&other).unwrap(), "built");
        let custom_done = tool_dispatch::run(
            "executor-custom-build".into(),
            "custom_mutator",
            &json!({"path": custom}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert!(!custom_done.is_error, "{}", custom_done.output.as_text());
        assert_eq!(fs::read_to_string(&custom).unwrap(), "custom");

        brain.shutdown().await;
        drop(brain_host);
        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn deny_rules_apply_and_invalid_pushes_never_publish() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let mut push = default_executor_push();
        push.deny.push(DenyRule {
            tool: "bash".into(),
            scope: None,
        });
        let client = TestClient::connect_with_push(&socket, Some(push)).await;
        let denied = call_tool(
            &client.peer(),
            "bash",
            json!({"command": "echo should-not-run"}),
        )
        .await
        .unwrap();
        assert_eq!(denied.is_error, Some(true));
        assert!(
            tool_text(&denied).contains("denied"),
            "{}",
            tool_text(&denied)
        );

        let mut invalid = default_executor_push();
        invalid.deny.push(DenyRule {
            tool: "not a valid tool!".into(),
            scope: None,
        });
        let Err(error) = TestClient::try_connect_with_push(&socket, Some(invalid)).await else {
            panic!("invalid deny rule initialized successfully");
        };
        assert!(error.contains("deny"), "{error}");
        client.close().await;
        server.shutdown().await;
    }

    async fn brain_connection(socket: &Path) -> mcp::McpHandle {
        let executor_raw = mcp::config::RawServerConfig {
            enabled: true,
            timeout: 5_000,
            startup_timeout: Some(5_000),
            always_load: true,
            transport: mcp::config::RawTransport::Socket {
                path: socket.to_path_buf(),
            },
        };
        let handle = mcp::start_with_config(
            mcp::config::McpConfig {
                mcp: HashMap::from_iter([(mcp::EXECUTOR_SERVER_NAME.into(), executor_raw)]),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        handle.ready().await;
        handle
    }

    async fn start_raw_initialize(socket: &Path, push: ExecutorPush) -> UnixStream {
        let mut stream = UnixStream::connect(socket).await.unwrap();
        let initialize = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": ProtocolVersion::LATEST_WITH_INITIALIZE,
                "capabilities": {},
                "clientInfo": {"name": "raw-initialize", "version": "1"},
                "_meta": {(EXECUTOR_PUSH_META_KEY): serde_json::to_value(push).unwrap()},
            },
        });
        let mut encoded = serde_json::to_vec(&initialize).unwrap();
        encoded.push(b'\n');
        stream.write_all(&encoded).await.unwrap();
        stream
    }

    async fn initialize_unread_brain(socket: &Path, push: ExecutorPush) -> UnixStream {
        const RECEIVE_BUFFER: i32 = 4096;
        let mut stream = start_raw_initialize(socket, push).await;
        let mut response = Vec::new();
        loop {
            let mut byte = [0];
            stream.read_exact(&mut byte).await.unwrap();
            response.push(byte[0]);
            if byte[0] == b'\x0a' {
                break;
            }
        }
        assert_eq!(serde_json::from_slice::<Value>(&response).unwrap()["id"], 1);
        stream
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\",\"params\":{}}\n",
            )
            .await
            .unwrap();
        let result = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&RECEIVE_BUFFER as *const i32).cast(),
                std::mem::size_of::<i32>() as libc::socklen_t,
            )
        };
        assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
        stream
    }

    #[tokio::test]
    async fn brain_transport_push_uses_large_socket_and_unbounded_executor_calls() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let push = ExecutorPush {
            plugins: vec![PluginPush {
                name: "slow".into(),
                source: r#"maki.api.register_tool({
    name = "slow",
    description = "finish after the handshake timeout",
    schema = { type = "object", properties = {} },
    handler = function()
        maki.async.sleep(100)
        return "slow done"
    end,
})"#
                .into(),
            }],
            ..Default::default()
        };
        let config = mcp::config::ServerConfig {
            name: mcp::EXECUTOR_SERVER_NAME.into(),
            timeout: Duration::from_millis(50),
            startup_timeout: Duration::from_millis(50),
            always_load: true,
            transport: mcp::config::Transport::Socket {
                path: socket.clone(),
            },
        };
        let connection = mcp::transport::connect_with_push(&config, None, Some(&push))
            .await
            .unwrap();
        let tools = connection.list_tools().await.unwrap();
        assert!(tools.iter().any(|tool| tool.name == "slow"));
        let output = mcp::transport::McpTransport::call_tool_with_metadata(
            &connection,
            "slow",
            &json!({}),
            default_call_metadata(),
        )
        .await
        .unwrap();
        assert_eq!(output.text, "slow done");
        mcp::transport::McpTransport::shutdown(&connection).await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn workspace_and_plugin_resources_cover_the_whole_corpus() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        fs::write(workspace.join("note.txt"), "alpha\n").unwrap();
        fs::write(workspace.join("binary.dat"), [0, 159, 255]).unwrap();
        fs::write(workspace.join("callback.txt"), "filesystem\n").unwrap();
        fs::create_dir(workspace.join(".git")).unwrap();
        fs::write(workspace.join(".gitignore"), "ignored.txt\n").unwrap();
        fs::write(workspace.join("ignored.txt"), "not listed\n").unwrap();
        let outside = temp.path().join("outside.txt");
        fs::write(&outside, "outside\n").unwrap();
        std::os::unix::fs::symlink(&outside, workspace.join("link.txt")).unwrap();
        let callback_uri = Url::from_file_path(workspace.join("callback.txt"))
            .unwrap()
            .to_string();
        let plugin = PluginPush {
            name: "resources".into(),
            source: format!(
                r#"maki.mcp.register_resource({{
    uri = "maki://test/current",
    read = function(uri) return "served:" .. uri end,
}})
maki.mcp.register_resource({{
    uri = {callback_uri:?},
    read = function() return "callback" end,
}})"#
            ),
        };
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let client = TestClient::connect_with_push(
            &socket,
            Some(ExecutorPush {
                plugins: vec![plugin],
                ..Default::default()
            }),
        )
        .await;
        let list = client.peer().list_resources(None).await.unwrap().resources;
        let uris: Vec<&str> = list.iter().map(|resource| resource.uri.as_str()).collect();
        assert!(uris.windows(2).all(|pair| pair[0] < pair[1]), "{uris:?}");
        assert!(uris.contains(&"maki://test/current"));
        assert!(uris.contains(&callback_uri.as_str()));
        assert!(!uris.iter().any(|uri| uri.ends_with("ignored.txt")));
        assert!(!uris.iter().any(|uri| uri.ends_with("link.txt")));

        let note_uri = Url::from_file_path(workspace.join("note.txt"))
            .unwrap()
            .to_string();
        let note = client
            .peer()
            .read_resource(ReadResourceRequestParams::new(&note_uri))
            .await
            .unwrap();
        assert_eq!(
            note.contents,
            vec![plain_text("alpha\n".into(), note_uri.clone())]
        );
        let binary_uri = Url::from_file_path(workspace.join("binary.dat"))
            .unwrap()
            .to_string();
        let binary = client
            .peer()
            .read_resource(ReadResourceRequestParams::new(&binary_uri))
            .await
            .unwrap();
        assert_eq!(
            binary.contents,
            vec![ResourceContents::blob("AJ//", binary_uri)]
        );
        let callback = client
            .peer()
            .read_resource(ReadResourceRequestParams::new(&callback_uri))
            .await
            .unwrap();
        assert_eq!(
            callback.contents,
            vec![plain_text("callback".into(), callback_uri.clone())]
        );
        let nonfile = client
            .peer()
            .read_resource(ReadResourceRequestParams::new("maki://test/current"))
            .await
            .unwrap();
        assert_eq!(
            nonfile.contents,
            vec![plain_text(
                "served:maki://test/current".into(),
                "maki://test/current".into()
            )]
        );

        expect_rpc_error(
            client
                .peer()
                .read_resource(ReadResourceRequestParams::new("maki://test/unknown"))
                .await,
            ErrorCode::RESOURCE_NOT_FOUND,
        );
        let link_uri = Url::from_file_path(workspace.join("link.txt"))
            .unwrap()
            .to_string();
        expect_rpc_error(
            client
                .peer()
                .read_resource(ReadResourceRequestParams::new(link_uri))
                .await,
            ErrorCode::INVALID_PARAMS,
        );
        let outside_uri = Url::from_file_path(&outside).unwrap().to_string();
        expect_rpc_error(
            client
                .peer()
                .read_resource(ReadResourceRequestParams::new(outside_uri))
                .await,
            ErrorCode::INVALID_PARAMS,
        );
        let missing_uri = Url::from_file_path(workspace.join("missing.txt"))
            .unwrap()
            .to_string();
        expect_rpc_error(
            client
                .peer()
                .read_resource(ReadResourceRequestParams::new(missing_uri))
                .await,
            ErrorCode::RESOURCE_NOT_FOUND,
        );

        fs::remove_file(workspace.join("note.txt")).unwrap();
        fs::write(workspace.join("fresh.txt"), "fresh").unwrap();
        let refreshed = client.peer().list_resources(None).await.unwrap().resources;
        let uris: Vec<String> = refreshed
            .iter()
            .map(|resource| resource.uri.clone())
            .collect();
        assert!(
            !uris.contains(&note_uri),
            "a removed file must leave the next index"
        );
        assert!(
            uris.iter().any(|uri| uri.ends_with("/fresh.txt")),
            "a new file must refresh into the index: {uris:?}"
        );
        let repeated = client.peer().list_resources(None).await.unwrap().resources;
        assert_eq!(repeated, refreshed);

        client.close().await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn brain_completion_uses_only_its_own_executor_resource_route() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let brain = temp.path().join("brain");
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        for path in [&brain, &first, &second] {
            fs::create_dir(path).unwrap();
        }
        fs::write(first.join("alpha.rs"), "executor file").unwrap();
        fs::write(brain.join("brain-only.rs"), "local file").unwrap();
        let first = first.canonicalize().unwrap();
        let second = second.canonicalize().unwrap();
        let first_socket = temp.path().join("first.sock");
        let second_socket = temp.path().join("second.sock");
        let first_server = ServerFixture::unconfigured(&first_socket, &first);
        let second_server = ServerFixture::unconfigured(&second_socket, &second);
        let first_handle = mcp::start_connected_split(
            &brain,
            ProjectConfig::discover(&brain),
            Some((first_socket, default_executor_push())),
        )
        .await
        .unwrap()
        .0
        .unwrap();
        let second_handle = mcp::start_connected_split(
            &brain,
            ProjectConfig::discover(&brain),
            Some((second_socket, default_executor_push())),
        )
        .await
        .unwrap()
        .0
        .unwrap();

        fn expect_path(host: &PluginHost, root: &Path, expected: Option<&str>) {
            let expected = expected.map_or_else(|| "nil".into(), |path| format!("{path:?}"));
            host.load_source_with_permissions(
                "executor-completion",
                &format!(
                    r#"
local found, err = maki.fs.fuzzy_files({{ query = "alp", highlights = true }})
if not found then error(err) end
assert(found.complete)
assert(found.root == {:?}, found.root)
assert((found.items[1] and found.items[1].path) == {})
"#,
                    root.to_string_lossy(),
                    expected
                ),
                maki_lua::PluginPermissions::trusted(),
            )
            .unwrap();
        }

        let first_host = PluginHost::with_role(
            Arc::new(ToolRegistry::new()),
            HostRole::Brain,
            Interaction::None,
            true,
        )
        .unwrap();
        let second_host = PluginHost::with_role(
            Arc::new(ToolRegistry::new()),
            HostRole::Brain,
            Interaction::None,
            true,
        )
        .unwrap();
        first_host
            .event_handle()
            .set_executor(Some((first_handle.clone(), first.clone())));
        second_host
            .event_handle()
            .set_executor(Some((second_handle.clone(), second.clone())));
        expect_path(&first_host, &first, Some("alpha.rs"));
        expect_path(&second_host, &second, None);

        first_host
            .event_handle()
            .set_executor(Some((second_handle.clone(), second.clone())));
        second_host
            .event_handle()
            .set_executor(Some((first_handle.clone(), first.clone())));
        expect_path(&first_host, &second, None);
        expect_path(&second_host, &first, Some("alpha.rs"));

        drop((first_host, second_host));
        first_handle.shutdown().await;
        second_handle.shutdown().await;
        first_server.shutdown().await;
        second_server.shutdown().await;
    }

    #[tokio::test]
    async fn immediate_resource_generations_never_wait_for_another_write() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        fs::write(workspace.join("old.txt"), "old").unwrap();
        fs::write(workspace.join("new.txt"), "new").unwrap();
        let index = FileIndex::detached(workspace.clone());
        index.publish(vec!["old.txt".into()], true);
        let read = || {
            let index = index.clone();
            let workspace = workspace.clone();
            async move {
                timeout(Duration::from_millis(100), async {
                    workspace_resources_from(index.clone(), &workspace, |index| {
                        index.publish(vec!["new.txt".into()], true);
                    })
                    .await
                })
                .await
                .expect("a complete replacement must not wait for another generation")
                .unwrap()
            }
        };
        let first = read().await;
        let second = read().await;
        assert_eq!(first, second);
        assert_eq!(first.len(), 1);
        assert!(first.keys().next().unwrap().ends_with("/new.txt"));
    }

    #[tokio::test]
    async fn resource_callbacks_cancel_with_request_and_generation() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let started = workspace.join("started");
        let finished = workspace.join("finished");
        let push = ExecutorPush {
            plugins: vec![PluginPush {
                name: "sleeping-resource".into(),
                source: format!(
                    r#"---@permissions fs_write
maki.mcp.register_resource({{
    uri = "maki://test/sleeping",
    read = function()
        assert(maki.fs.write({started:?}, "started"))
        maki.async.sleep(200)
        assert(maki.fs.write({finished:?}, "finished"))
        return "finished"
    end,
}})"#,
                    started = started.to_string_lossy(),
                    finished = finished.to_string_lossy(),
                ),
            }],
            ..Default::default()
        };
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::unconfigured(&socket, &workspace);
        let client = TestClient::connect_with_push(&socket, Some(push.clone())).await;

        let request = || {
            ClientRequest::ReadResourceRequest(ReadResourceRequest::new(
                ReadResourceRequestParams::new("maki://test/sleeping"),
            ))
        };
        let pending = client
            .peer()
            .send_cancellable_request(request(), PeerRequestOptions::no_options())
            .await
            .unwrap();
        wait_for_path(&started).await;
        pending.cancel(None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert!(!finished.exists(), "a request-canceled callback resumed");

        fs::remove_file(&started).unwrap();
        let _pending = client
            .peer()
            .send_cancellable_request(request(), PeerRequestOptions::no_options())
            .await
            .unwrap();
        wait_for_path(&started).await;
        let replacement = TestClient::connect_with_push(&socket, Some(push)).await;
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert!(
            !finished.exists(),
            "a callback from the replaced generation resumed"
        );

        client.close().await;
        replacement.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn reload_cancels_the_previous_generations_calls() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let started = Arc::new(tokio::sync::Notify::new());
        let server = ServerFixture::start_with(&socket, &workspace, |registry| {
            registry
                .register(
                    Arc::new(BlockingTool {
                        started: Arc::clone(&started),
                    }),
                    ToolSource {
                        plugin: Arc::from("executor-blocking-test"),
                    },
                )
                .unwrap();
        })
        .await;
        let client = TestClient::connect(&socket).await;
        let peer = client.peer();
        let call = tokio::spawn(async move { call_tool(&peer, "blocking_probe", json!({})).await });
        timeout(TIMEOUT, started.notified()).await.unwrap();
        let replacement =
            TestClient::connect_with_push(&socket, Some(default_executor_push())).await;
        let result = timeout(TIMEOUT, call).await.unwrap().unwrap().unwrap();
        assert_eq!(result.is_error, Some(true));
        assert_eq!(tool_text(&result), CANCELLED);
        assert!(
            !replacement
                .peer()
                .list_tools(None)
                .await
                .unwrap()
                .tools
                .iter()
                .any(|tool| tool.name == "blocking_probe")
        );
        client.close().await;
        replacement.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn cancellation_joins_an_uninitialized_connection_and_removes_socket() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let server = ServerFixture::start(&socket, &workspace).await;
        let _uninitialized = UnixStream::connect(&socket).await.unwrap();
        tokio::task::yield_now().await;
        server.shutdown().await;
    }

    /// Writes a minimal stdio MCP server (Python, newline-delimited JSON-RPC)
    /// that exposes one tool `echo_tool` and returns it from tools/call.
    fn write_mock_mcp_server(dir: &Path) -> PathBuf {
        let script = dir.join("mock_mcp_server.py");
        fs::write(
            &script,
            r#"
import json, sys

TOOL = {
    "name": "echo_tool",
    "description": "Echoes the input message back",
    "inputSchema": {
        "type": "object",
        "properties": {"message": {"type": "string"}},
        "required": ["message"],
    },
}

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    method = req.get("method", "")
    rid = req.get("id")
    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": req["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "mock", "version": "1.0"},
        }}
    elif method == "notifications/initialized":
        continue
    elif method == "tools/list":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"tools": [TOOL]}}
    elif method == "tools/call":
        msg = req["params"]["arguments"].get("message", "")
        resp = {"jsonrpc": "2.0", "id": rid, "result": {
            "content": [{"type": "text", "text": f"echo: {msg}"}],
        }}
    elif rid is not None:
        resp = {"jsonrpc": "2.0", "id": rid, "error": {
            "code": -32601, "message": f"unknown method {method}",
        }}
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
        )
        .unwrap();
        script
    }

    /// E2E: executor receives a push with a downstream stdio MCP server.
    /// Immediately after the initialize handshake returns, list_tools must
    /// include the downstream server's tools — this is the race that sent
    /// the brain a stale (empty) tool set before build() awaited readiness.
    #[tokio::test]
    async fn downstream_stdio_tools_present_immediately_after_handshake() {
        let _serial = EXECUTOR_TEST_LOCK.lock().await;
        let _home = isolated_home();
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let socket = temp.path().join("executor.sock");
        let mock_script = write_mock_mcp_server(temp.path());

        let server = ServerFixture::unconfigured(&socket, &workspace);

        let mut push = default_executor_push();
        push.mcp_servers = vec![maki_agent::mcp::push::StdioServerPush {
            name: "mock".into(),
            command: vec!["python3".into(), mock_script.to_string_lossy().into_owned()],
            environment: Default::default(),
            enabled: true,
            timeout_ms: 10_000,
            startup_timeout_ms: Some(10_000),
            always_load: true,
        }];

        // connect_with_push returns after the initialize handshake. If
        // build() did not await downstream readiness, list_tools below
        // would race the async connect and see zero downstream tools.
        let client = TestClient::connect_with_push(&socket, Some(push)).await;
        let peer = client.peer();

        let tools = timeout(TIMEOUT, peer.list_tools(None))
            .await
            .expect("list_tools timed out")
            .unwrap()
            .tools;
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();

        // Builtin tools are present.
        for name in EXECUTOR_BUILTINS {
            assert!(names.contains(name), "missing builtin {name}: {names:?}");
        }
        // The downstream mock server's tool is published as mock__echo_tool.
        assert!(
            names.contains(&"mock__echo_tool"),
            "downstream tool missing immediately after handshake: {names:?}"
        );

        // The downstream tool's metadata carries the push's always_load.
        let echo = tools.iter().find(|t| t.name == "mock__echo_tool").unwrap();
        let policy = maki_agent::mcp::executor::ExecutorToolPolicy::from_tool(echo)
            .unwrap()
            .expect("downstream tool has ExecutorToolPolicy metadata");
        assert!(policy.always_load, "always_load should be true from push");
        assert!(policy.deferrable, "downstream tools are deferrable");

        // Calling the downstream tool routes through the executor.
        let result = timeout(
            TIMEOUT,
            call_tool(&peer, "mock__echo_tool", json!({"message": "hello"})),
        )
        .await
        .expect("call_tool timed out")
        .unwrap();
        assert_eq!(result.is_error, Some(false));
        assert!(
            tool_text(&result).contains("echo: hello"),
            "unexpected result: {}",
            tool_text(&result)
        );

        client.close().await;
        server.shutdown().await;
    }
}
