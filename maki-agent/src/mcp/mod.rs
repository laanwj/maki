//! MCP client: manages transports and routes tool calls to servers.
//!
//! Tool names are namespaced as `server.tool` so two servers can both expose `search`
//! without colliding. Names are deduped via `Arc<str>` in a small cache.
//!
//! All mutable state lives in the `run` task, which owns `McpManagerInner` exclusively.
//! Commands come in through a channel (one at a time, no interleaving). Reads go through
//! two lock-free `ArcSwap`s: a `ToolIndex` for tool calls and an `McpSnapshot` for the UI.
//! This way a slow tool call never blocks a toggle and vice versa.
//!
//! Servers connect inside `run`, not in `start`, so a slow `initialize` never delays the
//! caller's first frame. Whoever needs the tools waits on `McpHandle::ready`. Connects
//! land alongside commands, so one slow server holds up neither a fast one nor a shutdown.
//!
//! `McpSnapshotReader` is a read-only handle. Outside code physically cannot publish a
//! snapshot, so the "only `run` publishes" invariant is enforced by the type system.

pub mod config;
pub mod error;
pub mod executor;
pub mod oauth;
pub mod push;
pub mod resources;
pub mod transport;

pub use executor::{
    EXECUTOR_MAX_LINE_BYTES, EXECUTOR_SERVER_NAME, EXECUTOR_SOCKET_ENV, INSTRUCTIONS_META_KEY,
    LOG_NOTIFICATION_METHOD, LogPayload, TOOL_OUTPUT_NOTIFICATION_METHOD,
    TOOL_PROGRESS_NOTIFICATION_METHOD, ToolOutputParams, ToolProgressParams, WORKSPACE_METHOD,
    WorkspaceResult,
};

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::future::pending;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::{ArcSwap, Guard};
use maki_config::{Config, ProjectConfig, is_valid_server_name};
use maki_providers::{AgentError, ContentBlock, DEFER_LOADING_KEY, Message, Model, Role};
use maki_storage::blocking;
use maki_storage::paths::expand_tilde;
use rmcp::model::{ErrorCode, Prompt, PromptArgument, Resource, ResourceContents, Tool};
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{broadcast, oneshot, watch};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{sleep, timeout};
use tracing::{info, warn};

use self::config::{
    McpConfig, McpConfigErrors, McpServerInfo, McpServerStatus, RawServerConfig, RawTransport,
    ServerConfig, Transport, load_config, parse_server, prepare_executor_socket, transport_kind,
};
use self::error::McpError;
use self::transport::{
    FlashSubscription, LogSubscription, McpTransport, NotificationGeneration,
    NotificationSubscriptions, PromptMessage, PromptRole, RoutedToolCall, ToolReply,
};
use crate::McpPromptRef;
use crate::tools::schema::sanitize_tool_input_schema;
use crate::tools::{CallOrigin, ToolAudience, ToolFilter};
use crate::types::TextOutput;

const SEPARATOR: &str = ".";
const WIRE_SEPARATOR: &str = "__";
pub const UNKNOWN_MCP: &str = "unknown_mcp";
pub const TOOL_SEARCH_TOOL_NAME: &str = "tool_search";
/// Below this many deferrable tools, a search round-trip plus its
/// prompt-cache miss cost more than a handful of upfront definitions.
/// Overridden by `defer_tools` in mcp.toml.
const DEFAULT_DEFER_TOOLS: usize = 10;
const EMPTY_CATALOG: &str = "(none yet)";
/// Loads per search are capped so one broad query can't flood the context.
const MAX_SEARCH_LOADS: usize = 5;
const NAME_HIT_SCORE: usize = 2;
const DESCRIPTION_HIT_SCORE: usize = 1;
/// Overflow names shown to the model so it can re-search by exact name.
const MAX_OVERFLOW_NAMES: usize = 20;
const SEARCH_NO_MATCH: &str = "No deferred MCP tools matched";
const SEARCH_OVERFLOW_PREFIX: &str = "Also matched but not loaded: ";
/// A nested search loads nothing, so it must not promise a next request that
/// carries the matches.
const SEARCH_HEADER_MODEL: (&str, &str) = ("Loaded", ", callable from your next message:");
const SEARCH_HEADER_NESTED: (&str, &str) = ("Matched", ", callable here by name:");
pub(crate) const SEARCH_EMPTY_QUERY: &str = "query must not be empty";
pub const USAGE_PREFIX: &str = "Usage:";
const PROMPT_ERROR_TOOL: &str = "mcp_prompt";
const MCP_UNAVAILABLE: &str = "MCP not available";

/// Convert internal qualified name (`server.tool`) to wire format (`server__tool`)
/// for LLM provider APIs that reject dots in tool names.
///
/// Lossless: server names can't contain `__` (only alphanumeric + `-`),
/// so the first `__` in the wire name is always the separator boundary.
pub fn wire_tool_name(qualified: &str) -> String {
    qualified.replacen(SEPARATOR, WIRE_SEPARATOR, 1)
}

/// Convert wire format (`server__tool`) back to internal qualified name (`server.tool`).
///
/// Only the first `__` is the separator — tool names may contain underscores.
pub fn internal_tool_name(wire: &str) -> String {
    wire.replacen(WIRE_SEPARATOR, SEPARATOR, 1)
}

/// Shaped like an MCP tool's wire name, whether or not a server publishes it.
pub fn is_wire_name(name: &str) -> bool {
    name.contains(WIRE_SEPARATOR)
}
const MCP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
pub const EXECUTOR_READY_TIMEOUT: Duration = Duration::from_secs(15);
const EXECUTOR_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const EXECUTOR_STATUS_POLL: Duration = Duration::from_millis(50);

pub(crate) fn published_tool_name(server: &str, tool: &str) -> String {
    if server == executor::EXECUTOR_SERVER_NAME {
        tool.to_owned()
    } else {
        format!("{server}{SEPARATOR}{tool}")
    }
}

struct McpToolDef {
    qualified_name: Arc<str>,
    raw_name: String,
    description: String,
    input_schema: Value,
    audience: ToolAudience,
    always_load: bool,
    deferrable: bool,
}

struct McpPromptDef {
    qualified_name: String,
    raw_name: String,
    description: String,
    arguments: Vec<PromptArgument>,
}

impl McpPromptDef {
    fn from_info(server_name: &str, info: Prompt) -> Self {
        Self {
            qualified_name: format!("{server_name}{SEPARATOR}{}", info.name),
            raw_name: info.name,
            description: info.description.unwrap_or_default(),
            arguments: info.arguments.unwrap_or_default(),
        }
    }

    fn to_info(&self, server_name: &str) -> McpPromptInfo {
        McpPromptInfo {
            display_name: format!("{server_name}:{}", self.raw_name),
            qualified_name: self.qualified_name.clone(),
            description: self.description.clone(),
            arguments: self
                .arguments
                .iter()
                .map(|a| McpPromptArg {
                    name: a.name.clone(),
                    description: a.description.clone().unwrap_or_default(),
                    required: a.required.unwrap_or_default(),
                })
                .collect(),
        }
    }
}

struct ServerEntry {
    name: String,
    config: Option<ServerConfig>,
    transport_kind: &'static str,
    origin: PathBuf,
    status: McpServerStatus,
    transport: Option<Arc<dyn McpTransport>>,
    tools: Vec<McpToolDef>,
    prompts: Vec<McpPromptDef>,
    /// True for stdio servers delegated to the executor in split mode.
    /// The brain keeps the entry for UI visibility but never connects locally.
    delegated: bool,
    /// The mcp.toml `enabled` value. Separate from `status` because delegated
    /// entries always show `Disabled` status (the brain never connects).
    config_enabled: bool,
}

impl ServerEntry {
    async fn clear_connection(&mut self) {
        if let Some(old) = self.transport.take() {
            // A live tool call can still be holding an `Arc` to this transport via the
            // `ToolIndex`, so we cannot rely on `Drop` to reap the child in time.
            kill_process_groups(&old.child_pids());
            old.shutdown().await;
        }
        self.tools.clear();
        self.prompts.clear();
    }

    fn populate(&mut self, result: StartResult) {
        let StartResult {
            transport,
            tool_infos,
            prompt_infos,
        } = result;
        let reserved_executor = is_executor(&self.name);
        let server_always_load = self.config.as_ref().is_some_and(|c| c.always_load);
        self.tools = tool_infos
            .into_iter()
            .filter(|info| {
                let valid_name = if reserved_executor {
                    is_valid_executor_tool_name(&info.name)
                } else {
                    config::is_valid_tool_name(&info.name)
                };
                if !valid_name || (reserved_executor && info.name == TOOL_SEARCH_TOOL_NAME) {
                    warn!(tool = %info.name, server = %self.name, "skipping tool with invalid or reserved name");
                    return false;
                }
                // Wire format is server__tool — check total length fits LLM API limits
                let published = published_tool_name(&self.name, &info.name);
                let wire_len = wire_tool_name(&published).len();
                if wire_len > 64 {
                    warn!(
                        tool = %info.name,
                        server = %self.name,
                        wire_len,
                        "skipping tool: wire name exceeds 64 char LLM API limit"
                    );
                    return false;
                }
                true
            })
            .map(|info| {
                let qualified_name = intern(published_tool_name(&self.name, &info.name));
                let audience = tool_audience(&self.name, &qualified_name, &info);
                let (always_load, deferrable) = if reserved_executor {
                    match executor::ExecutorToolPolicy::from_tool(&info) {
                        Ok(Some(policy)) => (policy.always_load, policy.deferrable),
                        _ => (true, false),
                    }
                } else {
                    (server_always_load, true)
                };
                McpToolDef {
                    qualified_name,
                    raw_name: info.name.into_owned(),
                    description: info.description.unwrap_or_default().into_owned(),
                    input_schema: Value::Object(Arc::unwrap_or_clone(info.input_schema)),
                    audience,
                    always_load,
                    deferrable,
                }
            })
            .collect();
        self.tools
            .sort_by(|left, right| left.qualified_name.cmp(&right.qualified_name));
        self.prompts = prompt_infos
            .into_iter()
            .map(|info| McpPromptDef::from_info(&self.name, info))
            .collect();
        self.transport = Some(transport);
        self.status = McpServerStatus::Running;
    }
}

struct McpManagerInner {
    entries: Vec<ServerEntry>,
    generation: u64,
    executor_push: Option<push::ExecutorPush>,
    /// Receiver for `notifications/tools/list_changed` from the executor.
    /// Taken from the executor transport after it connects; refreshed on
    /// reconnect. `None` when not in split mode or before the executor connects.
    tools_changed_rx: Option<broadcast::Receiver<()>>,
}

#[derive(Default)]
struct ToolIndex {
    split: bool,
    tools: HashMap<Arc<str>, ToolRef>,
    prompts: HashMap<String, PromptRef>,
    descriptors: Arc<[ToolDescriptor]>,
    transports: HashMap<Arc<str>, Arc<dyn McpTransport>>,
}

fn is_executor(name: &str) -> bool {
    name == executor::EXECUTOR_SERVER_NAME
}

fn is_executor_core(server: &str, qualified_name: &str) -> bool {
    is_executor(server)
        && !qualified_name.contains(SEPARATOR)
        && !qualified_name.contains(WIRE_SEPARATOR)
}

fn tool_audience(server: &str, qualified_name: &str, info: &Tool) -> ToolAudience {
    if !is_executor(server) {
        return ToolAudience::all();
    }
    match executor::ExecutorToolPolicy::from_tool(info) {
        Ok(Some(policy)) => ToolAudience::from_bits_truncate(policy.audiences),
        Ok(None) if is_executor_core(server, qualified_name) => ToolAudience::MODEL,
        Ok(None) => ToolAudience::all(),
        Err(error) => {
            warn!(tool = %qualified_name, %error, "invalid executor tool audience");
            ToolAudience::empty()
        }
    }
}

fn is_valid_executor_tool_name(name: &str) -> bool {
    config::is_valid_tool_name(name)
        || name.split_once(SEPARATOR).is_some_and(|(server, tool)| {
            is_valid_server_name(server) && config::is_valid_tool_name(tool)
        })
}

/// One published MCP tool. Wire name and search text are derived from
/// `definition` on demand: searches are model-paced and rare, so nothing
/// to cache.
struct ToolDescriptor {
    qualified_name: Arc<str>,
    always_load: bool,
    deferrable: bool,
    executor_core: bool,
    audience: ToolAudience,
    definition: Value,
}

/// Public view of a tool descriptor for re-publishing through another MCP
/// server (the executor exposing downstream stdio servers' tools).
#[derive(Debug, Clone)]
pub struct PublishedTool {
    pub wire_name: String,
    pub description: String,
    pub input_schema: Value,
    pub audience_bits: u8,
    pub always_load: bool,
    pub deferrable: bool,
}

impl ToolDescriptor {
    fn wire_name(&self) -> &str {
        self.definition["name"].as_str().unwrap_or_default()
    }

    fn available_to(&self, audience: ToolAudience, filter: &ToolFilter) -> bool {
        !self.executor_core
            || ((audience == ToolAudience::all() || self.audience.contains(audience))
                && filter.matches(self.wire_name()))
    }
}

struct ToolRef {
    raw_name: String,
    transport: Arc<dyn McpTransport>,
}

struct PromptRef {
    raw_name: String,
    transport: Arc<dyn McpTransport>,
}

#[derive(Clone)]
pub struct McpPromptInfo {
    pub display_name: String,
    pub qualified_name: String,
    pub description: String,
    pub arguments: Vec<McpPromptArg>,
}

#[derive(Clone)]
pub struct McpPromptArg {
    pub name: String,
    pub description: String,
    pub required: bool,
}

impl McpPromptInfo {
    /// A prompt with no descriptions, for callers that only care about its
    /// shape: {arguments} are `(name, required)` in declared order.
    pub fn new(display_name: &str, qualified_name: &str, arguments: &[(&str, bool)]) -> Self {
        Self {
            display_name: display_name.into(),
            qualified_name: qualified_name.into(),
            description: String::new(),
            arguments: arguments
                .iter()
                .map(|&(name, required)| McpPromptArg {
                    name: name.into(),
                    description: String::new(),
                    required,
                })
                .collect(),
        }
    }

    /// `Err` is the usage line naming each required argument {args} left out.
    pub fn resolve(&self, args: &str) -> Result<McpPromptRef, String> {
        let arguments = self.parse_args(args);
        let missing: Vec<_> = self
            .arguments
            .iter()
            .filter(|a| a.required && !arguments.contains_key(&a.name))
            .map(|a| format!("<{}>", a.name))
            .collect();
        if !missing.is_empty() {
            return Err(format!(
                "{USAGE_PREFIX} /{} {}",
                self.display_name,
                missing.join(" ")
            ));
        }
        Ok(McpPromptRef {
            qualified_name: self.qualified_name.clone(),
            arguments,
        })
    }

    /// One word per argument in declared order, and the last one takes the
    /// rest, so a free-form final argument keeps its spaces.
    fn parse_args(&self, args: &str) -> HashMap<String, String> {
        let mut result = HashMap::new();
        let mut remaining = args.trim();
        if remaining.is_empty() || self.arguments.is_empty() {
            return result;
        }
        let last_idx = self.arguments.len() - 1;
        for (i, arg) in self.arguments.iter().enumerate() {
            if remaining.is_empty() {
                break;
            }
            if i == last_idx {
                result.insert(arg.name.clone(), remaining.to_string());
            } else if let Some((word, rest)) = remaining.split_once(char::is_whitespace) {
                result.insert(arg.name.clone(), word.to_string());
                remaining = rest.trim_start();
            } else {
                result.insert(arg.name.clone(), remaining.to_string());
                break;
            }
        }
        result
    }
}

#[derive(Clone, Default)]
pub struct McpSnapshot {
    pub infos: Vec<McpServerInfo>,
    pub prompts: Vec<McpPromptInfo>,
    pub pids: Vec<u32>,
    pub generation: u64,
}

/// Read-only view of the latest published `McpSnapshot`. Handing this out instead of the
/// raw `ArcSwap` keeps outside code from publishing snapshots of its own.
#[derive(Clone)]
pub struct McpSnapshotReader(Arc<ArcSwap<McpSnapshot>>);

impl McpSnapshotReader {
    pub fn empty() -> Self {
        Self::from_snapshot(McpSnapshot::default())
    }

    pub fn from_snapshot(snapshot: McpSnapshot) -> Self {
        Self(Arc::new(ArcSwap::from_pointee(snapshot)))
    }

    pub fn load(&self) -> Guard<Arc<McpSnapshot>> {
        self.0.load()
    }

    pub fn load_full(&self) -> Arc<McpSnapshot> {
        self.0.load_full()
    }
}

pub enum McpCommand {
    Toggle {
        server: String,
        enabled: bool,
    },
    Reconnect {
        server: String,
    },
    /// Drain every running transport and stop the loop. The loop sends `()` on `ack` once
    /// every shutdown has finished, so callers can wait with a timeout.
    Shutdown {
        ack: oneshot::Sender<()>,
    },
}

#[derive(Clone)]
pub struct McpHandle {
    cmd_tx: UnboundedSender<McpCommand>,
    index: Arc<ArcSwap<ToolIndex>>,
    snapshot: Arc<ArcSwap<McpSnapshot>>,
    /// Never changes after startup, so it lives here instead of being
    /// copied into every republished `ToolIndex`.
    defer_tools: usize,
    /// Nothing is ever sent on it. `run` drops the sender once the first
    /// connect pass has published, and that disconnect is the signal.
    ready_rx: watch::Receiver<()>,
}

/// Who keeps a deferred definition out of the model's context until it is
/// loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolDeferral {
    /// Maki: a loaded tool joins the array, which rewrites the cached tools
    /// prefix once per load.
    Client,
    /// The API: deferred tools ship with `defer_loading` and a load is a
    /// `tool_reference` in the tool result, so the array stays the same
    /// bytes all session long.
    Native,
}

impl ToolDeferral {
    pub fn for_model(model: &Model) -> Self {
        if model.supports_deferred_tools() {
            Self::Native
        } else {
            Self::Client
        }
    }
}

/// Whether definitions go into a frame being built or one already sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arrival {
    WithFrame,
    Late,
}

/// One session's view of MCP: the shared handle plus the deferred tools
/// this session loaded. Loads are per session, so a subagent's searches
/// never bloat the parent's context.
///
/// A frame builds its array once with `extend_tools` and then only grows it
/// with `append_late_tools`, so the `tool_search` catalog keeps the exact
/// bytes it was first sent with.
#[derive(Clone)]
pub struct McpSession {
    handle: McpHandle,
    loaded: Arc<Mutex<HashSet<Arc<str>>>>,
}

impl std::ops::Deref for McpSession {
    type Target = McpHandle;
    fn deref(&self) -> &McpHandle {
        &self.handle
    }
}

impl McpSession {
    /// `history` seeds the loaded set when resuming: tools the model was
    /// already calling, or a search had loaded, stay declared across
    /// restarts. A pure string scan, so it is safe before servers connect,
    /// and unknown names are inert.
    pub fn new(handle: McpHandle, history: &[Message]) -> Self {
        let loaded = history
            .iter()
            .flat_map(|m| &m.content)
            .flat_map(|block| match block {
                ContentBlock::ToolUse { name, .. } => std::slice::from_ref(name),
                ContentBlock::ToolResult { loaded_tools, .. } => loaded_tools.as_slice(),
                _ => &[],
            })
            .filter(|name| is_wire_name(name))
            .map(|name| internal_tool_name(name).into())
            .collect();
        Self {
            handle,
            loaded: Arc::new(Mutex::new(loaded)),
        }
    }

    /// A view over the same handle with no loads, for a new (sub)session.
    pub fn fresh(&self) -> Self {
        Self::new(self.handle.clone(), &[])
    }

    /// Append a frame's MCP definitions: `always_load` tools in full, the rest
    /// deferred behind one `tool_search` catalog of names. Names already in
    /// the array are skipped.
    pub fn extend_tools(&self, tools: &mut Value, deferral: ToolDeferral) {
        self.extend_tools_filtered(tools, deferral, ToolAudience::all(), &ToolFilter::All);
    }

    pub fn extend_tools_filtered(
        &self,
        tools: &mut Value,
        deferral: ToolDeferral,
        audience: ToolAudience,
        filter: &ToolFilter,
    ) {
        self.add_missing(tools, deferral, Arrival::WithFrame, audience, filter);
    }

    /// Adds published tools the frame's array lacks, after everything it has,
    /// so every request stays a prefix of the next. Nothing is ever removed,
    /// and a tool whose server went away fails at dispatch.
    pub fn append_late_tools(&self, tools: &mut Value, deferral: ToolDeferral) {
        self.append_late_tools_filtered(tools, deferral, ToolAudience::all(), &ToolFilter::All);
    }

    pub fn append_late_tools_filtered(
        &self,
        tools: &mut Value,
        deferral: ToolDeferral,
        audience: ToolAudience,
        filter: &ToolFilter,
    ) {
        self.add_missing(tools, deferral, Arrival::Late, audience, filter);
    }

    /// The one place MCP definitions enter a tool array, so a frame grows by
    /// the same rules it was built with.
    ///
    /// The `defer_tools` threshold is measured against the full index, not
    /// what's left deferred, so loading tools mid-session can never flip the
    /// remainder into the context. Servers that connect later push it over
    /// just the same, and then `tool_search` joins with them. Native deferral
    /// ignores it and always ships `tool_search`, so a late server can join
    /// as deferred entries, the only addition that keeps the cache and the
    /// thinking bound to the prefix. A late `always_load` tool joins that way
    /// too: in full it would cost both.
    fn add_missing(
        &self,
        tools: &mut Value,
        deferral: ToolDeferral,
        arrival: Arrival,
        audience: ToolAudience,
        filter: &ToolFilter,
    ) {
        let Some(arr) = tools.as_array_mut() else {
            debug_assert!(false, "tools must be a JSON array");
            return;
        };
        let existing = wire_names(arr);
        let searchable = existing.contains(TOOL_SEARCH_TOOL_NAME);
        let idx = self.handle.index.load();
        let defer = self.deferring(&idx, deferral);
        let loaded = self.lock_loaded();
        let mut cataloged: Vec<&ToolDescriptor> = Vec::new();
        for d in idx
            .descriptors
            .iter()
            .filter(|d| d.available_to(audience, filter))
            .filter(|d| !existing.contains(d.wire_name()))
        {
            let eager = !d.deferrable
                || (d.always_load
                    && !(arrival == Arrival::Late && deferral == ToolDeferral::Native));
            if !defer || eager {
                arr.push(d.definition.clone());
                continue;
            }
            match deferral {
                ToolDeferral::Client if loaded.contains(&*d.qualified_name) => {
                    arr.push(d.definition.clone());
                }
                ToolDeferral::Client => cataloged.push(d),
                ToolDeferral::Native => {
                    arr.push(natively_deferred(d));
                    cataloged.push(d);
                }
            }
        }
        drop(loaded);
        let wants_search = defer && (!cataloged.is_empty() || deferral == ToolDeferral::Native);
        match (wants_search, searchable, arrival) {
            (true, false, _) => arr.push(tool_search_definition(&cataloged)),
            (true, true, Arrival::WithFrame) => warn!(
                deferred = cataloged.len(),
                "a tool named {TOOL_SEARCH_TOOL_NAME} already exists; deferred MCP tools stay hidden"
            ),
            _ => {}
        }
    }

    /// Native deferral ignores the threshold, see [`Self::add_missing`].
    fn deferring(&self, idx: &ToolIndex, deferral: ToolDeferral) -> bool {
        let executor_only = !idx.descriptors.is_empty()
            && idx
                .descriptors
                .iter()
                .all(|descriptor| !descriptor.deferrable);
        (deferral == ToolDeferral::Native && !executor_only)
            || idx
                .descriptors
                .iter()
                .filter(|d| d.deferrable && !d.always_load)
                .count()
                > self.handle.defer_tools
    }

    /// The one writer of the loaded set. Returns the wire names for the
    /// caller's tool result, so the load is in history for a native replay
    /// and a resume. A nested call has no result in history to replay, so
    /// loading from one would leave a resumed session with a different
    /// tool array than the live one.
    fn load<'d>(
        &self,
        hits: impl IntoIterator<Item = &'d ToolDescriptor>,
        origin: CallOrigin,
    ) -> Vec<String> {
        if !origin.is_model() {
            return Vec::new();
        }
        let mut loaded = self.lock_loaded();
        hits.into_iter()
            .map(|d| {
                loaded.insert(Arc::clone(&d.qualified_name));
                d.wire_name().to_owned()
            })
            .collect()
    }

    /// Rank deferred tools against `query` keywords (exact name first, then
    /// name hits over description hits). A model-originated search loads the
    /// top `MAX_SEARCH_LOADS` and names them in `loaded_tools`; a nested one
    /// only reports the names, which the sandbox can already call.
    pub fn search_tools(
        &self,
        query: &str,
        origin: CallOrigin,
        deferral: ToolDeferral,
    ) -> Result<TextOutput, String> {
        self.search_tools_filtered(
            query,
            origin,
            deferral,
            ToolAudience::all(),
            &ToolFilter::All,
        )
    }

    pub fn search_tools_filtered(
        &self,
        query: &str,
        origin: CallOrigin,
        deferral: ToolDeferral,
        audience: ToolAudience,
        filter: &ToolFilter,
    ) -> Result<TextOutput, String> {
        let q = query.trim().to_lowercase();
        let tokens: Vec<&str> = q
            .split(|c: char| !c.is_alphanumeric())
            .filter(|t| !t.is_empty())
            .collect();
        if tokens.is_empty() {
            return Err(SEARCH_EMPTY_QUERY.into());
        }
        let idx = self.handle.index.load();
        let mut matches: Vec<(bool, usize, &ToolDescriptor)> = idx
            .descriptors
            .iter()
            .filter(|d| loadable(d, deferral))
            .filter(|d| d.available_to(audience, filter))
            .filter_map(|d| {
                let name = d.wire_name().to_lowercase();
                let haystack = build_haystack(&d.definition);
                // The catalog shows bare tool names, so exact match must
                // accept both `server__tool` and `tool`.
                let exact = name == q
                    || d.qualified_name
                        .split_once(SEPARATOR)
                        .is_some_and(|(_, raw)| raw.eq_ignore_ascii_case(&q));
                let score: usize = tokens
                    .iter()
                    .map(|t| {
                        if name.contains(t) {
                            NAME_HIT_SCORE
                        } else if haystack.contains(t) {
                            DESCRIPTION_HIT_SCORE
                        } else {
                            0
                        }
                    })
                    .sum();
                (exact || score > 0).then_some((exact, score, d))
            })
            .collect();
        matches.sort_by(|a, b| {
            (b.0, b.1)
                .cmp(&(a.0, a.1))
                .then_with(|| a.2.wire_name().cmp(b.2.wire_name()))
        });
        let (hits, overflow) = matches.split_at(matches.len().min(MAX_SEARCH_LOADS));
        let loaded_tools = self.load(hits.iter().map(|(_, _, d)| *d), origin);
        info!(
            query = %q,
            hits = hits.len(),
            overflow = overflow.len(),
            origin = ?origin,
            "MCP tool search"
        );
        if hits.is_empty() {
            return Ok(format!(
                "{SEARCH_NO_MATCH} '{query}'. Try other keywords or an exact name from the catalog."
            )
            .into());
        }
        let plural = if hits.len() == 1 { "tool" } else { "tools" };
        let (verb, tail) = if origin.is_model() {
            SEARCH_HEADER_MODEL
        } else {
            SEARCH_HEADER_NESTED
        };
        let mut out = format!("{verb} {} {plural}{tail}", hits.len());
        for (_, _, d) in hits {
            out.push_str(&format!("\n- `{}`", d.wire_name()));
        }
        if !overflow.is_empty() {
            let shown = overflow.len().min(MAX_OVERFLOW_NAMES);
            let names: Vec<String> = overflow[..shown]
                .iter()
                .map(|(_, _, d)| format!("`{}`", d.wire_name()))
                .collect();
            out.push_str(&format!("\n{SEARCH_OVERFLOW_PREFIX}{}", names.join(", ")));
            if overflow.len() > shown {
                out.push_str(&format!(" and {} more", overflow.len() - shown));
            }
            out.push_str(". Search an exact tool name to load it.");
        }
        Ok(TextOutput {
            loaded_tools,
            ..out.into()
        })
    }

    /// Every published tool's wire name, deferred ones included. Whoever
    /// enumerates callable names has to see past the `tool_search` catalog that
    /// `extend_tools` hides deferred tools behind.
    pub fn is_executor_split(&self) -> bool {
        self.handle.index.load().split
    }

    pub fn wire_names(&self) -> Vec<String> {
        self.wire_names_filtered(ToolAudience::all(), &ToolFilter::All)
    }

    pub fn wire_names_filtered(&self, audience: ToolAudience, filter: &ToolFilter) -> Vec<String> {
        self.handle
            .index
            .load()
            .descriptors
            .iter()
            .filter(|d| d.available_to(audience, filter))
            .map(|d| d.wire_name().to_owned())
            .collect()
    }

    pub fn executor_tool_allowed(
        &self,
        qualified_name: &str,
        audience: ToolAudience,
        filter: &ToolFilter,
    ) -> bool {
        self.handle
            .index
            .load()
            .descriptors
            .iter()
            .find(|d| d.qualified_name.as_ref() == qualified_name)
            .is_none_or(|d| d.available_to(audience, filter))
    }

    pub fn is_executor_core_tool(&self, qualified_name: &str) -> bool {
        self.handle
            .index
            .load()
            .descriptors
            .iter()
            .any(|d| d.qualified_name.as_ref() == qualified_name && d.executor_core)
    }

    /// A deferred tool the model calls straight from the catalog is loaded
    /// like a search hit. Empty for a tool that is not deferred, so its
    /// result stays verbatim.
    pub fn load_called(
        &self,
        qualified_name: &str,
        origin: CallOrigin,
        deferral: ToolDeferral,
    ) -> Vec<String> {
        let idx = self.handle.index.load();
        if !self.deferring(&idx, deferral) {
            return Vec::new();
        }
        let hit = idx
            .descriptors
            .iter()
            .find(|d| loadable(d, deferral) && &*d.qualified_name == qualified_name);
        self.load(hit, origin)
    }

    fn lock_loaded(&self) -> std::sync::MutexGuard<'_, HashSet<Arc<str>>> {
        self.loaded.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Native deferral can hold an `always_load` tool back (see
/// [`McpSession::add_missing`]), so it must stay loadable there. Loading one
/// that went out in full is harmless: the API is only referenced names the
/// request still defers.
fn loadable(d: &ToolDescriptor, deferral: ToolDeferral) -> bool {
    d.deferrable && (!d.always_load || deferral == ToolDeferral::Native)
}

impl McpHandle {
    pub fn send(&self, cmd: McpCommand) {
        if let Err(e) = self.cmd_tx.send(cmd) {
            warn!(error = %e, "MCP command loop is gone");
        }
    }

    /// Resolves once every enabled server has connected or failed. Await it
    /// before building a request's tool list, or an early prompt ships without
    /// the MCP tools.
    pub async fn ready(&self) {
        let _ = self.ready_rx.clone().changed().await;
    }

    pub fn reader(&self) -> McpSnapshotReader {
        McpSnapshotReader(Arc::clone(&self.snapshot))
    }

    /// Where wire names (`server__tool`, what providers send) and internal names
    /// (`server.tool`, what the index holds) meet. Returns the index's qualified
    /// name every other MCP entry point takes, or `None` when no server publishes
    /// it. Deferred tools resolve too: hidden from the tool array is not the same
    /// as uncallable.
    pub fn resolve(&self, name: &str) -> Option<Arc<str>> {
        let index = self.index.load();
        let interned = |n: &str| index.tools.get_key_value(n).map(|(k, _)| Arc::clone(k));
        interned(name).or_else(|| {
            is_wire_name(name)
                .then(|| interned(&internal_tool_name(name)))
                .flatten()
        })
    }

    /// Returns the data needed to re-publish this manager's tools through
    /// another MCP server. Used by the executor to expose downstream stdio
    /// servers' tools through its own tools/list endpoint.
    pub fn published_tools(&self) -> Vec<PublishedTool> {
        let index = self.index.load();
        index
            .descriptors
            .iter()
            .map(|d| PublishedTool {
                wire_name: d.wire_name().to_owned(),
                description: d.definition["description"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                input_schema: d.definition["input_schema"].clone(),
                audience_bits: d.audience.bits(),
                always_load: d.always_load,
                deferrable: d.deferrable,
            })
            .collect()
    }

    pub async fn call_tool(
        &self,
        qualified_name: &str,
        args: &Value,
    ) -> Result<ToolReply, McpError> {
        let (raw_name, transport) = {
            let idx = self.index.load();
            let Some(t) = idx.tools.get(qualified_name) else {
                return Err(McpError::UnknownTool {
                    name: qualified_name.into(),
                });
            };
            (t.raw_name.clone(), Arc::clone(&t.transport))
        };
        transport.call_tool(&raw_name, args).await
    }

    /// Executor kernels carry conversation and output policy in maki.call.
    /// Delegated server tools retain the ordinary server.tool route and shape.
    pub async fn call_routed_tool(
        &self,
        qualified_name: &str,
        args: &Value,
        call: RoutedToolCall,
    ) -> Result<ToolReply, McpError> {
        let (raw_name, transport) = {
            let idx = self.index.load();
            let Some(route) = idx.tools.get(qualified_name) else {
                return Err(McpError::UnknownTool {
                    name: qualified_name.into(),
                });
            };
            (route.raw_name.clone(), Arc::clone(&route.transport))
        };
        transport.call_tool_with_route(&raw_name, args, call).await
    }

    /// A frontend opts into only the standard logging messages that carry the
    /// dedicated `{ "flash": "text" }` data object. Nothing is backlogged.
    pub fn subscribe_flash(&self, server: &str) -> Option<FlashSubscription> {
        self.index
            .load()
            .transports
            .get(server)?
            .notification_hub()
            .map(|hub| hub.subscribe_flash())
    }

    pub fn watch_logs(&self, server: &str) -> Option<LogSubscription> {
        self.index.load().transports.get(server)?.watch_logs()
    }

    pub fn notification_generation(&self, server: &str) -> Option<NotificationGeneration> {
        let hub = self
            .index
            .load()
            .transports
            .get(server)?
            .notification_hub()?;
        Some(hub.generation())
    }

    pub fn watch_notifications(
        &self,
        server: &str,
        logs: bool,
    ) -> Option<NotificationSubscriptions> {
        let hub = self
            .index
            .load()
            .transports
            .get(server)?
            .notification_hub()?;
        Some(NotificationSubscriptions::new(hub, logs))
    }

    pub async fn get_prompt(
        &self,
        qualified_name: &str,
        arguments: &HashMap<String, String>,
    ) -> Result<Vec<PromptMessage>, McpError> {
        let (raw_name, transport) = {
            let idx = self.index.load();
            let Some(p) = idx.prompts.get(qualified_name) else {
                return Err(McpError::UnknownPrompt {
                    name: qualified_name.into(),
                });
            };
            (p.raw_name.clone(), Arc::clone(&p.transport))
        };
        transport.get_prompt(&raw_name, arguments).await
    }

    /// What `prompt` expands to, sent ahead of the user's message. A failure is
    /// the run's error, as for any tool.
    pub async fn prompt_preamble(
        mcp: Option<&Self>,
        prompt: &McpPromptRef,
    ) -> Result<Vec<Message>, AgentError> {
        let prompt_error = |message: String| AgentError::Tool {
            tool: PROMPT_ERROR_TOOL.into(),
            message,
        };
        let mcp = mcp.ok_or_else(|| prompt_error(MCP_UNAVAILABLE.into()))?;
        let messages = mcp
            .get_prompt(&prompt.qualified_name, &prompt.arguments)
            .await
            .map_err(|e| prompt_error(e.to_string()))?;
        Ok(messages
            .into_iter()
            .map(|PromptMessage { role, text }| match role {
                PromptRole::Assistant => Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text { text }],
                    ..Default::default()
                },
                PromptRole::User => Message::user(text),
            })
            .collect())
    }

    fn server_transport(&self, server: &str) -> Result<Arc<dyn McpTransport>, McpError> {
        self.index
            .load()
            .transports
            .get(server)
            .cloned()
            .ok_or_else(|| McpError::UnknownServer {
                name: server.into(),
            })
    }

    pub async fn list_resources(&self, server: &str) -> Result<Vec<Resource>, McpError> {
        let listed = self.server_transport(server)?.list_resources().await;
        match listed {
            Err(McpError::RpcError { code, .. })
                if code == i64::from(ErrorCode::METHOD_NOT_FOUND.0) =>
            {
                Ok(Vec::new())
            }
            listed => listed,
        }
    }

    pub async fn read_resource(
        &self,
        server: &str,
        uri: &str,
    ) -> Result<Vec<ResourceContents>, McpError> {
        self.server_transport(server)?.read_resource(uri).await
    }

    pub async fn shutdown(&self) {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.send(McpCommand::Shutdown { ack: ack_tx });
        if timeout(MCP_SHUTDOWN_TIMEOUT, ack_rx).await.is_err() {
            warn!("MCP shutdown timed out after {MCP_SHUTDOWN_TIMEOUT:?}");
        }
    }

    /// Handle whose command loop is whatever the caller does with `cmd_rx`,
    /// so a test can hold a `Shutdown` unacked and observe a wedged teardown.
    #[cfg(test)]
    pub(crate) fn for_test(cmd_tx: UnboundedSender<McpCommand>) -> Self {
        Self {
            cmd_tx,
            index: Arc::new(ArcSwap::from_pointee(ToolIndex::default())),
            snapshot: Arc::new(ArcSwap::from_pointee(McpSnapshot::default())),
            defer_tools: 0,
            ready_rx: watch::channel(()).1,
        }
    }
}

/// Returns as soon as the config is read, so nothing with a screen waits on a
/// slow `initialize`. Await `McpHandle::ready` before touching the tool index.
pub async fn start(
    cwd: &Path,
    project_config: ProjectConfig,
) -> (Option<McpHandle>, McpConfigErrors) {
    tracing::info!(cwd = %cwd.display(), "starting MCP");
    let cwd = cwd.to_owned();
    let (config, config_errors) = blocking(move || load_config(&cwd, project_config)).await;
    (start_with_config(config, false), config_errors)
}

/// `start` for callers with no frame to protect, who want the tools up front.
pub async fn start_connected(
    cwd: &Path,
    project_config: ProjectConfig,
) -> (Option<McpHandle>, McpConfigErrors) {
    let (handle, config_errors) = start(cwd, project_config).await;
    if let Some(handle) = &handle {
        handle.ready().await;
    }
    (handle, config_errors)
}

/// Resolves split selection and builds the exact state the executor will load.
/// An override replaces the reserved configured transport rather than merely
/// selecting a different probe target.
pub fn split_declaration(
    cwd: &Path,
    config: &Config,
    project_config: &ProjectConfig,
    cli_socket: Option<PathBuf>,
) -> Result<Option<(PathBuf, push::ExecutorPush)>, McpError> {
    let (mut mcp, _) = load_config(cwd, project_config.clone());
    let Some(socket) = prepare_executor_socket(&mut mcp, cli_socket)? else {
        return Ok(None);
    };
    let mut push = push::build(config, project_config.is_trusted())?;
    push.mcp_servers = push::build_mcp_servers(&mcp)?;
    let mut mcp_origins: Vec<String> = mcp
        .origins
        .iter()
        .map(|(name, path)| format!("{name}={}", path.display()))
        .collect();
    mcp_origins.sort();
    let option_names: Vec<&str> = push.options.keys().map(String::as_str).collect();
    info!(
        socket = %socket.display(),
        builtins = ?push.builtins,
        options = ?option_names,
        plugins = ?push.plugins.iter().map(|plugin| &plugin.name).collect::<Vec<_>>(),
        mcp_origins = ?mcp_origins,
        trusted = push.trusted,
        "executor split configured"
    );
    Ok(Some((socket, push)))
}

/// The enabled configured executor socket, without applying an override.
pub fn executor_socket(config: &McpConfig) -> Option<PathBuf> {
    let entry = config.mcp.get(EXECUTOR_SERVER_NAME)?;
    if !entry.enabled {
        return None;
    }
    match &entry.transport {
        RawTransport::Socket { path } => Some(expand_tilde(path)),
        _ => None,
    }
}

/// Explicit per-invocation selection wins over the configured reserved entry.
pub fn executor_socket_path(override_path: Option<PathBuf>, config: &McpConfig) -> Option<PathBuf> {
    override_path
        .map(|path| expand_tilde(&path))
        .or_else(|| executor_socket(config))
}

/// Bounded, configuration-free executor connection used before session resume.
/// It deliberately sends neither an executor generation nor subscriptions.
pub async fn probe_executor_workspace(path: &Path) -> Result<String, String> {
    let socket = expand_tilde(path);
    let config = ServerConfig {
        name: EXECUTOR_SERVER_NAME.into(),
        timeout: EXECUTOR_PROBE_TIMEOUT,
        startup_timeout: EXECUTOR_PROBE_TIMEOUT,
        always_load: true,
        transport: Transport::Socket {
            path: socket.clone(),
        },
    };
    let connection = transport::connect(&config, None)
        .await
        .map_err(|error| format!("executor at {} did not answer: {error}", socket.display()))?;
    let result = connection.workspace().await.map_err(|error| {
        format!(
            "executor workspace probe at {} failed: {error}",
            socket.display()
        )
    });
    connection.shutdown().await;
    result
}

/// Waits for the published Running state, not merely the manager's global
/// readiness signal, which may still describe a failed executor.
pub async fn executor_ready(handle: &McpHandle, bounded_timeout: Duration) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + bounded_timeout;
    loop {
        let snapshot = handle.reader().load_full();
        let entry = snapshot
            .infos
            .iter()
            .find(|info| info.name == EXECUTOR_SERVER_NAME);
        match entry.map(|info| &info.status) {
            Some(McpServerStatus::Running)
                if handle
                    .index
                    .load()
                    .transports
                    .contains_key(EXECUTOR_SERVER_NAME) =>
            {
                return Ok(());
            }
            Some(McpServerStatus::Failed(reason)) => {
                return Err(format!("executor connection failed: {reason}"));
            }
            Some(McpServerStatus::NeedsAuth { .. }) => {
                return Err("executor socket unexpectedly requested authentication".into());
            }
            Some(McpServerStatus::Disabled) => {
                return Err("executor is disabled".into());
            }
            Some(McpServerStatus::Running | McpServerStatus::Connecting) | None => {}
        }
        let statuses = snapshot
            .infos
            .iter()
            .map(|info| format!("{}: {:?}", info.name, info.status))
            .collect::<Vec<_>>()
            .join(", ");
        drop(snapshot);
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!(
                "executor did not become ready within {bounded_timeout:?}; MCP status: {statuses}"
            ));
        }
        sleep(EXECUTOR_STATUS_POLL.min(deadline - now)).await;
    }
}

/// Starts the brain side of a declared split. HTTP/OAuth servers remain owned
/// by the brain; stdio servers are marked as delegated to the executor.
pub async fn start_brain(
    cwd: &Path,
    project_config: ProjectConfig,
    push: Option<push::ExecutorPush>,
    socket_override: Option<PathBuf>,
) -> Result<(Option<McpHandle>, McpConfigErrors), McpError> {
    let cwd = cwd.to_owned();
    let (mut config, errors) = spawn_blocking(move || load_config(&cwd, project_config))
        .await
        .expect("MCP config load panicked");
    let Some(_) = prepare_executor_socket(&mut config, socket_override)? else {
        return Ok((start_with_config(config, false), errors));
    };
    if let Some(entry) = config.mcp.get_mut(EXECUTOR_SERVER_NAME) {
        entry.always_load = true;
    }
    config.executor_push = push;
    Ok((start_with_config(config, true), errors))
}

/// `start_connected` semantics for ordinary servers, with an executor failure
/// kept fatal instead of silently degrading to a tool-only brain.
pub async fn start_connected_split(
    cwd: &Path,
    project_config: ProjectConfig,
    split: Option<(PathBuf, push::ExecutorPush)>,
) -> Result<(Option<McpHandle>, McpConfigErrors), String> {
    let Some((socket, push)) = split else {
        return Ok(start_connected(cwd, project_config).await);
    };
    let (handle, errors) = start_brain(cwd, project_config, Some(push), Some(socket))
        .await
        .map_err(|error| error.to_string())?;
    let Some(handle) = handle else {
        return Err("split mode is enabled but the executor was not configured".into());
    };
    if let Err(error) = executor_ready(&handle, EXECUTOR_READY_TIMEOUT).await {
        handle.shutdown().await;
        return Err(error);
    }
    handle.ready().await;
    Ok((Some(handle), errors))
}

/// `start` plus servers declared at runtime. `mcp.toml` wins on name, so a
/// runtime server can never swap out the credentials the user configured or
/// revive one they disabled.
pub async fn start_with_extra(
    cwd: &Path,
    project_config: ProjectConfig,
    extra: Vec<(String, RawTransport)>,
) -> (Option<McpHandle>, McpConfigErrors) {
    let owned_cwd = cwd.to_owned();
    let (mut config, config_errors) =
        blocking(move || load_config(&owned_cwd, project_config)).await;
    for (name, transport) in extra {
        match config.mcp.entry(name) {
            Entry::Vacant(slot) => {
                slot.insert(RawServerConfig::runtime(transport));
            }
            Entry::Occupied(slot) => {
                warn!(server = slot.key(), "runtime MCP server already configured");
            }
        }
    }
    (start_with_config(config, false), config_errors)
}

pub fn start_with_config(config: McpConfig, split_mode: bool) -> Option<McpHandle> {
    if config.is_empty() {
        tracing::info!("no MCP servers configured, skipping");
        return None;
    }

    let defer_tools = config.defer_tools.unwrap_or(DEFAULT_DEFER_TOOLS);
    let inner = parse_entries(config, split_mode);

    let snapshot = Arc::new(ArcSwap::from_pointee(McpSnapshot::default()));
    let index: Arc<ArcSwap<ToolIndex>> = Arc::new(ArcSwap::from_pointee(ToolIndex::default()));
    publish(&inner, &index, &snapshot);

    let (cmd_tx, cmd_rx) = unbounded_channel();
    let (ready_tx, ready_rx) = watch::channel(());
    let handle = McpHandle {
        cmd_tx,
        index: Arc::clone(&index),
        snapshot: Arc::clone(&snapshot),
        defer_tools,
        ready_rx,
    };

    info!(total = inner.entries.len(), "MCP servers connecting");

    tokio::spawn(run(inner, index, snapshot, cmd_rx, ready_tx));
    Some(handle)
}

/// Connect results ride the same loop as commands, so a `Shutdown` arriving
/// mid-connect never waits for a slow `initialize`.
enum Step {
    Connected(usize, Result<StartResult, McpError>),
    Command(McpCommand),
    /// The executor sent `notifications/tools/list_changed`.
    ToolsChanged,
    /// Every handle is gone.
    Closed,
}

async fn run(
    mut inner: McpManagerInner,
    index: Arc<ArcSwap<ToolIndex>>,
    snapshot: Arc<ArcSwap<McpSnapshot>>,
    mut cmd_rx: UnboundedReceiver<McpCommand>,
    ready_tx: watch::Sender<()>,
) {
    let (connected_tx, mut connected_rx) = unbounded_channel();
    // Held: dropping the set aborts a pending connect, which drops the
    // transport it owns and kills the child process group it just spawned.
    let connects = spawn_connects(&inner, connected_tx);
    let mut ready = Some(ready_tx);

    let mut ack: Option<oneshot::Sender<()>> = None;
    loop {
        release_ready(&inner, &mut ready);
        // Take the tools-changed receiver out of `inner` so the select can
        // borrow it without conflicting with the command-handling branches.
        let mut tools_changed_rx = inner.tools_changed_rx.take();
        // A connect result that lands as the last command handle goes must
        // still be recorded, so the transport it carries is not dropped.
        let step = tokio::select! {
            biased;
            connected = async {
                match connected_rx.recv().await {
                    Some((i, result)) => Step::Connected(i, result),
                    // Every connect landed, so only commands wake us now.
                    None => pending().await,
                }
            } => connected,
            cmd = cmd_rx.recv() => cmd.map_or(Step::Closed, Step::Command),
            _ = async {
                match &mut tools_changed_rx {
                    Some(rx) => match rx.recv().await {
                        Ok(()) | Err(broadcast::error::RecvError::Lagged(_)) => Some(()),
                        Err(broadcast::error::RecvError::Closed) => None,
                    },
                    None => pending().await,
                }
            }, if tools_changed_rx.is_some() => Step::ToolsChanged,
        };
        inner.tools_changed_rx = tools_changed_rx;

        match step {
            Step::Connected(i, result) => {
                // A toggle or reconnect that ran mid-connect owns the entry
                // now, so a late result must not resurrect it. Dropping it
                // kills the transport it carries.
                if inner.entries[i].status == McpServerStatus::Connecting {
                    let _ = apply_start_result(&mut inner.entries[i], result, "start");
                    // Subscribe to tools/list_changed from the executor.
                    if inner.entries[i].name == EXECUTOR_SERVER_NAME {
                        inner.tools_changed_rx = inner.entries[i]
                            .transport
                            .as_ref()
                            .and_then(|t| t.take_tools_changed_rx());
                    }
                }
            }
            Step::ToolsChanged => {
                // The executor's downstream tool set changed; re-list.
                // refresh_server installs a new transport and updates
                // inner.tools_changed_rx with its receiver.
                if let Err(e) = refresh_server(&mut inner, EXECUTOR_SERVER_NAME).await {
                    warn!(error = %e, "failed to refresh executor after tools/list_changed");
                }
            }
            Step::Command(McpCommand::Toggle { server, enabled }) => {
                handle_toggle(&mut inner, &server, enabled).await;
            }
            Step::Command(McpCommand::Reconnect { server }) => {
                handle_reconnect(&mut inner, &server).await;
            }
            Step::Command(McpCommand::Shutdown { ack: tx }) => {
                ack = Some(tx);
                break;
            }
            Step::Closed => break,
        }
        inner.generation += 1;
        publish(&inner, &index, &snapshot);
    }
    drop(connects);
    shutdown_all(&mut inner).await;
    inner.generation += 1;
    publish(&inner, &index, &snapshot);
    if let Some(tx) = ack {
        let _ = tx.send(());
    }
}

/// Nothing left in `Connecting` means every server landed and the last publish
/// already carried its tools, so waiters can go.
fn release_ready(inner: &McpManagerInner, ready: &mut Option<watch::Sender<()>>) {
    if ready.is_none()
        || inner
            .entries
            .iter()
            .any(|e| e.status == McpServerStatus::Connecting)
    {
        return;
    }
    drop(ready.take());
    info!(
        running = inner
            .entries
            .iter()
            .filter(|e| e.transport.is_some())
            .count(),
        total = inner.entries.len(),
        "MCP servers initialized"
    );
}

/// Sends the current set of enabled stdio servers to the executor, replacing
/// its downstream configuration. Used for dynamic toggling in split mode.
async fn push_downstream_update(inner: &McpManagerInner) -> Result<(), McpError> {
    let Some(executor_entry) = inner
        .entries
        .iter()
        .find(|e| e.name == EXECUTOR_SERVER_NAME)
    else {
        return Ok(());
    };
    let Some(transport) = executor_entry.transport.as_ref() else {
        return Ok(());
    };

    let mut servers = Vec::new();
    for entry in &inner.entries {
        if entry.name == EXECUTOR_SERVER_NAME || !entry.config_enabled {
            continue;
        }
        let Some(config) = entry.config.as_ref() else {
            continue;
        };
        let Transport::Stdio {
            program,
            args,
            environment,
        } = &config.transport
        else {
            continue;
        };
        let mut command = vec![program.clone()];
        command.extend(args.iter().cloned());
        servers.push(push::StdioServerPush {
            name: entry.name.clone(),
            command,
            environment: environment
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            enabled: entry.config_enabled,
            timeout_ms: config.timeout.as_millis() as u64,
            startup_timeout_ms: Some(config.startup_timeout.as_millis() as u64),
            always_load: config.always_load,
        });
    }
    servers.sort_by(|a, b| a.name.cmp(&b.name));

    transport.update_downstream(servers).await
}

async fn handle_toggle(inner: &mut McpManagerInner, server_name: &str, enabled: bool) {
    let is_delegated = inner
        .entries
        .iter()
        .find(|e| e.name == server_name)
        .is_some_and(|e| e.delegated);

    if server_name != executor::EXECUTOR_SERVER_NAME
        && let Some(path) = inner
            .entries
            .iter()
            .find(|e| e.name == server_name)
            .map(|e| e.origin.clone())
            .filter(|path| !path.as_os_str().is_empty())
    {
        let name = server_name.to_owned();
        if let Err(e) = spawn_blocking(move || config::persist_enabled(&path, &name, enabled))
            .await
            .unwrap_or_else(|e| Err(McpError::Config(e.to_string())))
        {
            warn!(error = %e, server = %server_name, "failed to persist MCP toggle");
        }
    }

    // Update the tracked config enabled state and status.
    if let Some(entry) = inner.entries.iter_mut().find(|e| e.name == server_name) {
        entry.config_enabled = enabled;
        if entry.delegated {
            entry.status = if enabled {
                McpServerStatus::Running
            } else {
                McpServerStatus::Disabled
            };
        }
    }

    if is_delegated {
        // Delegated stdio servers are managed by the executor. Push the
        // updated downstream configuration instead of connecting locally.
        // The executor sends tools/list_changed; the brain refreshes via
        // the NotificationHub subscription in the run loop.
        if let Err(e) = push_downstream_update(inner).await {
            warn!(server = %server_name, error = %e, "failed to push downstream update");
        }
    } else if enabled {
        if let Err(e) = refresh_server(inner, server_name).await {
            warn!(server = %server_name, error = %e, "MCP server refresh failed");
        }
    } else if let Some(entry) = inner.entries.iter_mut().find(|e| e.name == server_name) {
        entry.clear_connection().await;
        entry.status = McpServerStatus::Disabled;
    }

    info!(server = server_name, enabled, "MCP toggle complete");
}

/// Restart the server with its stored config. Fresh OAuth tokens are picked up
/// from storage by the transport, so no credentials travel through the command.
async fn handle_reconnect(inner: &mut McpManagerInner, server_name: &str) {
    let Some(entry) = inner.entries.iter().find(|e| e.name == server_name) else {
        warn!(server = server_name, "reconnect for unknown server");
        return;
    };
    if entry.delegated {
        // Delegated servers restart via the executor's downstream manager.
        // The executor sends tools/list_changed; the run loop refreshes.
        if !entry.config_enabled {
            info!(
                server = server_name,
                "ignoring reconnect for disabled delegated server"
            );
            return;
        }
        if let Err(e) = push_downstream_update(inner).await {
            warn!(server = %server_name, error = %e, "failed to push downstream update");
        }
        info!(server = server_name, "delegated MCP reconnect complete");
        return;
    }
    if entry.status == McpServerStatus::Disabled {
        info!(
            server = server_name,
            "ignoring reconnect for disabled server"
        );
        return;
    }
    if let Err(e) = refresh_server(inner, server_name).await {
        warn!(server = %server_name, error = %e, "reconnect failed");
    }
    info!(server = server_name, "MCP reconnect complete");
}

async fn shutdown_all(inner: &mut McpManagerInner) {
    for entry in &mut inner.entries {
        entry.clear_connection().await;
        if entry.status != McpServerStatus::Disabled {
            entry.status = McpServerStatus::Failed("shutdown".into());
        }
    }
    info!("MCP command loop shutting down");
}

/// Tear the old transport down and wipe tools/prompts *before* starting the new one. That way
/// a failed start leaves the entry empty instead of holding zombie tool references into a dead
/// transport.
async fn refresh_server(inner: &mut McpManagerInner, server_name: &str) -> Result<(), McpError> {
    let Some(idx) = inner.entries.iter().position(|e| e.name == server_name) else {
        return Err(McpError::Config(format!("unknown server '{server_name}'")));
    };

    let config = inner.entries[idx]
        .config
        .clone()
        .ok_or_else(|| McpError::Config(format!("server '{server_name}' has no config")))?;

    {
        let entry = &mut inner.entries[idx];
        entry.status = McpServerStatus::Connecting;
        entry.clear_connection().await;
    }

    let executor_push = is_executor(&config.name)
        .then_some(inner.executor_push.clone())
        .flatten();
    let result = start_server_with_push(&config, executor_push.as_ref()).await;
    apply_start_result(&mut inner.entries[idx], result, "refresh")?;
    // A refreshed executor transport carries a fresh tools-changed receiver.
    if server_name == EXECUTOR_SERVER_NAME {
        inner.tools_changed_rx = inner.entries[idx]
            .transport
            .as_ref()
            .and_then(|t| t.take_tools_changed_rx());
    }
    info!(
        server = server_name,
        tools = inner.entries[idx].tools.len(),
        "MCP server refreshed"
    );
    Ok(())
}

fn status_from_err(e: &McpError) -> McpServerStatus {
    match e {
        McpError::HttpError {
            status: 401,
            reason,
            ..
        } => McpServerStatus::NeedsAuth {
            url: Some(reason.clone()),
        },
        McpError::OAuthRequired { .. } => McpServerStatus::NeedsAuth { url: None },
        _ => McpServerStatus::Failed(e.to_string()),
    }
}

struct StartResult {
    transport: Arc<dyn McpTransport>,
    tool_infos: Vec<Tool>,
    prompt_infos: Vec<Prompt>,
}

async fn start_server_with_push(
    config: &ServerConfig,
    executor_push: Option<&push::ExecutorPush>,
) -> Result<StartResult, McpError> {
    let storage = maki_storage::StateDir::resolve().ok();
    let connection = transport::connect_with_push(config, storage.as_ref(), executor_push).await?;
    // Asymmetric on purpose: some servers leave `tools` out of their
    // capabilities yet serve tools/list fine, so always ask (fatal only when
    // tools were declared).
    // Prompts only when declared: undeclared endpoints may answer junk,
    // and junk must not take down the server's tools.
    let tool_infos = match connection.list_tools().await {
        Ok(tools) => tools,
        Err(e) if !connection.declares_tools() => {
            warn!(server = config.name, error = %e, "tools/list failed; server declared no tools");
            Vec::new()
        }
        Err(e) => return Err(e),
    };
    let prompt_infos = if connection.declares_prompts() {
        connection.list_prompts().await?
    } else {
        Vec::new()
    };
    info!(
        server = config.name,
        tool_count = tool_infos.len(),
        prompt_count = prompt_infos.len(),
        "MCP server initialized"
    );
    Ok(StartResult {
        transport: Arc::new(connection),
        tool_infos,
        prompt_infos,
    })
}

fn parse_entries(config: McpConfig, split_mode: bool) -> McpManagerInner {
    let executor_push = config.executor_push.clone();
    let origins = config.origins;
    let mut entries = Vec::with_capacity(config.mcp.len());

    for (name, raw) in config.mcp {
        let transport_kind = transport_kind(&raw.transport);
        let origin = origins.get(&name).cloned().unwrap_or_default();
        let disabled = !raw.enabled;
        let delegated = split_mode
            && name != EXECUTOR_SERVER_NAME
            && matches!(raw.transport, RawTransport::Stdio(_));
        let config_enabled = raw.enabled;
        let (config, status) = match parse_server(name.clone(), raw, &origin) {
            Ok(sc) if disabled => (Some(sc), McpServerStatus::Disabled),
            Ok(sc) if delegated => {
                let status = if config_enabled {
                    McpServerStatus::Running
                } else {
                    McpServerStatus::Disabled
                };
                (Some(sc), status)
            }
            Ok(sc) => (Some(sc), McpServerStatus::Connecting),
            Err(e) => {
                warn!(server = %name, error = %e, "invalid MCP server config");
                (None, McpServerStatus::Failed(e.to_string()))
            }
        };
        entries.push(ServerEntry {
            name,
            config,
            transport_kind,
            origin,
            status,
            transport: None,
            tools: Vec::new(),
            prompts: Vec::new(),
            delegated,
            config_enabled,
        });
    }

    // Config maps are unordered; a stable order keeps the tool_search
    // catalog and tools array byte-identical across runs (prompt cache).
    entries.sort_by(|a, b| a.name.cmp(&b.name));

    McpManagerInner {
        entries,
        generation: 0,
        executor_push,
        tools_changed_rx: None,
    }
}

/// One task per enabled server, each reporting back as it lands, so `run`
/// publishes a fast server's tools without waiting for the slowest.
fn spawn_connects(
    inner: &McpManagerInner,
    tx: UnboundedSender<(usize, Result<StartResult, McpError>)>,
) -> JoinSet<()> {
    inner
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| e.status == McpServerStatus::Connecting && !e.delegated)
        .filter_map(|(i, e)| e.config.clone().map(|c| (i, c)))
        .map(|(i, config)| {
            let tx = tx.clone();
            let executor_push = is_executor(&config.name)
                .then_some(inner.executor_push.clone())
                .flatten();
            async move {
                let _ = tx.send((
                    i,
                    start_server_with_push(&config, executor_push.as_ref()).await,
                ));
            }
        })
        .collect()
}

fn apply_start_result(
    entry: &mut ServerEntry,
    result: Result<StartResult, McpError>,
    action: &'static str,
) -> Result<(), McpError> {
    match result {
        Ok(start) => {
            entry.populate(start);
            Ok(())
        }
        Err(e) => {
            entry.status = status_from_err(&e);
            if !matches!(entry.status, McpServerStatus::NeedsAuth { .. }) {
                warn!(server = %entry.name, action, error = %e, "MCP server start failed");
            }
            Err(e)
        }
    }
}

/// The only place read-side state is updated. Every mutation in the command loop ends here.
fn publish(inner: &McpManagerInner, index: &ArcSwap<ToolIndex>, snapshot: &ArcSwap<McpSnapshot>) {
    let mut tools = HashMap::new();
    let mut prompts = HashMap::new();
    let mut transports = HashMap::new();
    let mut descriptors: Vec<ToolDescriptor> = Vec::new();
    let mut server_infos = Vec::with_capacity(inner.entries.len());
    let mut prompt_infos = Vec::new();
    let mut pids = Vec::new();

    for entry in &inner.entries {
        let (url, oauth, ca_file) = match entry.config.as_ref().map(|c| &c.transport) {
            Some(Transport::Http {
                url,
                oauth,
                ca_file,
                ..
            }) => (Some(url.clone()), oauth.clone(), ca_file.clone()),
            _ => (None, None, None),
        };

        if let Some(ref transport) = entry.transport
            && entry.status != McpServerStatus::Disabled
        {
            transports.insert(Arc::from(entry.name.as_str()), Arc::clone(transport));
            for t in &entry.tools {
                tools.insert(
                    Arc::clone(&t.qualified_name),
                    ToolRef {
                        raw_name: t.raw_name.clone(),
                        transport: Arc::clone(transport),
                    },
                );
                let sanitized_schema = sanitize_tool_input_schema(t.input_schema.clone());
                descriptors.push(ToolDescriptor {
                    executor_core: is_executor_core(&entry.name, &t.qualified_name),
                    audience: t.audience,
                    qualified_name: Arc::clone(&t.qualified_name),
                    always_load: t.always_load,
                    deferrable: t.deferrable,
                    definition: json!({
                        "name": wire_tool_name(&t.qualified_name),
                        "description": t.description,
                        "input_schema": sanitized_schema,
                    }),
                });
            }
            for p in &entry.prompts {
                prompts.insert(
                    p.qualified_name.clone(),
                    PromptRef {
                        raw_name: p.raw_name.clone(),
                        transport: Arc::clone(transport),
                    },
                );
                prompt_infos.push(p.to_info(&entry.name));
            }
            pids.extend(transport.child_pids());
        }

        server_infos.push(McpServerInfo {
            name: entry.name.clone(),
            transport_kind: entry.transport_kind,
            tool_count: entry.tools.len(),
            prompt_count: entry.prompts.len(),
            status: entry.status.clone(),
            config_path: entry.origin.clone(),
            url,
            oauth,
            ca_file,
            delegated: entry.delegated,
        });
    }

    descriptors.sort_by(|left, right| left.wire_name().cmp(right.wire_name()));
    index.store(Arc::new(ToolIndex {
        split: inner.entries.iter().any(|entry| is_executor(&entry.name)),
        tools,
        prompts,
        descriptors: descriptors.into(),
        transports,
    }));
    snapshot.store(Arc::new(McpSnapshot {
        infos: server_infos,
        prompts: prompt_infos,
        pids,
        generation: inner.generation,
    }));
}

/// Sessions for dispatch-level tests. Always compiled, so tests outside this
/// crate can build a `ToolContext` that carries MCP.
pub mod test_support {
    use std::path::PathBuf;
    use std::sync::Arc;

    use arc_swap::ArcSwap;
    use serde_json::{Value, json};
    use tokio::sync::mpsc::unbounded_channel;
    use tokio::sync::watch;

    use std::collections::HashMap;

    use super::config::McpServerStatus;
    use super::error::McpError;
    use super::transport::{BoxFuture, McpTransport, PromptMessage, ToolReply};
    use super::{
        McpHandle, McpManagerInner, McpSession, McpSnapshot, McpToolDef, SEPARATOR, ServerEntry,
        ToolIndex, publish,
    };
    use crate::tools::ToolAudience;
    use rmcp::model::{Resource, ResourceContents};

    /// Goes through the real `publish` path, so it cannot drift from how the
    /// index is built in production. Tools are named `server.tool`.
    pub fn stub_session(tools: &[(&str, &str)]) -> McpSession {
        session_with_transport(tools, Arc::new(StubTransport))
    }

    pub fn session_with_transport(
        tools: &[(&str, &str)],
        transport: Arc<dyn McpTransport>,
    ) -> McpSession {
        session_with_named_transport("stub", tools, transport)
    }

    pub fn executor_session_with_transport(
        tools: &[(&str, &str)],
        transport: Arc<dyn McpTransport>,
    ) -> McpSession {
        session_with_named_transport(super::EXECUTOR_SERVER_NAME, tools, transport)
    }

    pub type RoutedCallFn = Arc<
        dyn Fn(
                &str,
                &Value,
                super::transport::RoutedToolCall,
            ) -> BoxFuture<'static, Result<ToolReply, McpError>>
            + Send
            + Sync,
    >;

    pub fn executor_session_with_stream(
        tools: &[(&str, &str)],
        on_call: RoutedCallFn,
    ) -> McpSession {
        struct StreamTransport {
            on_call: RoutedCallFn,
        }
        impl McpTransport for StreamTransport {
            fn call_tool<'a>(
                &'a self,
                _name: &'a str,
                _args: &'a Value,
            ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
                Box::pin(async { Ok(ToolReply::default()) })
            }
            fn call_tool_with_route<'a>(
                &'a self,
                name: &'a str,
                args: &'a Value,
                route: super::transport::RoutedToolCall,
            ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
                (self.on_call)(name, args, route)
            }
            fn get_prompt<'a>(
                &'a self,
                _name: &'a str,
                _arguments: &'a HashMap<String, String>,
            ) -> BoxFuture<'a, Result<Vec<PromptMessage>, McpError>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn list_resources(&self) -> BoxFuture<'_, Result<Vec<Resource>, McpError>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn read_resource<'a>(
                &'a self,
                _uri: &'a str,
            ) -> BoxFuture<'a, Result<Vec<ResourceContents>, McpError>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }
        executor_session_with_transport(tools, Arc::new(StreamTransport { on_call }))
    }

    pub fn stub_executor_session(tools: &[(&str, &str)]) -> McpSession {
        session_with_named_transport(super::EXECUTOR_SERVER_NAME, tools, Arc::new(StubTransport))
    }

    fn session_with_named_transport(
        name: &str,
        tools: &[(&str, &str)],
        transport: Arc<dyn McpTransport>,
    ) -> McpSession {
        let entry = ServerEntry {
            name: name.into(),
            config: None,
            transport_kind: "stub",
            origin: PathBuf::new(),
            status: McpServerStatus::Running,
            transport: Some(transport),
            tools: tools
                .iter()
                .map(|(qualified, description)| McpToolDef {
                    qualified_name: Arc::from(*qualified),
                    raw_name: qualified
                        .split_once(SEPARATOR)
                        .map_or(*qualified, |(_, r)| r)
                        .into(),
                    description: (*description).into(),
                    input_schema: json!({}),
                    audience: ToolAudience::MODEL,
                    always_load: false,
                    deferrable: true,
                })
                .collect(),
            prompts: Vec::new(),
            delegated: false,
            config_enabled: true,
        };
        let inner = McpManagerInner {
            entries: vec![entry],
            generation: 0,
            executor_push: None,
            tools_changed_rx: None,
        };
        let index = Arc::new(ArcSwap::from_pointee(ToolIndex::default()));
        let snapshot = Arc::new(ArcSwap::from_pointee(McpSnapshot::default()));
        publish(&inner, &index, &snapshot);
        McpSession::new(
            McpHandle {
                cmd_tx: unbounded_channel().0,
                index,
                snapshot,
                defer_tools: 0,
                ready_rx: watch::channel(()).1,
            },
            &[],
        )
    }

    /// A session plus its manager state, so a test can publish an index
    /// update the way a reconnect or a server refresh would.
    pub struct TestSession {
        pub session: McpSession,
        inner: McpManagerInner,
        index: Arc<ArcSwap<ToolIndex>>,
        snapshot: Arc<ArcSwap<McpSnapshot>>,
    }

    pub fn test_session(tools: &[(&str, &str)]) -> TestSession {
        let entry = ServerEntry {
            name: "stub".into(),
            config: None,
            transport_kind: "stub",
            origin: PathBuf::new(),
            status: McpServerStatus::Running,
            transport: Some(Arc::new(StubTransport)),
            tools: tools
                .iter()
                .map(|(qualified, description)| McpToolDef {
                    qualified_name: Arc::from(*qualified),
                    raw_name: qualified
                        .split_once(SEPARATOR)
                        .map_or(*qualified, |(_, r)| r)
                        .into(),
                    description: (*description).into(),
                    input_schema: json!({}),
                    audience: ToolAudience::MODEL,
                    always_load: false,
                    deferrable: true,
                })
                .collect(),
            prompts: Vec::new(),
            delegated: false,
            config_enabled: true,
        };
        let inner = McpManagerInner {
            entries: vec![entry],
            generation: 0,
            executor_push: None,
            tools_changed_rx: None,
        };
        let index = Arc::new(ArcSwap::from_pointee(ToolIndex::default()));
        let snapshot = Arc::new(ArcSwap::from_pointee(McpSnapshot::default()));
        publish(&inner, &index, &snapshot);
        let session = McpSession::new(
            McpHandle {
                cmd_tx: unbounded_channel().0,
                index: Arc::clone(&index),
                snapshot: Arc::clone(&snapshot),
                defer_tools: usize::MAX,
                ready_rx: watch::channel(()).1,
            },
            &[],
        );
        TestSession {
            session,
            inner,
            index,
            snapshot,
        }
    }

    impl TestSession {
        /// Publishes one more tool into the index, bumping the snapshot
        /// generation, as a new server or a reload would.
        pub fn add_tool(&mut self, qualified: &str) {
            self.inner.entries[0].tools.push(McpToolDef {
                qualified_name: Arc::from(qualified),
                raw_name: qualified
                    .split_once(SEPARATOR)
                    .map_or(qualified, |(_, r)| r)
                    .into(),
                description: qualified.into(),
                input_schema: json!({}),
                audience: ToolAudience::MODEL,
                always_load: false,
                deferrable: true,
            });
            self.inner.generation += 1;
            publish(&self.inner, &self.index, &self.snapshot);
        }
    }

    /// Fails every call with `UnknownTool`, which is how a test proves the call
    /// reached MCP at all.
    struct StubTransport;

    impl McpTransport for StubTransport {
        fn call_tool<'a>(
            &'a self,
            name: &'a str,
            _args: &'a Value,
        ) -> BoxFuture<'a, Result<ToolReply, McpError>> {
            Box::pin(async move { Err(McpError::UnknownTool { name: name.into() }) })
        }
        fn get_prompt<'a>(
            &'a self,
            name: &'a str,
            _arguments: &'a HashMap<String, String>,
        ) -> BoxFuture<'a, Result<Vec<PromptMessage>, McpError>> {
            Box::pin(async move { Err(McpError::UnknownPrompt { name: name.into() }) })
        }
        fn list_resources(&self) -> BoxFuture<'_, Result<Vec<Resource>, McpError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn read_resource<'a>(
            &'a self,
            _uri: &'a str,
        ) -> BoxFuture<'a, Result<Vec<ResourceContents>, McpError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }
}

#[cfg(test)]
pub(crate) fn tool_names(tools: &Value) -> Vec<&str> {
    tools
        .as_array()
        .expect("tools must be a JSON array")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect()
}

fn wire_names(tools: &[Value]) -> HashSet<String> {
    tools
        .iter()
        .filter_map(|t| t["name"].as_str().map(String::from))
        .collect()
}

fn natively_deferred(d: &ToolDescriptor) -> Value {
    let mut definition = d.definition.clone();
    definition[DEFER_LOADING_KEY] = json!(true);
    definition
}

fn build_haystack(definition: &Value) -> String {
    let mut hay = definition["description"]
        .as_str()
        .unwrap_or_default()
        .to_lowercase();
    if let Some(props) = definition["input_schema"]["properties"].as_object() {
        for key in props.keys() {
            hay.push(' ');
            hay.push_str(&key.to_lowercase());
        }
    }
    hay
}

fn tool_search_definition(deferred: &[&ToolDescriptor]) -> Value {
    // Grouping by server drops the repeated `server__` prefix, a few
    // tokens per tool. Descriptors arrive grouped because entries are
    // sorted and published per server.
    let mut catalog = String::new();
    let mut current_server = "";
    for d in deferred {
        let (server, raw) = d
            .qualified_name
            .split_once(SEPARATOR)
            .unwrap_or((UNKNOWN_MCP, &d.qualified_name));
        if server == current_server {
            catalog.push_str(", ");
        } else {
            if !catalog.is_empty() {
                catalog.push('\n');
            }
            catalog.push_str(server);
            catalog.push_str(": ");
            current_server = server;
        }
        catalog.push_str(raw);
    }
    if catalog.is_empty() {
        catalog.push_str(EMPTY_CATALOG);
    }
    json!({
        "name": TOOL_SEARCH_TOOL_NAME,
        "description": format!(
            "Search and load deferred MCP tools; they are not callable until \
             loaded, from your next message on. Keywords match tool names, \
             descriptions, and parameter names; an exact tool name always wins. \
             Search also finds tools from servers that connect after this list \
             was written.\n\
             Deferred tools:\n{catalog}"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Keywords or an exact tool name from the catalog"
                }
            },
            "required": ["query"]
        }
    })
}

#[cfg(unix)]
pub fn kill_process_groups(pids: &[u32]) {
    use crate::child_guard::sigkill_process_group;

    pids.iter().copied().for_each(sigkill_process_group);
}

#[cfg(not(unix))]
pub fn kill_process_groups(_pids: &[u32]) {}

/// Dedup cache for qualified MCP tool names. The set is bounded (finite per session)
/// and `Arc<str>` means entries get freed when the cache drops, unlike the old `Box::leak`.
fn intern(name: String) -> Arc<str> {
    use std::sync::LazyLock;
    static CACHE: LazyLock<Mutex<HashMap<String, Arc<str>>>> = LazyLock::new(Mutex::default);
    let mut map = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = map.get(&name) {
        return Arc::clone(existing);
    }
    let arc: Arc<str> = Arc::from(name.as_str());
    map.insert(name, Arc::clone(&arc));
    arc
}

#[cfg(test)]
mod tests {
    use super::*;
    use config::{
        DEFAULT_TIMEOUT_MS, RawHttpFields, RawServerConfig, RawStdioFields, RawTransport,
    };
    use maki_providers::Role;
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[cfg(unix)]
    use std::time::Instant;
    use test_case::test_case;
    use tokio::sync::{Mutex as AsyncMutex, Notify};
    use toml_edit::DocumentMut;

    const MISSING_PROGRAM: &str = "/nonexistent/definitely-not-here";
    const MISSING_CA_FILE: &str = "/nonexistent/ca.pem";
    const MCP_TOML: &str = "mcp.toml";
    const SERVER: &str = "srv";
    const CHALLENGE: &str = r#"Bearer resource_metadata="https://srv.example/.well-known""#;
    const RESOURCE_URI: &str = "file:///ws/main.rs";

    struct ResourceStub {
        resources: Option<Vec<Resource>>,
    }

    impl McpTransport for ResourceStub {
        fn call_tool<'a>(
            &'a self,
            name: &'a str,
            _args: &'a Value,
        ) -> transport::BoxFuture<'a, Result<transport::ToolReply, McpError>> {
            Box::pin(async move { Err(McpError::UnknownTool { name: name.into() }) })
        }

        fn get_prompt<'a>(
            &'a self,
            name: &'a str,
            _arguments: &'a HashMap<String, String>,
        ) -> transport::BoxFuture<'a, Result<Vec<PromptMessage>, McpError>> {
            Box::pin(async move { Err(McpError::UnknownPrompt { name: name.into() }) })
        }

        fn list_resources(&self) -> transport::BoxFuture<'_, Result<Vec<Resource>, McpError>> {
            let resources = self.resources.clone();
            Box::pin(async move {
                resources.ok_or_else(|| McpError::RpcError {
                    server: "resource".into(),
                    code: i64::from(ErrorCode::METHOD_NOT_FOUND.0),
                    message: "no such method: resources/list".into(),
                })
            })
        }

        fn read_resource<'a>(
            &'a self,
            uri: &'a str,
        ) -> transport::BoxFuture<'a, Result<Vec<ResourceContents>, McpError>> {
            Box::pin(async move { Ok(vec![ResourceContents::text("fn main() {}\n", uri)]) })
        }

        fn shutdown<'a>(&'a self) -> transport::BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    fn resource_handle(resources: Option<Vec<Resource>>) -> McpHandle {
        let mut entry = fake_entry("resource", Arc::new(ResourceStub { resources }));
        entry.tools.clear();
        let inner = McpManagerInner {
            entries: vec![entry],
            generation: 0,
            executor_push: None,
            tools_changed_rx: None,
        };
        let handle = McpHandle::for_test(unbounded_channel().0);
        publish(&inner, &handle.index, &handle.snapshot);
        handle
    }

    #[tokio::test]
    async fn list_resources_returns_entries() {
        let handle = resource_handle(Some(vec![Resource::new(RESOURCE_URI, "main.rs")]));
        let resources = handle.list_resources("resource").await.unwrap();
        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].uri, RESOURCE_URI);
    }

    #[tokio::test]
    async fn read_resource_returns_contents() {
        let handle = resource_handle(Some(Vec::new()));
        let contents = handle
            .read_resource("resource", RESOURCE_URI)
            .await
            .unwrap();
        assert_eq!(
            contents,
            vec![ResourceContents::text("fn main() {}\n", RESOURCE_URI)]
        );
    }

    #[tokio::test]
    async fn resources_unknown_server_errors() {
        let handle = resource_handle(Some(Vec::new()));
        assert!(matches!(
            handle.list_resources("nope").await,
            Err(McpError::UnknownServer { .. })
        ));
    }

    #[tokio::test]
    async fn list_resources_method_not_found_yields_empty() {
        let handle = resource_handle(None);
        assert!(handle.list_resources("resource").await.unwrap().is_empty());
    }

    fn stdio_raw(cmd: &[&str]) -> RawServerConfig {
        RawServerConfig {
            enabled: true,
            timeout: DEFAULT_TIMEOUT_MS,
            startup_timeout: None,
            always_load: false,
            transport: RawTransport::Stdio(RawStdioFields {
                command: cmd.iter().map(|s| s.to_string()).collect(),
                environment: HashMap::new(),
            }),
        }
    }

    fn make_config(entries: Vec<(&str, RawServerConfig)>) -> McpConfig {
        let mut mcp = HashMap::new();
        let mut origins = HashMap::new();
        for (name, cfg) in entries {
            origins.insert(name.to_string(), PathBuf::from("/test/config.toml"));
            mcp.insert(name.to_string(), cfg);
        }
        McpConfig {
            mcp,
            origins,
            ..Default::default()
        }
    }

    const TOOL_NAME: &str = "srv.tool";
    const WIRE_TOOL_NAME: &str = "srv__tool";
    const ALPHA_WIRE: &str = "srv__alpha";
    const LATE_WIRE: &str = "late__beta";

    /// Counts shutdowns, signals on `call_entered` the moment a `tools/call` begins, and holds
    /// the call inside `call_gate` until tests release it. That way tests can meet an in-flight
    /// RPC at a known point without polling.
    struct FakeTransport {
        shutdowns: AtomicUsize,
        call_entered: Notify,
        call_gate: AsyncMutex<()>,
    }

    impl FakeTransport {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                shutdowns: AtomicUsize::new(0),
                call_entered: Notify::new(),
                call_gate: AsyncMutex::new(()),
            })
        }

        fn shutdowns(&self) -> usize {
            self.shutdowns.load(Ordering::SeqCst)
        }
    }

    impl McpTransport for FakeTransport {
        fn call_tool<'a>(
            &'a self,
            _name: &'a str,
            _args: &'a Value,
        ) -> transport::BoxFuture<'a, Result<ToolReply, McpError>> {
            Box::pin(async move {
                self.call_entered.notify_one();
                let _g = self.call_gate.lock().await;
                Ok(ToolReply {
                    text: "ok".into(),
                    ..Default::default()
                })
            })
        }
        fn get_prompt<'a>(
            &'a self,
            _name: &'a str,
            _arguments: &'a HashMap<String, String>,
        ) -> transport::BoxFuture<'a, Result<Vec<PromptMessage>, McpError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_resources(&self) -> transport::BoxFuture<'_, Result<Vec<Resource>, McpError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn read_resource<'a>(
            &'a self,
            _uri: &'a str,
        ) -> transport::BoxFuture<'a, Result<Vec<ResourceContents>, McpError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn shutdown<'a>(&'a self) -> transport::BoxFuture<'a, ()> {
            self.shutdowns.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        }
    }

    fn fake_entry(name: &str, transport: Arc<dyn McpTransport>) -> ServerEntry {
        let qualified = Arc::from(format!("{name}{SEPARATOR}tool"));
        ServerEntry {
            name: name.into(),
            config: None,
            transport_kind: "fake",
            origin: PathBuf::new(),
            status: McpServerStatus::Running,
            transport: Some(transport),
            tools: vec![McpToolDef {
                qualified_name: qualified,
                raw_name: "tool".into(),
                description: String::new(),
                input_schema: json!({}),
                audience: ToolAudience::MODEL,
                always_load: false,
                deferrable: true,
            }],
            prompts: Vec::new(),
            delegated: false,
            config_enabled: true,
        }
    }

    fn bad_stdio_config(name: &str) -> ServerConfig {
        ServerConfig {
            name: name.into(),
            timeout: Duration::from_secs(1),
            startup_timeout: Duration::from_secs(1),
            always_load: false,
            transport: Transport::Stdio {
                program: MISSING_PROGRAM.into(),
                args: vec![],
                environment: HashMap::new(),
            },
        }
    }

    /// Build `inner`, publish it into fresh `ArcSwap`s, and return a live `McpSession` pointing
    /// at the same state so tests can hit both the mutation and the read path.
    fn setup(entries: Vec<ServerEntry>) -> (McpManagerInner, McpSession) {
        setup_with_defer(entries, 0)
    }

    fn setup_with_defer(
        entries: Vec<ServerEntry>,
        defer_tools: usize,
    ) -> (McpManagerInner, McpSession) {
        let inner = McpManagerInner {
            entries,
            generation: 0,
            executor_push: None,
            tools_changed_rx: None,
        };
        let index = Arc::new(ArcSwap::from_pointee(ToolIndex::default()));
        let snapshot = Arc::new(ArcSwap::from_pointee(McpSnapshot::default()));
        publish(&inner, &index, &snapshot);
        let handle = McpHandle {
            cmd_tx: unbounded_channel().0,
            index,
            snapshot,
            defer_tools,
            ready_rx: watch::channel(()).1,
        };
        (inner, McpSession::new(handle, &[]))
    }

    #[test]
    fn executor_socket_override_and_config_select_the_same_paths() {
        let config = make_config(vec![
            (
                EXECUTOR_SERVER_NAME,
                RawServerConfig::runtime(RawTransport::Socket {
                    path: "/configured.sock".into(),
                }),
            ),
            ("ordinary", stdio_raw(&["echo"])),
        ]);
        assert_eq!(executor_socket(&config), Some("/configured.sock".into()));
        assert_eq!(
            executor_socket_path(Some("/cli.sock".into()), &config),
            Some("/cli.sock".into())
        );
        assert_eq!(
            executor_socket_path(None, &config),
            executor_socket(&config)
        );
    }

    #[tokio::test]
    async fn executor_ready_requires_running_and_a_published_transport() {
        let entry = fake_entry(EXECUTOR_SERVER_NAME, FakeTransport::new());
        let (_inner, session) = setup(vec![entry]);
        executor_ready(&session, Duration::ZERO).await.unwrap();

        let mut entry = fake_entry(EXECUTOR_SERVER_NAME, FakeTransport::new());
        entry.transport = None;
        entry.tools.clear();
        let (_inner, session) = setup(vec![entry]);
        let error = executor_ready(&session, Duration::ZERO).await.unwrap_err();
        assert!(error.contains("did not become ready"), "{error}");
        assert!(error.contains(EXECUTOR_SERVER_NAME), "{error}");
    }

    #[test_case(McpServerStatus::Failed("connection refused".into()), "connection refused" ; "failed_is_terminal")]
    #[test_case(McpServerStatus::Connecting, "did not become ready" ; "connecting_times_out")]
    #[test_case(McpServerStatus::Disabled, "disabled" ; "disabled_is_terminal")]
    #[tokio::test]
    async fn executor_ready_reports_the_actual_status(status: McpServerStatus, expected: &str) {
        let mut entry = fake_entry(EXECUTOR_SERVER_NAME, FakeTransport::new());
        entry.status = status;
        if !entry.status.is_active() {
            entry.clear_connection().await;
        }
        let (_inner, session) = setup(vec![entry]);
        let error = executor_ready(&session, Duration::ZERO).await.unwrap_err();
        assert!(error.contains(expected), "{error}");
    }

    #[test]
    fn parse_entries_sorts_servers_by_name() {
        let config = make_config(vec![
            ("zeta", stdio_raw(&["z"])),
            ("alpha", stdio_raw(&["a"])),
            ("mid", stdio_raw(&["m"])),
        ]);
        let inner = parse_entries(config, false);
        let names: Vec<&str> = inner.entries.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "mid", "zeta"]);
    }

    #[test]
    fn disabled_server_with_missing_ca_file_stays_disabled() {
        let mut raw = RawServerConfig::runtime(RawTransport::Http(RawHttpFields {
            url: "https://mcp.example.com/mcp".into(),
            headers: HashMap::new(),
            oauth: None,
            ca_file: Some(MISSING_CA_FILE.into()),
        }));
        raw.enabled = false;
        let inner = parse_entries(make_config(vec![("srv", raw)]), false);
        assert_eq!(inner.entries[0].status, McpServerStatus::Disabled);
    }

    fn always_load_entry(name: &str, transport: Arc<dyn McpTransport>) -> ServerEntry {
        let mut raw = stdio_raw(&["echo"]);
        raw.always_load = true;
        let mut entry = fake_entry(name, transport);
        entry.config = Some(parse_server(name.into(), raw, Path::new("")).unwrap());
        for tool in &mut entry.tools {
            tool.always_load = true;
        }
        entry
    }

    #[test]
    fn client_deferral_skips_at_or_below_threshold() {
        let (_inner, handle) = setup_with_defer(vec![fake_entry("srv", FakeTransport::new())], 1);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(tool_names(&tools), vec![WIRE_TOOL_NAME]);
        assert!(!maki_providers::is_deferred_tool(&tools[0]));
    }

    /// Native deferral ignores the threshold, so late servers can always join
    /// as deferred entries, which the API accepts mid-session. That holds even
    /// when no server was up at the start.
    #[test]
    fn native_deferral_always_ships_tool_search() {
        let (_inner, handle) = setup_with_defer(vec![fake_entry("srv", FakeTransport::new())], 1);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Native);
        assert_eq!(
            tool_names(&tools),
            vec![WIRE_TOOL_NAME, TOOL_SEARCH_TOOL_NAME]
        );
        assert!(maki_providers::is_deferred_tool(&tools[0]));

        let (_inner, empty) = setup(Vec::new());
        let mut tools = json!([]);
        empty.extend_tools(&mut tools, ToolDeferral::Native);
        assert_eq!(tool_names(&tools), vec![TOOL_SEARCH_TOOL_NAME]);
    }

    /// It runs before every request, and a name sent twice is a 400, so a
    /// second call must add nothing. The cases walk through each way a tool gets
    /// in: a late server natively deferred (`always_load` too, since in full it
    /// would void the cache), a tool loaded on the client (the only way it
    /// becomes callable under a frozen catalog), and a frame built below the
    /// threshold with no `tool_search` to load through, which gets one once
    /// late servers push it over. A client tool nobody loaded stays out.
    #[test_case(ToolDeferral::Native, 0, false, None, &[LATE_WIRE], true ; "native_late_server")]
    #[test_case(ToolDeferral::Native, 0, true, None, &[LATE_WIRE], true ; "native_late_always_load_server")]
    #[test_case(ToolDeferral::Client, 0, true, None, &[LATE_WIRE], false ; "client_late_always_load_server")]
    #[test_case(ToolDeferral::Client, 0, false, Some(ALPHA_WIRE), &[ALPHA_WIRE], false ; "client_loaded_tool")]
    #[test_case(ToolDeferral::Client, 2, false, None, &[LATE_WIRE], false ; "client_still_below_threshold")]
    #[test_case(ToolDeferral::Client, 1, false, None, &[TOOL_SEARCH_TOOL_NAME], false ; "client_late_server_crosses_threshold")]
    #[test_case(ToolDeferral::Client, 0, false, None, &[], false ; "client_waits_for_a_load")]
    fn append_late_tools_appends_each_tool_once(
        deferral: ToolDeferral,
        defer_tools: usize,
        late_always_load: bool,
        load: Option<&str>,
        appended: &[&str],
        deferred: bool,
    ) {
        let srv = entry_with_tools("srv", vec![tool_def("srv", "alpha", "", json!({}))]);
        let (mut inner, handle) = setup_with_defer(vec![srv], defer_tools);
        let mut frozen = json!([{ "name": "read" }]);
        handle.extend_tools(&mut frozen, deferral);
        let mut late = entry_with_tools("late", vec![tool_def("late", "beta", "", json!({}))]);
        if late_always_load {
            let mut raw = stdio_raw(&["echo"]);
            raw.always_load = true;
            late.config = Some(parse_server("late".into(), raw, Path::new("")).unwrap());
            for tool in &mut late.tools {
                tool.always_load = true;
            }
        }
        inner.entries.push(late);
        publish(&inner, &handle.index, &handle.snapshot);
        if let Some(query) = load {
            handle
                .search_tools(query, CallOrigin::Model, deferral)
                .unwrap();
        }

        let mut tools = frozen.clone();
        handle.append_late_tools(&mut tools, deferral);
        let once = tools.clone();
        handle.append_late_tools(&mut tools, deferral);

        assert_eq!(tools, once, "a second call must append nothing");
        let (head, tail) = once
            .as_array()
            .unwrap()
            .split_at(frozen.as_array().unwrap().len());
        assert_eq!(head, frozen.as_array().unwrap().as_slice());
        assert_eq!(tool_names(&Value::from(tail.to_vec())), appended);
        assert!(
            tail.iter()
                .all(|tool| maki_providers::is_deferred_tool(tool) == deferred)
        );
    }

    /// Native deferral defers tools below the threshold too, so a direct call
    /// still counts as a load. Its result is what lets the API find the tool
    /// after compaction drops the search that loaded it.
    #[test]
    fn native_load_called_records_the_load_below_threshold() {
        let (_inner, handle) = setup_with_defer(vec![fake_entry("srv", FakeTransport::new())], 1);
        assert_eq!(
            handle.load_called(TOOL_NAME, CallOrigin::Model, ToolDeferral::Native),
            vec![WIRE_TOOL_NAME]
        );
    }

    #[test]
    fn defer_threshold_ignores_always_load_tools() {
        let (_inner, handle) = setup_with_defer(
            vec![
                always_load_entry("eager", FakeTransport::new()),
                fake_entry("lazy", FakeTransport::new()),
            ],
            1,
        );
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(tool_names(&tools), vec!["eager__tool", "lazy__tool"]);
    }

    /// Deferring is about the request's tool array alone: the router and the
    /// name enumerator must still find the tool.
    #[test]
    fn extend_tools_defers_behind_tool_search_by_default() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(tool_names(&tools), vec![TOOL_SEARCH_TOOL_NAME]);
        let catalog = tools[0]["description"].as_str().unwrap();
        assert!(catalog.contains("srv: tool"), "catalog groups by server");
        assert!(handle.resolve(TOOL_NAME).is_some());
        assert_eq!(handle.wire_names(), vec![WIRE_TOOL_NAME]);
    }

    #[test_case(
        McpError::HttpError { server: SERVER.into(), status: 401, reason: CHALLENGE.into() },
        McpServerStatus::NeedsAuth { url: Some(CHALLENGE.into()) }
        ; "challenge"
    )]
    #[test_case(
        McpError::OAuthRequired { server: SERVER.into() },
        McpServerStatus::NeedsAuth { url: None }
        ; "login_without_challenge"
    )]
    fn start_error_sets_the_status(error: McpError, status: McpServerStatus) {
        assert_eq!(status_from_err(&error), status);
    }

    #[test_case(TOOL_NAME, Some(TOOL_NAME) ; "internal_name")]
    #[test_case(WIRE_TOOL_NAME, Some(TOOL_NAME) ; "wire_name")]
    #[test_case("read", None ; "native_name")]
    #[test_case("gone__tool", None ; "unpublished_server")]
    fn resolve_maps_published_names_only(name: &str, expected: Option<&str>) {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        assert_eq!(handle.resolve(name).as_deref(), expected);
    }

    #[test]
    fn extend_tools_includes_always_load_server_upfront() {
        let (_inner, handle) = setup(vec![
            always_load_entry("eager", FakeTransport::new()),
            fake_entry("lazy", FakeTransport::new()),
        ]);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        let names = tool_names(&tools);
        assert!(names.contains(&"eager__tool"));
        assert!(names.contains(&TOOL_SEARCH_TOOL_NAME));
        assert!(!names.contains(&"lazy__tool"));
    }

    #[test]
    fn search_loads_tools_into_next_extend() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let result = handle
            .search_tools("TOOL", CallOrigin::Model, ToolDeferral::Client)
            .unwrap();
        assert_eq!(result.loaded_tools, vec![WIRE_TOOL_NAME]);
        assert!(result.text.contains(WIRE_TOOL_NAME), "got: {}", result.text);

        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(tool_names(&tools), vec![WIRE_TOOL_NAME]);
    }

    #[test]
    fn search_reports_no_match_without_loading() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let result = handle
            .search_tools(
                "nonexistent-capability",
                CallOrigin::Model,
                ToolDeferral::Client,
            )
            .unwrap()
            .text;
        assert!(result.contains(SEARCH_NO_MATCH), "got: {result}");
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(tool_names(&tools), vec![TOOL_SEARCH_TOOL_NAME]);
    }

    #[test]
    fn search_caps_loads_and_reports_overflow() {
        let transport: Arc<dyn McpTransport> = FakeTransport::new();
        let mut entry = fake_entry("srv", Arc::clone(&transport));
        entry.tools = (0..MAX_SEARCH_LOADS + 2)
            .map(|i| McpToolDef {
                qualified_name: Arc::from(format!("srv{SEPARATOR}tool-{i}")),
                raw_name: format!("tool-{i}"),
                description: String::new(),
                input_schema: json!({}),
                audience: ToolAudience::MODEL,
                always_load: false,
                deferrable: true,
            })
            .collect();
        let (_inner, handle) = setup(vec![entry]);

        let result = handle
            .search_tools("tool", CallOrigin::Model, ToolDeferral::Client)
            .unwrap()
            .text;
        let expected = format!(
            "{SEARCH_OVERFLOW_PREFIX}`srv__tool-{}`, `srv__tool-{}`",
            MAX_SEARCH_LOADS,
            MAX_SEARCH_LOADS + 1
        );
        assert!(
            result.contains(&expected),
            "overflow must list names: {result}"
        );
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        // Loaded cap plus the search tool for the remaining deferred ones.
        assert_eq!(tools.as_array().unwrap().len(), MAX_SEARCH_LOADS + 1);
    }

    fn entry_with_tools(name: &str, tools: Vec<McpToolDef>) -> ServerEntry {
        let mut entry = fake_entry(name, FakeTransport::new());
        entry.tools = tools;
        entry
    }

    fn tool_def(server: &str, raw: &str, description: &str, schema: Value) -> McpToolDef {
        McpToolDef {
            qualified_name: Arc::from(format!("{server}{SEPARATOR}{raw}")),
            raw_name: raw.into(),
            description: description.into(),
            input_schema: schema,
            audience: ToolAudience::MODEL,
            always_load: false,
            deferrable: true,
        }
    }

    #[test_case("srv__tool-" ; "wire_name")]
    #[test_case("tool-" ; "bare_name_as_shown_in_catalog")]
    fn search_exact_name_outranks_keyword_matches(prefix: &str) {
        let tools = (0..MAX_SEARCH_LOADS + 1)
            .map(|i| tool_def("srv", &format!("tool-{i}"), "", json!({})))
            .collect();
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        // Alphabetical tie-break alone would leave the last tool in overflow.
        let last = format!("{prefix}{MAX_SEARCH_LOADS}");
        let result = handle
            .search_tools(&last, CallOrigin::Model, ToolDeferral::Client)
            .unwrap()
            .text;
        let overflow = result
            .lines()
            .find(|l| l.starts_with(SEARCH_OVERFLOW_PREFIX))
            .expect("one match past the cap must overflow");
        assert!(
            result.contains(&format!("srv__tool-{MAX_SEARCH_LOADS}"))
                && !overflow.contains(&format!("tool-{MAX_SEARCH_LOADS}")),
            "exact name must be loaded, not overflowed: {result}"
        );
    }

    #[test]
    fn search_ranks_name_hits_above_description_hits() {
        let tools = vec![
            tool_def("srv", "add_comment", "Comment on an issue", json!({})),
            tool_def("srv", "create_issue", "Open a ticket", json!({})),
        ];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle
            .search_tools("issue", CallOrigin::Model, ToolDeferral::Client)
            .unwrap()
            .text;
        let pos = |name: &str| {
            result
                .find(name)
                .unwrap_or_else(|| panic!("{name} must match: {result}"))
        };
        assert!(
            pos("srv__create_issue") < pos("srv__add_comment"),
            "name hit must rank above description hit: {result}"
        );
    }

    #[test]
    fn search_multi_word_query_matches_any_keyword() {
        let tools = vec![tool_def(
            "srv",
            "create_pr",
            "Open a pull request",
            json!({}),
        )];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle
            .search_tools("pull request", CallOrigin::Model, ToolDeferral::Client)
            .unwrap()
            .text;
        assert!(result.contains("srv__create_pr"), "got: {result}");
    }

    #[test]
    fn search_matches_schema_parameter_names() {
        let schema = json!({"type": "object", "properties": {"labels": {"type": "array"}}});
        let tools = vec![tool_def("srv", "update", "Update a thing", schema)];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle
            .search_tools("labels", CallOrigin::Model, ToolDeferral::Client)
            .unwrap()
            .text;
        assert!(result.contains("srv__update"), "got: {result}");
    }

    #[test]
    fn extend_tools_never_duplicates_existing_names() {
        let (_inner, handle) = setup(vec![always_load_entry("eager", FakeTransport::new())]);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(tool_names(&tools), vec!["eager__tool"]);
    }

    #[test_case(vec![
        ContentBlock::tool_use("t", WIRE_TOOL_NAME, json!({})),
        ContentBlock::tool_use("t", "read", json!({})),
        ContentBlock::tool_use("t", "gone__tool", json!({})),
    ] ; "tool_calls")]
    #[test_case(vec![ContentBlock::ToolResult {
        tool_use_id: "t".into(),
        content: String::new(),
        is_error: false,
        loaded_tools: vec![WIRE_TOOL_NAME.into(), "read".into(), "gone__tool".into()],
    }] ; "search_result")]
    fn new_seeds_loads_only_from_wire_names_in_history(content: Vec<ContentBlock>) {
        let (_inner, session) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let history = vec![Message {
            content,
            ..Default::default()
        }];
        let restored = McpSession::new(session.handle.clone(), &history);
        let mut tools = json!([]);
        restored.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(
            tool_names(&tools),
            vec![WIRE_TOOL_NAME],
            "only wire names still in the index may load"
        );
    }

    #[test]
    fn native_deferral_ships_every_definition_and_ignores_loads() {
        let (_inner, handle) = setup(vec![
            always_load_entry("eager", FakeTransport::new()),
            fake_entry("lazy", FakeTransport::new()),
        ]);
        let mut before = json!([]);
        handle.extend_tools(&mut before, ToolDeferral::Native);
        handle
            .search_tools("tool", CallOrigin::Model, ToolDeferral::Client)
            .unwrap();
        let mut after = json!([]);
        handle.extend_tools(&mut after, ToolDeferral::Native);
        assert_eq!(before, after);

        let by_name = |name: &str| {
            after
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"] == name)
                .unwrap_or_else(|| panic!("{name} missing from {after}"))
        };
        assert!(maki_providers::is_deferred_tool(by_name("lazy__tool")));
        assert!(!maki_providers::is_deferred_tool(by_name("eager__tool")));
        let search = by_name(TOOL_SEARCH_TOOL_NAME);
        assert!(!maki_providers::is_deferred_tool(search));
        assert!(
            search["description"]
                .as_str()
                .unwrap()
                .contains("lazy: tool")
        );
    }

    /// Compaction can drop the search result that loaded a tool, so under
    /// native deferral the call's own result has to name it again.
    #[test]
    fn load_called_names_a_tool_that_is_already_loaded() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        handle
            .search_tools("tool", CallOrigin::Model, ToolDeferral::Client)
            .unwrap();
        assert_eq!(
            handle.load_called(TOOL_NAME, CallOrigin::Model, ToolDeferral::Client),
            vec![WIRE_TOOL_NAME]
        );
    }

    #[test]
    fn mid_session_loads_never_flip_remainder_into_context() {
        let defs = vec![
            tool_def("srv", "alpha", "", json!({})),
            tool_def("srv", "beta", "", json!({})),
            tool_def("srv", "gamma", "", json!({})),
        ];
        let (_inner, handle) = setup_with_defer(vec![entry_with_tools("srv", defs)], 2);
        handle.load_called("srv.alpha", CallOrigin::Model, ToolDeferral::Client);
        handle.load_called("srv.beta", CallOrigin::Model, ToolDeferral::Client);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        let names = tool_names(&tools);
        assert!(names.contains(&"srv__alpha") && names.contains(&"srv__beta"));
        assert!(
            !names.contains(&"srv__gamma"),
            "threshold must compare the full index, not the remaining deferred count: {names:?}"
        );
        let catalog = tools
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == TOOL_SEARCH_TOOL_NAME)
            .expect("tool_search must stay while any tool is deferred");
        let description = catalog["description"].as_str().unwrap();
        assert!(description.contains("srv: gamma"), "got: {description}");
    }

    #[test]
    fn load_called_declares_tool_and_drops_empty_catalog() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        assert_eq!(
            handle.load_called(TOOL_NAME, CallOrigin::Model, ToolDeferral::Client),
            vec![WIRE_TOOL_NAME]
        );
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(
            tool_names(&tools),
            vec![WIRE_TOOL_NAME],
            "loaded tool must be declared; an empty catalog must not be advertised"
        );
    }

    /// Nothing to expand or redeclare, so the result must stay verbatim.
    #[test_case(fake_entry("srv", FakeTransport::new()), 0, TOOL_NAME, CallOrigin::Nested ; "nested_call")]
    #[test_case(always_load_entry("eager", FakeTransport::new()), 0, "eager.tool", CallOrigin::Model ; "always_load_tool")]
    #[test_case(fake_entry("srv", FakeTransport::new()), 1, TOOL_NAME, CallOrigin::Model ; "below_threshold")]
    fn load_called_loads_nothing_for(
        entry: ServerEntry,
        defer_tools: usize,
        name: &str,
        origin: CallOrigin,
    ) {
        let (_inner, handle) = setup_with_defer(vec![entry], defer_tools);
        assert!(
            handle
                .load_called(name, origin, ToolDeferral::Client)
                .is_empty()
        );
    }

    /// A nested search loads nothing, so the names it reports are callable
    /// right away and never "from your next message".
    #[test]
    fn nested_search_names_matches_without_promising_a_next_request() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let result = handle
            .search_tools("tool", CallOrigin::Nested, ToolDeferral::Client)
            .unwrap();
        assert!(result.loaded_tools.is_empty());
        let text = result.text;
        assert!(text.contains(WIRE_TOOL_NAME), "got: {text}");
        assert!(!text.contains(SEARCH_HEADER_MODEL.0), "got: {text}");
    }

    #[test]
    fn existing_wire_name_stays_out_of_catalog() {
        let defs = vec![
            tool_def("srv", "alpha", "", json!({})),
            tool_def("srv", "beta", "", json!({})),
        ];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", defs)]);
        let mut tools = json!([{ "name": "srv__alpha" }]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(
            tool_names(&tools),
            vec!["srv__alpha", TOOL_SEARCH_TOOL_NAME],
            "colliding name must be skipped, not deferred or re-added"
        );
        let catalog = tools[1]["description"].as_str().unwrap();
        assert!(catalog.contains("srv: beta"), "got: {catalog}");
        assert!(!catalog.contains("alpha"), "got: {catalog}");
    }

    #[test]
    fn history_seeding_handles_tool_names_with_double_underscores() {
        let defs = vec![tool_def("srv", "do__thing", "", json!({}))];
        let (_inner, session) = setup(vec![entry_with_tools("srv", defs)]);
        let history = vec![Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use("t", "srv__do__thing", json!({}))],
            display_text: None,
            ..Default::default()
        }];
        let restored = McpSession::new(session.handle.clone(), &history);
        let mut tools = json!([]);
        restored.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(
            tool_names(&tools),
            vec!["srv__do__thing"],
            "only the first __ is the server separator"
        );
    }

    #[test]
    fn client_search_ignores_always_load_tools() {
        let (_inner, handle) = setup(vec![always_load_entry("eager", FakeTransport::new())]);
        let result = handle
            .search_tools("tool", CallOrigin::Model, ToolDeferral::Client)
            .unwrap()
            .text;
        assert!(
            result.contains(SEARCH_NO_MATCH),
            "always_load tools are already declared: {result}"
        );
    }

    /// A late `always_load` server joins natively deferred, so search and a
    /// direct call must be able to load it like any other deferred tool.
    #[test]
    fn native_late_always_load_tool_is_loadable() {
        let (_inner, handle) = setup(vec![always_load_entry("srv", FakeTransport::new())]);
        let searched = handle
            .search_tools("tool", CallOrigin::Model, ToolDeferral::Native)
            .unwrap();
        assert_eq!(searched.loaded_tools, vec![WIRE_TOOL_NAME]);
        assert_eq!(
            handle.load_called(TOOL_NAME, CallOrigin::Model, ToolDeferral::Native),
            vec![WIRE_TOOL_NAME]
        );
    }

    #[test]
    fn search_loads_stay_scoped_to_their_session() {
        let (_inner, session_a) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let session_b = session_a.fresh();
        session_a
            .search_tools("tool", CallOrigin::Model, ToolDeferral::Client)
            .unwrap();

        let mut tools_a = json!([]);
        session_a.extend_tools(&mut tools_a, ToolDeferral::Client);
        assert_eq!(tool_names(&tools_a), vec![WIRE_TOOL_NAME]);

        let mut tools_b = json!([]);
        session_b.extend_tools(&mut tools_b, ToolDeferral::Client);
        assert_eq!(tool_names(&tools_b), vec![TOOL_SEARCH_TOOL_NAME]);
    }

    /// `ready` carries the correctness of connecting in the background: a prompt
    /// typed during startup must not ship before the servers settle.
    #[tokio::test]
    async fn ready_settles_every_server_status() {
        assert!(start_with_config(McpConfig::default(), false).is_none());

        let mut disabled = stdio_raw(&["unused-disabled-cmd"]);
        disabled.enabled = false;
        let config = make_config(vec![
            ("disabled-srv", disabled),
            ("unparseable-srv", stdio_raw(&[])),
            ("unspawnable-srv", stdio_raw(&[MISSING_PROGRAM])),
        ]);
        let handle = start_with_config(config, false).unwrap();
        handle.ready().await;

        let infos = handle.reader().load().infos.clone();
        let status = |name: &str| {
            &infos
                .iter()
                .find(|i| i.name == name)
                .unwrap_or_else(|| panic!("{name} must be published"))
                .status
        };
        let failed = |name: &str| matches!(status(name), McpServerStatus::Failed(_));
        assert!(failed("unparseable-srv"));
        assert!(failed("unspawnable-srv"));
        assert_eq!(*status("disabled-srv"), McpServerStatus::Disabled);
    }

    /// `sleep` spawns fine and never answers `initialize`, so its connect only
    /// ends on the startup timeout, far past the shutdown one. Shutdown has to
    /// preempt it, or quitting during startup hangs.
    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_preempts_an_in_flight_connect() {
        const BLOCKED: &str = "shutdown must not wait for an in-flight connect";
        let config = make_config(vec![("slow-srv", stdio_raw(&["sleep", "60"]))]);
        let handle = start_with_config(config, false).unwrap();
        let started = Instant::now();
        handle.shutdown().await;
        assert!(started.elapsed() < MCP_SHUTDOWN_TIMEOUT, "{BLOCKED}");
    }

    /// If a refresh fails, the entry must end up empty. A zombie tool left behind would be
    /// handed to the model on the next turn and then try to call into a dead transport.
    #[tokio::test]
    async fn failed_refresh_clears_entry() {
        let t = FakeTransport::new();
        let (mut inner, _) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);
        inner.entries[0].config = Some(bad_stdio_config("srv"));

        assert!(refresh_server(&mut inner, "srv").await.is_err());

        let entry = &inner.entries[0];
        assert_eq!(t.shutdowns(), 1);
        assert!(entry.tools.is_empty());
        assert!(entry.prompts.is_empty());
        assert!(entry.transport.is_none());
        assert!(matches!(entry.status, McpServerStatus::Failed(_)));
    }

    #[tokio::test]
    async fn disable_purges_entry_and_published_view() {
        let dir = tempfile::tempdir().unwrap();
        let t = FakeTransport::new();
        let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);
        inner.entries[0].origin = dir.path().join(MCP_TOML);

        assert!(handle.resolve(TOOL_NAME).is_some());
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert_eq!(tools[0]["name"], TOOL_SEARCH_TOOL_NAME);

        handle_toggle(&mut inner, "srv", false).await;
        publish(&inner, &handle.index, &handle.snapshot);

        let entry = &inner.entries[0];
        assert_eq!(t.shutdowns(), 1);
        assert!(entry.tools.is_empty());
        assert!(entry.transport.is_none());
        assert_eq!(entry.status, McpServerStatus::Disabled);
        assert!(handle.resolve(TOOL_NAME).is_none());
        assert!(matches!(
            handle.handle.list_resources("srv").await,
            Err(McpError::UnknownServer { .. })
        ));
        let mut tools = json!([]);
        handle.extend_tools(&mut tools, ToolDeferral::Client);
        assert!(tools.as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn reserved_executor_toggle_never_creates_or_persists_config() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("new-config-dir/mcp.toml");
        let transport = FakeTransport::new();
        let (mut inner, _handle) = setup(vec![fake_entry(
            EXECUTOR_SERVER_NAME,
            Arc::clone(&transport) as _,
        )]);
        inner.entries[0].origin = path.clone();

        handle_toggle(&mut inner, EXECUTOR_SERVER_NAME, false).await;
        let created = timeout(Duration::from_millis(100), async {
            while !path.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            created.is_err(),
            "executor toggle created {}",
            path.display()
        );
        assert!(inner.entries[0].transport.is_none());
        assert_eq!(inner.entries[0].status, McpServerStatus::Disabled);
        assert_eq!(transport.shutdowns(), 1);
    }

    /// Regression: the lock-free refactor fixed a case where `call_tool` held the inner read
    /// lock across the transport await, so any in-flight call blocked every publish behind it.
    /// The rendezvous here stays deterministic: the call signals on `call_entered`, the test
    /// waits for that signal, then calls `publish` while the call is still parked on `call_gate`.
    #[tokio::test]
    async fn slow_tool_call_does_not_block_publish() {
        let t = FakeTransport::new();
        let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);

        let held = t.call_gate.lock().await;
        let call_handle = {
            let handle = handle.clone();
            tokio::spawn(async move { handle.call_tool(TOOL_NAME, &json!({})).await.unwrap() })
        };

        t.call_entered.notified().await;
        inner.generation += 1;
        publish(&inner, &handle.index, &handle.snapshot);
        assert_eq!(handle.snapshot.load().generation, 1);

        drop(held);
        call_handle.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_command_drains_and_acks() {
        let (t1, t2) = (FakeTransport::new(), FakeTransport::new());
        let inner = McpManagerInner {
            entries: vec![
                fake_entry("a", Arc::clone(&t1) as _),
                fake_entry("b", Arc::clone(&t2) as _),
            ],
            generation: 0,
            executor_push: None,
            tools_changed_rx: None,
        };
        let index = Arc::new(ArcSwap::from_pointee(ToolIndex::default()));
        let snapshot = Arc::new(ArcSwap::from_pointee(McpSnapshot::default()));
        let (cmd_tx, cmd_rx) = unbounded_channel();
        let loop_task = tokio::spawn(run(
            inner,
            Arc::clone(&index),
            Arc::clone(&snapshot),
            cmd_rx,
            watch::channel(()).0,
        ));

        let (ack_tx, ack_rx) = oneshot::channel();
        cmd_tx.send(McpCommand::Shutdown { ack: ack_tx }).unwrap();
        ack_rx.await.unwrap();
        loop_task.await.unwrap();

        assert_eq!(t1.shutdowns(), 1);
        assert_eq!(t2.shutdowns(), 1);
        assert!(snapshot.load().infos.iter().all(|i| i.tool_count == 0));
    }

    #[tokio::test]
    async fn toggles_persist_in_order_before_shutdown_ack() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MCP_TOML);
        let entries = ["a", "b"].map(|name| ServerEntry {
            origin: path.clone(),
            ..fake_entry(name, FakeTransport::new())
        });
        let (cmd_tx, cmd_rx) = unbounded_channel();
        let loop_task = tokio::spawn(run(
            McpManagerInner {
                entries: entries.into(),
                generation: 0,
                executor_push: None,
                tools_changed_rx: None,
            },
            Arc::new(ArcSwap::from_pointee(ToolIndex::default())),
            Arc::new(ArcSwap::from_pointee(McpSnapshot::default())),
            cmd_rx,
            watch::channel(()).0,
        ));

        for (server, enabled) in [("a", false), ("b", false), ("a", true)] {
            let server = server.into();
            cmd_tx.send(McpCommand::Toggle { server, enabled }).unwrap();
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        cmd_tx.send(McpCommand::Shutdown { ack: ack_tx }).unwrap();
        ack_rx.await.unwrap();

        let doc: DocumentMut = fs::read_to_string(&path).unwrap().parse().unwrap();
        assert_eq!(doc["mcp"]["a"]["enabled"].as_bool(), Some(true));
        assert_eq!(doc["mcp"]["b"]["enabled"].as_bool(), Some(false));
        loop_task.await.unwrap();
    }

    #[test]
    fn executor_core_tools_are_bare_sorted_and_never_deferred() {
        let mut entry = fake_entry(EXECUTOR_SERVER_NAME, FakeTransport::new());
        entry.tools = ["zeta", "alpha"]
            .into_iter()
            .map(|name| McpToolDef {
                qualified_name: intern(published_tool_name(EXECUTOR_SERVER_NAME, name)),
                raw_name: name.into(),
                description: name.into(),
                input_schema: json!({"type": "object"}),
                audience: ToolAudience::MODEL,
                always_load: true,
                deferrable: false,
            })
            .collect();
        let (inner, session) = setup(vec![entry]);
        assert_eq!(session.wire_names(), ["alpha", "zeta"]);
        assert_eq!(session.resolve("executor.alpha"), None);
        assert_eq!(session.resolve("alpha").as_deref(), Some("alpha"));

        let (_, session) = setup(vec![inner.entries.into_iter().next().unwrap()]);
        for deferral in [ToolDeferral::Client, ToolDeferral::Native] {
            let mut tools = json!([]);
            session.extend_tools(&mut tools, deferral);
            assert_eq!(tool_names(&tools), ["alpha", "zeta"]);
            assert!(!tool_names(&tools).contains(&TOOL_SEARCH_TOOL_NAME));
            assert!(
                tools
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|tool| { tool.get(DEFER_LOADING_KEY).is_none() })
            );
        }
    }

    #[test]
    fn is_valid_tool_name_enforces_wire_format() {
        use config::is_valid_tool_name;
        // Valid: alphanumeric, underscore, hyphen, 1-64 chars
        assert!(is_valid_tool_name("search"));
        assert!(is_valid_tool_name("web_search"));
        assert!(is_valid_tool_name("my-tool"));
        assert!(is_valid_tool_name(&"a".repeat(64)));
        // Invalid: empty, dots, special chars, too long
        assert!(!is_valid_tool_name(""));
        assert!(!is_valid_tool_name("web.search"));
        assert!(!is_valid_tool_name("admin.delete"));
        assert!(!is_valid_tool_name("tool!"));
        assert!(!is_valid_tool_name("*"));
        assert!(!is_valid_tool_name(&"a".repeat(65)));
    }

    const PROMPT_DISPLAY: &str = "srv:p";
    const PROMPT_QUALIFIED: &str = "srv.p";
    const ARG_A: &str = "a";
    const ARG_B: &str = "b";
    const ARG_C: &str = "c";

    #[test_case(&[(ARG_A, false), (ARG_B, false)], "x  y z", &[(ARG_A, "x"), (ARG_B, "y z")] ; "last_takes_rest")]
    #[test_case(&[(ARG_A, false), (ARG_B, false)], "x\ty", &[(ARG_A, "x"), (ARG_B, "y")] ; "tab_separates")]
    #[test_case(&[(ARG_A, false), (ARG_B, false)], "  x  ", &[(ARG_A, "x")] ; "fewer_words_than_args")]
    #[test_case(&[(ARG_A, false)], "", &[] ; "empty_args")]
    #[test_case(&[], "ignored", &[] ; "prompt_without_args")]
    fn resolve_fills_args_in_order(args: &[(&str, bool)], input: &str, expected: &[(&str, &str)]) {
        let resolved = McpPromptInfo::new(PROMPT_DISPLAY, PROMPT_QUALIFIED, args)
            .resolve(input)
            .unwrap();
        let expected: HashMap<String, String> = expected
            .iter()
            .map(|&(k, v)| (k.into(), v.into()))
            .collect();
        assert_eq!(resolved.arguments, expected);
        assert_eq!(resolved.qualified_name, PROMPT_QUALIFIED);
    }

    #[test]
    fn resolve_reports_missing_required_args() {
        let prompt = McpPromptInfo::new(
            PROMPT_DISPLAY,
            PROMPT_QUALIFIED,
            &[(ARG_A, true), (ARG_B, true), (ARG_C, false)],
        );
        assert_eq!(
            prompt.resolve("x").unwrap_err(),
            format!("{USAGE_PREFIX} /{PROMPT_DISPLAY} <{ARG_B}>")
        );
    }
}
