//! Shared wire types for maki's executor endpoint. These ride rmcp's normal
//! messages; no second RPC implementation is involved.

use rmcp::model::{MetaObject, RequestMetaObject, Tool};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const EXECUTOR_SERVER_NAME: &str = "executor";
pub const EXECUTOR_SOCKET_ENV: &str = "MAKI_EXECUTOR_SOCKET";
pub const EXECUTOR_MAX_LINE_BYTES: usize = 64 * 1024 * 1024;
pub const EXECUTOR_PUSH_META_KEY: &str = "maki.executor";
pub const CALL_META_KEY: &str = "maki.call";
pub const CALL_ROUTE_META_KEY: &str = "maki.route";
pub const CALL_EVENTS_META_KEY: &str = "maki.events";
pub const WORKSPACE_METHOD: &str = "maki.workspace";
pub const UPDATE_DOWNSTREAM_METHOD: &str = "maki.update_downstream";
pub const TOOL_OUTPUT_NOTIFICATION_METHOD: &str = "maki.tool_output";
pub const TOOL_PROGRESS_NOTIFICATION_METHOD: &str = "maki.tool_progress";
pub const LOG_NOTIFICATION_METHOD: &str = "maki.log";
pub const INSTRUCTIONS_META_KEY: &str = "maki.instructions";
pub const TOOL_POLICY_META_KEY: &str = "maki.tool_policy";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceResult {
    pub cwd: String,
}

/// Params for maki/update_downstream: the full list of enabled downstream
/// stdio servers the executor should run. The executor replaces its entire
/// downstream configuration with this list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateDownstreamParams {
    pub servers: Vec<super::push::StdioServerPush>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogPayload {
    pub record: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutorToolPolicy {
    pub audiences: u8,
    /// Whether this tool enters the model's tool array upfront. Defaults to
    /// true for backward compatibility with executors that only set audiences.
    #[serde(default = "default_true")]
    pub always_load: bool,
    /// Whether this tool can be deferred behind tool_search. Defaults to
    /// false for backward compatibility (builtin executor tools are never
    /// deferred).
    #[serde(default)]
    pub deferrable: bool,
}

fn default_true() -> bool {
    true
}

impl ExecutorToolPolicy {
    pub fn from_tool(tool: &Tool) -> Result<Option<Self>, serde_json::Error> {
        tool.meta
            .as_ref()
            .and_then(|meta| meta.0.get(TOOL_POLICY_META_KEY))
            .cloned()
            .map(serde_json::from_value)
            .transpose()
    }

    pub fn into_meta(self) -> Result<MetaObject, serde_json::Error> {
        result_meta(TOOL_POLICY_META_KEY, self)
    }
}

/// Every executor call names its conversation and output policy explicitly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallMetadata {
    pub session_id: Option<String>,
    pub task_id: Option<String>,
    pub output_mode: crate::tools::ToolOutputMode,
    pub planning: bool,
}

impl CallMetadata {
    pub fn into_meta(self) -> Result<RequestMetaObject, serde_json::Error> {
        let value = serde_json::to_value(self)?;
        let Value::Object(call) = value else {
            unreachable!("CallMetadata serializes as an object");
        };
        let mut meta = serde_json::Map::new();
        meta.insert(CALL_META_KEY.into(), Value::Object(call));
        Ok(RequestMetaObject::from(meta))
    }

    pub fn from_meta(meta: &RequestMetaObject) -> Result<Option<Self>, serde_json::Error> {
        meta.0
            .0
            .get(CALL_META_KEY)
            .cloned()
            .map(serde_json::from_value)
            .transpose()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolOutputParams {
    /// Server-side outer call id, never a nested event's id.
    pub id: String,
    /// Explicit brain-side subscription id.
    pub route: String,
    pub sequence: u64,
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolProgressParams {
    pub id: String,
    pub route: String,
    pub sequence: u64,
    pub payload: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolEventCount {
    pub count: u64,
}

pub fn result_meta(key: &str, value: impl Serialize) -> Result<MetaObject, serde_json::Error> {
    let mut meta = serde_json::Map::new();
    meta.insert(key.into(), serde_json::to_value(value)?);
    Ok(MetaObject(meta))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::tools::ToolOutputMode;

    #[test]
    fn call_metadata_is_exact_and_typed() {
        let metadata = CallMetadata {
            session_id: Some("session-1".into()),
            task_id: None,
            output_mode: ToolOutputMode::Compact,
            planning: true,
        };
        let encoded = serde_json::to_value(&metadata).unwrap();
        assert_eq!(
            encoded,
            json!({"session_id": "session-1", "task_id": null, "output_mode": "compact", "planning": true})
        );
        assert_eq!(
            serde_json::from_value::<CallMetadata>(encoded).unwrap(),
            metadata
        );
        for invalid in [
            json!({"session_id": null, "task_id": null}),
            json!({"session_id": null, "task_id": null, "output_mode": "brief", "planning": false}),
            json!({"session_id": null, "task_id": null, "output_mode": "full"}),
            json!({"session_id": null, "task_id": null, "output_mode": "full", "planning": false, "extra": true}),
        ] {
            assert!(serde_json::from_value::<CallMetadata>(invalid).is_err());
        }
    }

    #[test]
    fn call_metadata_uses_the_outer_request_meta_object() {
        let metadata = CallMetadata {
            session_id: None,
            task_id: Some("task-1".into()),
            output_mode: ToolOutputMode::Full,
            planning: false,
        };
        let meta = metadata.clone().into_meta().unwrap();
        assert!(meta.0.0.contains_key(CALL_META_KEY));
        assert_eq!(CallMetadata::from_meta(&meta).unwrap(), Some(metadata));
        assert_eq!(
            CallMetadata::from_meta(&RequestMetaObject::new()).unwrap(),
            None
        );
    }

    #[test]
    fn notification_payloads_reject_unknown_fields() {
        assert!(
            serde_json::from_value::<ToolProgressParams>(
                json!({"id": "one", "payload": {"line": 2}, "extra": false})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<LogPayload>(
                json!({"record": {"valid": true}, "extra": false})
            )
            .is_err()
        );
    }

    #[test]
    fn log_payload_is_structured_and_the_old_protocol_is_absent_from_production() {
        let encoded = serde_json::to_value(LogPayload {
            record: json!({"fields": {"message": "typed", "answer": 42}}),
        })
        .unwrap();
        assert_eq!(
            encoded,
            json!({"record": {"fields": {"message": "typed", "answer": 42}}})
        );
        assert!(encoded.get("line").is_none());
        assert_eq!(LOG_NOTIFICATION_METHOD, "maki.log");
        for source in [
            include_str!("transport.rs"),
            include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../src/cmd/serve.rs")),
            include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../src/setup.rs")),
        ] {
            assert!(!source.contains("maki/log"));
        }
        let transport = include_str!("transport.rs");
        for old_transport in ["flume::", "smol::", "isahc::"] {
            assert!(!transport.contains(old_transport));
        }
    }
}
