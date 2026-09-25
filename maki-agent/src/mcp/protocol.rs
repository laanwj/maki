use serde::{Deserialize, Serialize};

pub const EXECUTOR_MAX_LINE_BYTES: usize = 64 * 1024 * 1024;
pub const WORKSPACE_METHOD: &str = "maki.workspace";
pub const TOOL_OUTPUT_NOTIFICATION_METHOD: &str = "maki.tool_output";
pub const INSTRUCTIONS_META_KEY: &str = "maki.instructions";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceResult {
    pub cwd: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolOutputParams {
    pub id: String,
    pub content: String,
}
