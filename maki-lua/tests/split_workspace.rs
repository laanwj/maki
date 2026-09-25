mod common;

use std::sync::Arc;

use maki_agent::CancelToken;
use maki_agent::tools::ToolRegistry;
use maki_lua::PluginHost;

const EXECUTOR_CWD: &str = "/executor/workspace";
const PROBE_TOOL: &str = "workspace_probe";

#[test]
fn lua_prompt_and_tool_descriptions_use_the_session_workspace() {
    let registry = Arc::clone(ToolRegistry::global_arc());
    let host = PluginHost::new(Arc::clone(&registry)).unwrap();
    host.load_source(
        "workspace_probe",
        r#"
maki.api.register_tool({
  name = "workspace_describer",
  description = "workspace tool at {cwd}",
  schema = { type = "object", properties = {} },
  handler = function() return "ok" end,
})
maki.api.register_tool({
  name = "workspace_probe",
  description = "report model-facing cwd strings",
  schema = { type = "object", properties = {} },
  handler = function(_, ctx)
    local prompt, prompt_err = maki.agent.system_prompt(ctx, {
      prompt_id = "system",
      instructions = false,
    })
    if not prompt then return nil, prompt_err end
    local defs, tools_err = maki.agent.tools(ctx, {
      audience = "main",
      only = { "workspace_describer" },
    })
    if not defs then return nil, tools_err end
    return prompt .. "\n" .. defs[1].description
  end,
})
"#,
    )
    .unwrap();
    let chat = common::Chat::live();
    let (mut ctx, _events) =
        common::call_ctx(&registry, chat.id, &CancelToken::none(), "workspace-call");
    ctx.cwd_override = Some(EXECUTOR_CWD.into());

    let done = common::exec(&registry, PROBE_TOOL, serde_json::json!({}), &ctx);
    let output = common::done_result(&done).unwrap();

    assert!(
        output.contains("Working directory: /executor/workspace"),
        "{output}"
    );
    assert!(
        output.contains("workspace tool at /executor/workspace"),
        "{output}"
    );
    drop(host);
}
