use std::sync::Arc;

use maki_agent::tools::ToolRegistry;
use maki_lua::PluginHost;
use test_case::test_case;

#[test_case("completion", include_str!("../../plugins/completion/tests/spec.lua") ; "completion_plugin_spec")]
#[test_case("edit", include_str!("../../plugins/edit/tests/spec.lua") ; "edit_plugin_spec")]
#[test_case("index", include_str!("../../plugins/index/tests/spec.lua") ; "index_plugin_spec")]
#[test_case("lib", include_str!("../../plugins/lib/tests/spec.lua") ; "lib_spec")]
#[test_case("list", include_str!("../../plugins/list/tests/spec.lua") ; "list_plugin_spec")]
#[test_case("memory", include_str!("../../plugins/memory/tests/spec.lua") ; "memory_plugin_spec")]
#[test_case("plan", include_str!("../../plugins/plan/tests/spec.lua") ; "plan_plugin_spec")]
#[test_case("question", include_str!("../../plugins/question/tests/spec.lua") ; "question_plugin_spec")]
#[test_case("skill", include_str!("../../plugins/skill/tests/spec.lua") ; "skill_plugin_spec")]
#[test_case("task", include_str!("../../plugins/task/tests/spec.lua") ; "task_plugin_spec")]
#[test_case("thinking", include_str!("../../plugins/thinking/tests/spec.lua") ; "thinking_plugin_spec")]
#[test_case("view_image", include_str!("../../plugins/view_image/tests/spec.lua") ; "view_image_plugin_spec")]
#[test_case("websearch", include_str!("../../plugins/websearch/tests/spec.lua") ; "websearch_plugin_spec")]
#[test_case("write", include_str!("../../plugins/write/tests/spec.lua") ; "write_plugin_spec")]
fn plugin_spec(name: &str, spec: &str) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(&format!("{name}_spec"), spec)
        .unwrap_or_else(|e| panic!("{name} spec failed:\n{e}"));
}

#[test]
fn newplan_command_spec() {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let source = format!(
        r#"
local registered
local notices = {{}}
local reply = {{ path = nil, err = nil }}
maki.api.register_command = function(spec)
  registered = spec
end
maki.session.new_plan = function()
  return reply.path, reply.err
end
maki.notify = function(text, level, opts)
  notices[#notices + 1] = {{ text = text, level = level, opts = opts }}
end

{}

assert(registered.name == "/newplan")
assert(registered.description:find("without clearing session history", 1, true))
reply.path = "/tmp/fresh-plan.md"
registered.handler()
assert(#notices == 1)
assert(notices[1].text == reply.path)
assert(notices[1].opts.title == "new plan")

reply.path = nil
reply.err = "allocation failed"
registered.handler()
assert(#notices == 2)
assert(notices[2].text == reply.err)
assert(notices[2].level == "error")
"#,
        include_str!("../../plugins/newplan/init.lua")
    );
    host.load_source("newplan_spec", &source)
        .unwrap_or_else(|e| panic!("newplan spec failed:\n{e}"));
}
