mod common;

use std::fs;
use std::sync::Arc;

use maki_agent::CancelToken;
use maki_agent::tools::ToolRegistry;
use maki_config::PluginsConfig;
use maki_lua::{
    DiscoveredPackage, HostRole, InitFiles, Interaction, Origin, PluginError, PluginHost,
    PluginPermissions, Requested,
};
use maki_providers::test_support::isolated_home;

const EXECUTOR_MARK: &str = "executor_autoload";

fn plugins() -> PluginsConfig {
    PluginsConfig {
        enabled: true,
        names: [
            "bash", "newplan", "plan", "read", "skill", "task", "webfetch",
        ]
        .map(str::to_owned)
        .into(),
        packages: Vec::new(),
        opts: Default::default(),
    }
}

fn source_path(relative: &str, source: &str) {
    let path = maki_storage::paths::config_dir().unwrap().join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, source).unwrap();
}

#[test]
fn role_hosts_load_their_own_builtins_and_autoload_sources() {
    let _home = isolated_home();
    source_path(
        "lua/helper.lua",
        "return { tool_name = 'executor_autoload', command_name = 'brain-autoload-from-module' }",
    );
    source_path(
        "autoload/executor/tool.lua",
        &format!(
            r#"
            local helper = require("helper")
            assert(helper.tool_name == {EXECUTOR_MARK:?})
            maki.api.register_tool({{
                name = helper.tool_name,
                description = "executor autoload",
                schema = {{ type = "object", properties = {{}} }},
                handler = function() return "ok" end,
            }})
            "#
        ),
    );
    source_path(
        "autoload/brain/command.lua",
        r#"
        local helper = require("helper")
        maki.api.register_command({
            name = helper.command_name,
            handler = function() end,
        })
        "#,
    );

    let executor_registry = Arc::new(ToolRegistry::new());
    let mut executor = PluginHost::executor(Arc::clone(&executor_registry)).unwrap();
    executor.load_builtins(&plugins()).unwrap();
    executor
        .load_init_files(InitFiles::Global, &mut Vec::new())
        .unwrap();
    assert!(executor_registry.has(EXECUTOR_MARK));
    assert!(executor_registry.has("bash"));
    assert!(executor_registry.has("read"));
    assert!(executor_registry.has("webfetch"));
    assert!(!executor_registry.has("skill"));
    assert!(!executor_registry.has("task"));
    assert!(!executor_registry.has("plan_write"));
    assert!(
        !executor
            .command_reader()
            .load()
            .commands
            .iter()
            .any(|command| command.name.as_ref() == "/newplan")
    );

    let brain_registry = Arc::new(ToolRegistry::new());
    let mut brain = PluginHost::with_role(
        Arc::clone(&brain_registry),
        HostRole::Brain,
        Interaction::None,
        true,
    )
    .unwrap();
    brain.load_builtins(&plugins()).unwrap();
    brain
        .load_init_files(InitFiles::Global, &mut Vec::new())
        .unwrap();
    assert!(!brain_registry.has(EXECUTOR_MARK));
    assert!(!brain_registry.has("read"));
    assert!(!brain_registry.has("webfetch"));
    assert!(brain_registry.tool_view("webfetch").is_some());
    assert!(brain_registry.has("skill"));
    assert!(brain_registry.has("task"));
    assert!(brain_registry.has("plan_write"));
    assert!(brain_registry.has("plan_read"));
    assert!(
        brain
            .command_reader()
            .load()
            .commands
            .iter()
            .any(|command| command.name.as_ref() == "/newplan")
    );
    assert!(
        brain
            .command_reader()
            .load()
            .commands
            .iter()
            .any(|command| command.name.as_ref() == "/brain-autoload-from-module")
    );

    let single_registry = Arc::new(ToolRegistry::new());
    let mut single = PluginHost::new(Arc::clone(&single_registry)).unwrap();
    single.load_builtins(&plugins()).unwrap();
    assert!(single_registry.has("plan_write"));
    assert!(
        single
            .command_reader()
            .load()
            .commands
            .iter()
            .any(|command| command.name.as_ref() == "/newplan")
    );
    single
        .load_init_files(InitFiles::Global, &mut Vec::new())
        .unwrap();
    assert!(single_registry.has(EXECUTOR_MARK));
    assert!(
        single
            .command_reader()
            .load()
            .commands
            .iter()
            .any(|command| command.name.as_ref() == "/brain-autoload-from-module")
    );
    single
        .load_source(
            "role-query",
            r#"if maki.fn.has("split") ~= 0 then error("single-process is not split") end"#,
        )
        .unwrap();
}

const REGISTER_TOOL: &str = r#"
maki.api.register_tool({
    name = "rogue",
    description = "must not register",
    schema = { type = "object", properties = {} },
    handler = function() return "rogue" end,
})
"#;

#[test]
fn brain_builtin_authority_comes_from_the_load_not_its_owner_name() {
    let registry = Arc::new(ToolRegistry::new());
    let mut brain = PluginHost::with_role(
        Arc::clone(&registry),
        HostRole::Brain,
        Interaction::None,
        true,
    )
    .unwrap();
    brain.load_builtins(&plugins()).unwrap();
    assert!(registry.has("task"));

    let conflict = brain.load_source("task", REGISTER_TOOL).unwrap_err();
    assert!(conflict.to_string().contains("non-bundled"), "{conflict}");
    assert!(registry.has("task"));
    assert!(!registry.has("rogue"));

    let denied = brain.load_source("autoload", REGISTER_TOOL).unwrap_err();
    assert!(denied.to_string().contains("executor-role"), "{denied}");
    assert!(!registry.has("rogue"));
    assert!(registry.has("task"));
}

fn wrong_role_package() -> tempfile::TempDir {
    let package = tempfile::TempDir::new().unwrap();
    fs::create_dir_all(package.path().join("plugin")).unwrap();
    fs::write(package.path().join("plugin.toml"), "role = \"brain\"").unwrap();
    fs::write(package.path().join("plugin/init.lua"), REGISTER_TOOL).unwrap();
    package
}

fn discovered(name: &str, package: &tempfile::TempDir) -> DiscoveredPackage {
    DiscoveredPackage {
        name: name.to_owned(),
        dir: package.path().to_path_buf(),
        eager: true,
        requested: Requested::none(),
        origin: Origin::Fetched {
            src: "https://example.com/wrong-role".to_owned(),
        },
        revision_guard: None,
    }
}

fn executor_host() -> (Arc<ToolRegistry>, PluginHost) {
    let registry = Arc::new(ToolRegistry::new());
    let host = PluginHost::with_role(
        Arc::clone(&registry),
        HostRole::Executor,
        Interaction::None,
        true,
    )
    .unwrap();
    (registry, host)
}

#[test]
fn function_entrypoint_rejects_mismatched_role_before_registration() {
    let package = wrong_role_package();
    let (registry, host) = executor_host();
    let error = host
        .load_package(
            "wrong",
            package.path(),
            PluginPermissions::trusted(),
            Default::default(),
        )
        .unwrap_err();
    assert!(matches!(error, PluginError::RoleMismatch { .. }), "{error}");
    assert!(!registry.has("rogue"));
}

#[test]
fn custom_loader_rejects_mismatched_role_before_registration() {
    let package = wrong_role_package();
    let (registry, host) = executor_host();
    host.send_global_init_lua(
        r#"
maki.pack.add({
  { src = "https://example.com/custom", name = "custom" },
}, {
  load = function()
    maki.api.register_tool({
      name = "rogue",
      description = "must not register",
      schema = { type = "object", properties = {} },
      handler = function() return "rogue" end,
    })
  end,
})
"#
        .to_owned(),
        None,
    )
    .unwrap();
    let declared = host.declared_packages().unwrap();
    let packages = vec![discovered("custom", &package)];
    let config = PluginsConfig::from_plugins_and_packages(Default::default(), &["custom".into()]);

    let failures = host.load_declared_packages(&packages, &declared, &config);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].contains("declared role: brain"), "{failures:?}");
    assert!(!registry.has("rogue"));
}

#[test]
fn executor_ui_and_brain_writes_fail_while_local_resources_stay_available() {
    let (registry, host) = executor_host();
    host.load_source_with_permissions(
        "role_matrix",
        r#"
local denied = {
  { "command", function()
    maki.api.register_command({ name = "never", handler = function() end })
  end },
  { "set_prompt", function()
    maki.api.set_prompt({ prompt = "system", slot = "identity", content = "never" })
  end },
  { "register_permission_rule", function()
    maki.api.register_permission_rule({ tool = "read", scope = "x", effect = "allow" })
  end },
  { "keymap.set", function()
    maki.keymap.set("i", "<C-x>", function() end)
  end },
  { "keymap.del", function() maki.keymap.del("i", "<C-x>") end },
  { "task", function() maki.task.list() end },
  { "plan", function() maki.plan.read() end },
  { "model", function() maki.model.get() end },
  { "open_editor", function() maki.ui.open_editor("never") end },
}
for _, check in ipairs(denied) do
  local name, call = check[1], check[2]
  local ok, err = pcall(call)
  assert(not ok, name .. " was accepted")
  assert(
    tostring(err):find("not available in executor-role plugins", 1, true),
    name .. " returned the wrong error: " .. tostring(err)
  )
end

local ranked = maki.text.fuzzy_list("read", { "write", "read" })
assert(ranked[1].text == "read")
maki.mcp.register_resource({
  uri = "maki://role-matrix/available",
  read = function() return "available" end,
})
maki.ui.flash("allowed executor flash")
maki.api.register_tool({
  name = "window_gate",
  description = "verify the executor window role gate",
  schema = { type = "object", properties = {} },
  handler = function()
    local buf = maki.ui.buf({ scratch = true })
    local ok, err = pcall(function() maki.ui.open_win(buf, {}) end)
    assert(not ok, "open_win was accepted")
    assert(tostring(err):find("not available in executor-role plugins", 1, true), tostring(err))
    return "window gate passed"
  end,
})
"#,
        PluginPermissions::trusted(),
    )
    .unwrap();
    assert!(
        host.registered_resources()
            .unwrap()
            .contains(&"maki://role-matrix/available".to_owned())
    );

    let chat = common::Chat::live();
    let (ctx, _events) =
        common::call_ctx(&registry, chat.id, &CancelToken::none(), "window-gate-call");
    let done = common::exec(&registry, "window_gate", serde_json::json!({}), &ctx);
    assert_eq!(common::done_result(&done).unwrap(), "window gate passed");
}
