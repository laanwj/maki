//! Plan tools against a real host. The session selects the path; model input
//! cannot name it, and Build mode retains the association while implementing.

use std::sync::Arc;

use maki_agent::agent::tool_dispatch;
use maki_agent::tools::test_support::{stub_ctx, stub_ctx_with};
use maki_agent::tools::{CallOrigin, ToolAudience, ToolReach, ToolRegistry};
use maki_agent::{AgentEvent, AgentMode, EventSender, ToolDoneEvent};
use maki_config::Permission;
use maki_lua::PluginHost;
use maki_lua::test_support::runtime;
use serde_json::{Value, json};

const PLAN_SRC: &str = include_str!("../../plugins/plan/init.lua");

fn host_with_plan() -> (Arc<ToolRegistry>, PluginHost) {
    let registry = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(Arc::clone(&registry)).unwrap();
    host.load_source("plan", PLAN_SRC).unwrap();
    (registry, host)
}

fn run_with_path(
    registry: &Arc<ToolRegistry>,
    mode: &AgentMode,
    plan_path: Option<&str>,
    tool: &str,
    input: Value,
) -> ToolDoneEvent {
    let mut ctx = stub_ctx(mode);
    ctx.plan_path = plan_path.map(Into::into);
    ctx.plan_path = ctx.plan_path.or_else(|| mode.plan_path().map(Into::into));
    ctx.registry = Arc::clone(registry);
    runtime().block_on(tool_dispatch::run(
        "t1".into(),
        tool,
        &input,
        &ctx,
        CallOrigin::Model,
    ))
}

fn run(registry: &Arc<ToolRegistry>, mode: &AgentMode, tool: &str, input: Value) -> ToolDoneEvent {
    run_with_path(registry, mode, None, tool, input)
}

fn plan_mode(dir: &tempfile::TempDir) -> (AgentMode, String) {
    let path = dir.path().join("plans/related-tolerant-gar.md");
    let path = path.to_string_lossy().into_owned();
    (AgentMode::Plan((&path).into()), path)
}

#[test]
fn plan_write_writes_the_selected_path_not_model_input() {
    let dir = tempfile::tempdir().unwrap();
    let (_mode, path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();
    let decoy = dir.path().join("decoy.md");

    let done = run_with_path(
        &registry,
        &AgentMode::Build,
        Some(&path),
        "plan_write",
        json!({ "content": "# Plan\n", "path": decoy }),
    );

    assert!(!done.is_error, "got: {}", done.output.as_text());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "# Plan\n");
    assert!(!dir.path().join("decoy.md").exists());
    assert_eq!(done.written_path.as_deref(), Some(path.as_str()));
    assert!(!done.output.as_text().contains(&path));
}

#[test]
fn plan_tools_work_in_build_mode_with_an_association() {
    let dir = tempfile::tempdir().unwrap();
    let (_mode, path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();

    let done = run_with_path(
        &registry,
        &AgentMode::Build,
        Some(&path),
        "plan_write",
        json!({ "content": "alpha beta" }),
    );
    assert!(!done.is_error, "got: {}", done.output.as_text());

    let done = run_with_path(
        &registry,
        &AgentMode::Build,
        Some(&path),
        "plan_read",
        json!({}),
    );
    assert_eq!(done.output.as_text(), "alpha beta");
    assert!(!done.is_error);

    let done = run_with_path(
        &registry,
        &AgentMode::Build,
        Some(&path),
        "plan_edit",
        json!({ "old_string": "beta", "new_string": "gamma" }),
    );
    assert!(!done.is_error, "got: {}", done.output.as_text());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "alpha gamma");
}

#[test]
fn plan_tools_error_without_a_plan_file() {
    let (registry, _host) = host_with_plan();
    for (tool, input) in [
        ("plan_read", json!({})),
        ("plan_write", json!({ "content": "x" })),
        ("plan_edit", json!({ "old_string": "a", "new_string": "b" })),
    ] {
        let done = run(&registry, &AgentMode::Build, tool, input);
        assert!(done.is_error, "{tool} must fail when there is no plan");
        assert!(
            done.output.as_text().contains("this session has none"),
            "{tool}: {}",
            done.output.as_text()
        );
    }
}

#[test]
fn plan_read_reports_missing_then_content() {
    let dir = tempfile::tempdir().unwrap();
    let (mode, _path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();

    let done = run(&registry, &mode, "plan_read", json!({}));
    assert_eq!(done.output.as_text(), "(no plan written yet)");
    assert!(!done.is_error);

    run(
        &registry,
        &mode,
        "plan_write",
        json!({ "content": "the plan" }),
    );
    let done = run(&registry, &mode, "plan_read", json!({}));
    assert_eq!(done.output.as_text(), "the plan");
    assert!(!done.is_error);
}

#[test]
fn plan_edit_without_a_plan_points_at_plan_write() {
    let dir = tempfile::tempdir().unwrap();
    let (mode, _path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();

    let done = run(
        &registry,
        &mode,
        "plan_edit",
        json!({ "old_string": "a", "new_string": "b" }),
    );
    assert!(done.is_error);
    assert!(done.output.as_text().contains("plan_write"));
}

#[test]
fn plan_edit_rejects_duplicates_without_modifying_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let (mode, path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();
    run(
        &registry,
        &mode,
        "plan_write",
        json!({ "content": "dup dup" }),
    );

    let done = run(
        &registry,
        &mode,
        "plan_edit",
        json!({ "old_string": "dup", "new_string": "x" }),
    );
    assert!(done.is_error);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "dup dup");

    let done = run(
        &registry,
        &mode,
        "plan_edit",
        json!({ "old_string": "dup", "new_string": "x", "replace_all": true }),
    );
    assert!(!done.is_error, "{}", done.output.as_text());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "x x");
}

#[test_case::test_case(false, true ; "native_fallback_without_plan_plugin")]
#[test_case::test_case(true, false ; "native_write_blocked_when_plan_tools_own_file")]
fn native_plan_write_only_works_while_tools_do_not_own_it(with_plan: bool, expect_write: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (mode, path) = plan_mode(&dir);
    let registry = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(Arc::clone(&registry)).unwrap();
    if with_plan {
        host.load_source("plan", PLAN_SRC).unwrap();
    }
    host.load_source("write", include_str!("../../plugins/write/init.lua"))
        .unwrap();

    let done = run(
        &registry,
        &mode,
        "write",
        json!({ "path": path, "content": "native" }),
    );

    assert_eq!(!done.is_error, expect_write, "{}", done.output.as_text());
    if expect_write {
        assert_eq!(std::fs::read_to_string(path).unwrap(), "native");
    } else {
        assert_eq!(
            done.output.as_text(),
            maki_agent::tools::PLAN_WRITE_TOOLS_ONLY
        );
        assert!(!std::path::Path::new(&path).exists());
    }
}

#[test]
fn malformed_write_does_not_change_existing_plan_state() {
    let dir = tempfile::tempdir().unwrap();
    let (mode, path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();
    run(
        &registry,
        &mode,
        "plan_write",
        json!({ "content": "keep me" }),
    );

    let done = run(&registry, &mode, "plan_write", json!({}));

    assert!(done.is_error);
    assert_eq!(std::fs::read_to_string(path).unwrap(), "keep me");
}

#[test]
fn plan_tools_declare_session_reach_without_prompt_scopes() {
    let (registry, _host) = host_with_plan();
    for (tool, permission, input) in [
        ("plan_read", Permission::SessionRead, json!({})),
        (
            "plan_write",
            Permission::SessionWrite,
            json!({ "content": "x" }),
        ),
        (
            "plan_edit",
            Permission::SessionWrite,
            json!({ "old_string": "a", "new_string": "b" }),
        ),
    ] {
        let entry = registry.get(tool).expect("plan tool registered");
        assert_eq!(entry.tool.audience(), ToolAudience::MAIN, "{tool}");
        assert_eq!(
            entry.tool.reach(),
            Some(ToolReach::Capability {
                permission,
                prompted: false,
            }),
            "{tool}"
        );
        let invocation = entry.tool.parse(&input).expect("plan input parses");
        assert!(
            runtime().block_on(invocation.permission_scopes()).is_none(),
            "{tool}"
        );
    }
}

#[test]
fn concurrent_plan_edits_are_serialized_per_path() {
    let dir = tempfile::tempdir().unwrap();
    let (_mode, path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();
    run_with_path(
        &registry,
        &AgentMode::Build,
        Some(&path),
        "plan_write",
        json!({ "content": "alpha beta" }),
    );

    let registry = Arc::clone(&registry);
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for (old, new) in [("alpha", "one"), ("beta", "two")] {
        let registry = Arc::clone(&registry);
        let path = path.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            run_with_path(
                &registry,
                &AgentMode::Build,
                Some(&path),
                "plan_edit",
                json!({ "old_string": old, "new_string": new }),
            )
        }));
    }
    for handle in handles {
        let done = handle.join().expect("plan edit thread");
        assert!(!done.is_error, "got: {}", done.output.as_text());
    }
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "one two");
}

#[test]
fn plan_write_names_the_call_for_the_user_not_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let (mode, path) = plan_mode(&dir);
    let (registry, _host) = host_with_plan();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut ctx = stub_ctx_with(&mode, Some(&EventSender::new(tx, 0)), Some("t1"));
    ctx.registry = Arc::clone(&registry);

    let done = runtime().block_on(tool_dispatch::run(
        "t1".into(),
        "plan_write",
        &json!({ "content": "# Plan\n" }),
        &ctx,
        CallOrigin::Model,
    ));

    assert!(!done.is_error, "got: {}", done.output.as_text());
    assert_eq!(done.output.as_text(), "wrote 7 bytes to the plan");
    assert_eq!(done.output.state(), Some(&json!({ "plan_path": path })));
    let mut header = String::new();
    while let Ok(envelope) = rx.try_recv() {
        if let AgentEvent::ToolHeaderSnapshot { snapshot, .. } = envelope.event {
            header = snapshot.text();
        }
    }
    assert!(header.contains("related-tolerant-gar.md"), "{header}");
}
