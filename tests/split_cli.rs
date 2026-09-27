#![cfg(unix)]

use std::fs;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;
use tempfile::TempDir;

const TIMEOUT: Duration = Duration::from_secs(15);
const PROVIDER_SLUG: &str = "offline-sdk";
const MODEL_SPEC: &str = "offline-sdk/sdk-model";
const TOOL_ID: &str = "offline-sdk-call";
const TOOL_SSE: &str = "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"offline-sdk-call\",\"function\":{\"name\":\"workspace_probe\",\"arguments\":\"{}\"}}]}}]}\n\ndata: {\"choices\":[{\"finish_reason\":\"tool_calls\",\"delta\":{}}]}\n\ndata: [DONE]\n\n";
const TEXT_SSE: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"sdk complete\"}}]}\n\ndata: {\"choices\":[{\"finish_reason\":\"stop\",\"delta\":{}}]}\n\ndata: [DONE]\n\n";
const PROVIDER_SCRIPT: &[maki_providers::test_support::Canned] = &[
    maki_providers::test_support::Canned::sse(TOOL_SSE),
    maki_providers::test_support::Canned::sse(TEXT_SSE),
];
const PRINT_PROVIDER_SCRIPT: &[maki_providers::test_support::Canned] =
    &[maki_providers::test_support::Canned::sse(TEXT_SSE)];

macro_rules! tool_sse {
    ($id:literal, $tool:literal, $arguments:literal) => {
        maki_providers::test_support::Canned::sse(concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"",
            $id,
            "\",\"function\":{\"name\":\"",
            $tool,
            "\",\"arguments\":\"",
            $arguments,
            "\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"finish_reason\":\"tool_calls\",\"delta\":{}}]}\n\n",
            "data: [DONE]\n\n"
        ))
    };
}

const PLAN_SCRIPT: &[maki_providers::test_support::Canned] = &[
    tool_sse!(
        "plan-write",
        "write",
        "{\\\"path\\\":\\\"plan.md\\\",\\\"content\\\":\\\"# draft\\\\n\\\"}"
    ),
    tool_sse!(
        "plan-edit",
        "edit",
        "{\\\"path\\\":\\\"plan.md\\\",\\\"old_string\\\":\\\"draft\\\",\\\"new_string\\\":\\\"ready\\\"}"
    ),
    maki_providers::test_support::Canned::sse(TEXT_SSE),
    tool_sse!(
        "build-read",
        "read",
        "{\\\"path\\\":\\\"input.txt\\\",\\\"offset\\\":0,\\\"limit\\\":0}"
    ),
    tool_sse!(
        "build-write",
        "write",
        "{\\\"path\\\":\\\"implemented.txt\\\",\\\"content\\\":\\\"implemented\\\\n\\\"}"
    ),
    maki_providers::test_support::Canned::sse(TEXT_SSE),
];

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn binary() -> &'static str {
    env!("CARGO_BIN_EXE_maki")
}

fn child_command(home: &Path, cwd: &Path) -> Command {
    let mut cmd = Command::new(binary());
    cmd.current_dir(cwd)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env("XDG_STATE_HOME", home.join("state"))
        .env("XDG_DATA_HOME", home.join("data"))
        .env("XDG_CACHE_HOME", home.join("cache"))
        .env("MAKI_LOG", "error");
    cmd
}

fn wait_for_socket(child: &mut Child, socket: &Path) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if socket.exists() {
            return;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "executor exited before binding {}: {status}",
                socket.display()
            );
        }
        assert!(Instant::now() < deadline, "executor socket never appeared");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn blobs(lines: &[&str]) -> Vec<Value> {
    lines
        .iter()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn init_cwd(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    blobs(&stdout.lines().collect::<Vec<_>>())
        .iter()
        .find(|event| event["type"] == "system" && event["subtype"] == "init")
        .and_then(|event| event["cwd"].as_str())
        .expect("SDK init must report cwd")
        .to_owned()
}

#[test]
fn acp_rejects_executor_socket_before_startup() {
    let temp = TempDir::new().unwrap();
    fs::create_dir(temp.path().join("home")).unwrap();
    let output = child_command(&temp.path().join("home"), temp.path())
        .args(["--executor-socket", "/tmp/acp-no-executor.sock", "acp"])
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("ACP does not support brain/executor split mode"),
        "{stderr}"
    );
}

#[test]
fn sdk_session_probes_and_calls_a_real_executor_offline() {
    let temp = TempDir::new().unwrap();
    let home = temp.path().join("home");
    let workspace = temp.path().join("executor/project");
    let brain = temp.path().join("brain/project");
    let config = home.join("config/maki");
    fs::create_dir_all(config.join("autoload/executor")).unwrap();
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&brain).unwrap();
    fs::write(workspace.join("note.txt"), "executor workspace\n").unwrap();
    fs::write(
        config.join("autoload/executor/workspace_probe.lua"),
        r#"---@permissions fs_read
maki.api.register_tool({
  name = "workspace_probe",
  description = "confirm executor dispatch",
  schema = { type = "object", properties = {} },
  handler = function(_, ctx)
    local text, err = maki.fs.read("note.txt")
    if not text then return nil, err end
    return text .. "/" .. ctx:output_mode()
  end,
})
"#,
    )
    .unwrap();

    let (base_url, requests) = maki_providers::test_support::serve(PROVIDER_SCRIPT);
    fs::write(
        config.join("providers.toml"),
        format!(
            "[{PROVIDER_SLUG}]\nprotocol = \"openai\"\nbase_url = {base_url:?}\n[[{PROVIDER_SLUG}.models]]\nid = \"sdk-model\"\n",
        ),
    )
    .unwrap();

    let socket = temp.path().join("executor.sock");
    let log = fs::File::create(temp.path().join("executor.log")).unwrap();
    let mut command = child_command(&home, temp.path());
    let child = command
        .args([
            "serve",
            "--socket",
            socket.to_str().unwrap(),
            "--workspace",
            workspace.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut executor = ChildGuard(child);
    wait_for_socket(&mut executor.0, &socket);

    let mut command = child_command(&home, &brain);
    command.env("OFFLINE_SDK_API_KEY", "offline-test-only");
    let mut client = command
        .args([
            "--print",
            "--input-format",
            "stream-json",
            "--model",
            MODEL_SPEC,
            "--yolo",
            "--executor-socket",
            socket.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    client
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"probe the workspace\"}}\n")
        .unwrap();
    let output = client.wait_with_output().unwrap();

    assert!(
        output.status.success(),
        "SDK failed: stdout={} stderr={} executor={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
        fs::read_to_string(temp.path().join("executor.log")).unwrap(),
    );
    let canonical = workspace
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_eq!(init_cwd(&output), canonical);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("sdk complete"), "{stdout}");
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 2);
    let first = recorded[0].json().to_string();
    assert!(
        first.contains("Working directory: ") && first.contains(&canonical),
        "{first}"
    );
    let second = recorded[1].json().to_string();
    assert!(second.contains(TOOL_ID), "{second}");
    assert!(second.contains("executor workspace\\n/compact"), "{second}");
}

#[test]
fn print_attachments_read_executor_resources_until_the_provider_call() {
    use base64::Engine;
    use std::io::Cursor;

    const EXECUTOR_TEXT: &str = "executor-only text attachment";
    const BRAIN_TEXT: &str = "brain text must not be attached";

    let temp = TempDir::new().unwrap();
    let home = temp.path().join("home");
    let workspace = temp.path().join("executor/project");
    let brain = temp.path().join("brain/project");
    let config = home.join("config/maki");
    fs::create_dir_all(&config).unwrap();
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&brain).unwrap();
    fs::write(workspace.join("note.txt"), EXECUTOR_TEXT).unwrap();
    fs::write(brain.join("note.txt"), BRAIN_TEXT).unwrap();

    let mut png = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(1, 1)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let png = png.into_inner();
    let encoded_png = base64::engine::general_purpose::STANDARD.encode(&png);
    fs::write(workspace.join("pixel.png"), png).unwrap();

    let (base_url, requests) = maki_providers::test_support::serve(PRINT_PROVIDER_SCRIPT);
    fs::write(
        config.join("providers.toml"),
        format!(
            "[{PROVIDER_SLUG}]\nprotocol = \"openai\"\nbase_url = {base_url:?}\n[[{PROVIDER_SLUG}.models]]\nid = \"sdk-model\"\n",
        ),
    )
    .unwrap();

    let socket = temp.path().join("executor.sock");
    let log = fs::File::create(temp.path().join("executor.log")).unwrap();
    let mut command = child_command(&home, temp.path());
    let child = command
        .args([
            "serve",
            "--socket",
            socket.to_str().unwrap(),
            "--workspace",
            workspace.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut executor = ChildGuard(child);
    wait_for_socket(&mut executor.0, &socket);

    let output = child_command(&home, &brain)
        .env("OFFLINE_SDK_API_KEY", "offline-test-only")
        .args([
            "--print",
            "--output-format",
            "json",
            "--model",
            MODEL_SPEC,
            "--yolo",
            "--executor-socket",
            socket.to_str().unwrap(),
            "--image",
            "pixel.png",
            "read @note.txt",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "print failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["type"], "result");
    assert_eq!(result["is_error"], false);

    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    let request = recorded[0].json().to_string();
    assert!(request.contains(EXECUTOR_TEXT), "{request}");
    assert!(request.contains(&encoded_png), "{request}");
    assert!(!request.contains(BRAIN_TEXT), "{request}");
    assert!(request.contains("read @note.txt"), "{request}");
    drop(recorded);

    fs::write(workspace.join("payload.bin"), [0, 255, 1]).unwrap();
    let refused = child_command(&home, &brain)
        .env("OFFLINE_SDK_API_KEY", "offline-test-only")
        .args([
            "--print",
            "--output-format",
            "json",
            "--model",
            MODEL_SPEC,
            "--yolo",
            "--executor-socket",
            socket.to_str().unwrap(),
            "read @payload.bin",
        ])
        .output()
        .unwrap();
    let refused_result: Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(refused_result["is_error"], true);
    assert!(
        refused_result["result"]
            .as_str()
            .is_some_and(|text| text.contains("binary resource")),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(requests.lock().unwrap().len(), 1);
}

#[test]
fn print_and_sdk_forward_executor_flashes_without_logs_on_stderr() {
    const FLASH: &str = "executor-flash-sentinel";
    const LOG_RECORD: &str = "executor-log-record-sentinel";

    let temp = TempDir::new().unwrap();
    let home = temp.path().join("home");
    let workspace = temp.path().join("executor/project");
    let brain = temp.path().join("brain/project");
    let config = home.join("config/maki");
    fs::create_dir_all(config.join("autoload/executor")).unwrap();
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&brain).unwrap();
    fs::create_dir_all(home.join("logs")).unwrap();
    fs::write(home.join("logs/maki"), "not a log directory").unwrap();
    fs::write(
        config.join("autoload/executor/notify.lua"),
        format!(
            r#"maki.api.register_tool({{
  name = "workspace_probe",
  description = "emit one executor notification",
  schema = {{ type = "object", properties = {{}} }},
  handler = function()
    maki.log.error({LOG_RECORD:?})
    maki.ui.flash({FLASH:?})
    return "notification delivered"
  end,
}})"#
        ),
    )
    .unwrap();

    let socket = temp.path().join("executor.sock");
    let log = fs::File::create(temp.path().join("executor.log")).unwrap();
    let mut command = child_command(&home, temp.path());
    let child = command
        .args([
            "serve",
            "--socket",
            socket.to_str().unwrap(),
            "--workspace",
            workspace.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut executor = ChildGuard(child);
    wait_for_socket(&mut executor.0, &socket);

    for sdk in [false, true] {
        let (base_url, _requests) = maki_providers::test_support::serve(PROVIDER_SCRIPT);
        fs::write(
            config.join("providers.toml"),
            format!(
                "[{PROVIDER_SLUG}]\nprotocol = \"openai\"\nbase_url = {base_url:?}\n[[{PROVIDER_SLUG}.models]]\nid = \"sdk-model\"\n",
            ),
        )
        .unwrap();
        let mut command = child_command(&home, &brain);
        command
            .env("OFFLINE_SDK_API_KEY", "offline-test-only")
            .args([
                "--print",
                "--output-format",
                "json",
                "--model",
                MODEL_SPEC,
                "--yolo",
                "--executor-socket",
                socket.to_str().unwrap(),
            ]);
        let output = if sdk {
            let mut client = command
                .args(["--input-format", "stream-json"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            client
                .stdin
                .take()
                .unwrap()
                .write_all(
                    b"{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"notify\"}}\n",
                )
                .unwrap();
            client.wait_with_output().unwrap()
        } else {
            command.arg("notify").output().unwrap()
        };
        assert!(
            output.status.success(),
            "{} failed: stderr={}",
            if sdk { "SDK" } else { "print" },
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        for line in stdout.lines() {
            serde_json::from_str::<Value>(line).unwrap();
        }
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(stderr.matches(FLASH).count(), 1, "{stderr}");
        assert!(!stderr.contains(LOG_RECORD), "{stderr}");
    }
}

#[test]
fn sdk_plan_to_implement_uses_brain_and_executor_dispatches() {
    let temp = TempDir::new().unwrap();
    let home = temp.path().join("home");
    let workspace = temp.path().join("executor/project");
    let brain = temp.path().join("brain/project");
    let config = home.join("config/maki");
    fs::create_dir_all(&config).unwrap();
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&brain).unwrap();
    // This raw write/edit flow exercises the native plan-file fallback.
    fs::write(
        config.join("init.lua"),
        "maki.setup({ plugins = { plan = { enabled = false } } })\n",
    )
    .unwrap();
    fs::write(workspace.join("input.txt"), "executor input\n").unwrap();

    let (base_url, requests) = maki_providers::test_support::serve(PLAN_SCRIPT);
    fs::write(
        config.join("providers.toml"),
        format!(
            "[{PROVIDER_SLUG}]\nprotocol = \"openai\"\nbase_url = {base_url:?}\n[[{PROVIDER_SLUG}.models]]\nid = \"sdk-model\"\n",
        ),
    )
    .unwrap();

    let socket = temp.path().join("executor.sock");
    let log = fs::File::create(temp.path().join("executor.log")).unwrap();
    let mut command = child_command(&home, temp.path());
    let child = command
        .args([
            "serve",
            "--socket",
            socket.to_str().unwrap(),
            "--workspace",
            workspace.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut executor = ChildGuard(child);
    wait_for_socket(&mut executor.0, &socket);

    let mut client = child_command(&home, &brain)
        .env("OFFLINE_SDK_API_KEY", "offline-test-only")
        .args([
            "--print",
            "--input-format",
            "stream-json",
            "--output-format",
            "json",
            "--model",
            MODEL_SPEC,
            "--yolo",
            "--permission-mode",
            "plan",
            "--executor-socket",
            socket.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    client
        .stdin
        .take()
        .unwrap()
        .write_all(
            concat!(
                "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"draft\"}}\n",
                "{\"type\":\"control_request\",\"request_id\":\"build\",\"request\":{\"subtype\":\"set_permission_mode\",\"mode\":\"default\"}}\n",
                "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"implement\"}}\n"
            )
            .as_bytes(),
        )
        .unwrap();
    let output = client.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "SDK plan flow failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    for line in stdout.lines() {
        serde_json::from_str::<Value>(line).unwrap();
    }
    assert_eq!(requests.lock().unwrap().len(), 6);
    let calls = requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| request.json().to_string())
        .collect::<Vec<_>>()
        .join("\n");
    let plan = fs::read_to_string(brain.join("plan.md")).unwrap_or_else(|error| {
        panic!("brain plan was not written: {error}; stdout={stdout}; requests={calls}")
    });
    let implemented = fs::read_to_string(workspace.join("implemented.txt")).unwrap_or_else(|error| {
        panic!("executor implementation was not written: {error}; stdout={stdout}; requests={calls}")
    });
    assert_eq!(plan, "# ready\n");
    assert_eq!(implemented, "implemented\n");
    assert!(calls.contains("plan-write"), "{calls}");
    assert!(calls.contains("plan-edit"), "{calls}");
    assert!(calls.contains("build-read"), "{calls}");
    assert!(calls.contains("build-write"), "{calls}");
    assert!(calls.contains("executor input"), "{calls}");
}

const LOCAL_PAGE: &str = "<html><body><h1>local-ok</h1></body></html>";

/// A plain HTTP server on this host's loopback, answering a fixed page. This
/// is the address the guarded brain-side webfetch refuses and the
/// executor-side one fetches.
fn serve_local_page(listener: std::net::TcpListener, requests: usize) {
    std::thread::spawn(move || {
        let answer = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{LOCAL_PAGE}",
            LOCAL_PAGE.len()
        );
        for _ in 0..requests {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            // Read the request head first: a close with unread inbound bytes
            // sends a reset that can destroy the response before the client
            // reads it.
            let mut head = Vec::new();
            let mut scratch = [0u8; 512];
            while !head.ends_with(b"\r\n\r\n") {
                let read = stream.read(&mut scratch).unwrap_or(0);
                if read == 0 {
                    break;
                }
                head.extend_from_slice(&scratch[..read]);
            }
            stream.write_all(answer.as_bytes()).unwrap();
        }
    });
}

fn runtime_tool_sse(id: &str, tool: &str, arguments: &Value) -> String {
    let mut out = String::from("data: ");
    out.push_str(
        &serde_json::json!({
            "choices": [{
                "delta": {
                    "tool_calls": [{
                        "index": 0,
                        "id": id,
                        "function": { "name": tool, "arguments": arguments.to_string() },
                    }],
                },
            }],
        })
        .to_string(),
    );
    out.push_str("\n\ndata: ");
    out.push_str(
        &serde_json::json!({ "choices": [{ "finish_reason": "tool_calls", "delta": {} }] })
            .to_string(),
    );
    out.push_str("\n\ndata: [DONE]\n\n");
    out
}

#[test]
fn webfetch_dispatches_to_the_executor_and_reaches_local_hosts() {
    let temp = TempDir::new().unwrap();
    let home = temp.path().join("home");
    let workspace = temp.path().join("executor/project");
    let brain = temp.path().join("brain/project");
    let config = home.join("config/maki");
    fs::create_dir_all(&config).unwrap();
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&brain).unwrap();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap();
    serve_local_page(listener, 2);

    let script: &'static [maki_providers::test_support::Canned] = Box::leak(
        vec![
            maki_providers::test_support::Canned::sse(Box::leak(
                runtime_tool_sse(
                    "web-fetch",
                    "webfetch",
                    &serde_json::json!({ "url": format!("http://{target}/") }),
                )
                .into_boxed_str(),
            )),
            maki_providers::test_support::Canned::sse(TEXT_SSE),
        ]
        .into_boxed_slice(),
    );
    let (base_url, requests) = maki_providers::test_support::serve(script);
    fs::write(
        config.join("providers.toml"),
        format!(
            "[{PROVIDER_SLUG}]\nprotocol = \"openai\"\nbase_url = {base_url:?}\n[[{PROVIDER_SLUG}.models]]\nid = \"sdk-model\"\n",
        ),
    )
    .unwrap();

    let socket = temp.path().join("executor.sock");
    let log = fs::File::create(temp.path().join("executor.log")).unwrap();
    let mut command = child_command(&home, temp.path());
    let child = command
        .args([
            "serve",
            "--socket",
            socket.to_str().unwrap(),
            "--workspace",
            workspace.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut executor = ChildGuard(child);
    wait_for_socket(&mut executor.0, &socket);

    let mut client = child_command(&home, &brain)
        .env("OFFLINE_SDK_API_KEY", "offline-test-only")
        .args([
            "--print",
            "--input-format",
            "stream-json",
            "--output-format",
            "json",
            "--model",
            MODEL_SPEC,
            "--yolo",
            "--executor-socket",
            socket.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    client
        .stdin
        .take()
        .unwrap()
        .write_all(
            b"{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"fetch the local page\"}}\n",
        )
        .unwrap();
    let output = client.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "split webfetch failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    for line in stdout.lines() {
        serde_json::from_str::<Value>(line).unwrap();
    }
    let calls = requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| request.json().to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(requests.lock().unwrap().len(), 2, "{calls}");
    assert!(
        calls.contains("local-ok"),
        "the fetched page never reached the model: {calls}"
    );
}
