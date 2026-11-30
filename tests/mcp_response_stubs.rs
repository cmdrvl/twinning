//! bd-m8s2: `twinning mcp --manifest` replays declared `tools/call` and `resources/read`
//! responses, after validating a call's arguments against the tool's `inputSchema`.

#![cfg(feature = "mcp")]

use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

/// `lookup` has no output schema and `create_order` has a stateful name, so without a stub
/// both are `unsupported_shape`.
fn manifest() -> Value {
    let object = |properties: Value, required: Value| {
        json!({ "type": "object", "additionalProperties": false,
            "properties": properties, "required": required })
    };
    json!({
        "serverInfo": { "name": "stubs", "version": "1" },
        "tools": [
            { "name": "lookup",
              "inputSchema": object(json!({ "id": { "type": "string" },
                  "limit": { "type": "integer" } }), json!(["id"])) },
            { "name": "create_order",
              "inputSchema": object(json!({}), json!([])) },
            { "name": "typed",
              "inputSchema": object(json!({}), json!([])),
              "outputSchema": { "type": "object" } }
        ],
        "resources": [
            { "uri": "file:///deals/1", "name": "deal" },
            { "uriTemplate": "file:///loans/{id}", "name": "loan" }
        ],
        "response_stubs": [
            { "id": "lookup-a", "tool": "lookup", "arguments_equals": { "id": "a", "limit": 2 },
              "content": [{ "type": "text", "text": "exact" }],
              "structuredContent": { "rows": [1, 2] } },
            { "id": "lookup-default", "tool": "lookup",
              "content": [{ "type": "text", "text": "default" }] },
            { "id": "order-fails", "tool": "create_order",
              "content": [{ "type": "text", "text": "declined" }], "isError": true },
            { "id": "deal-1", "resource": "file:///deals/1",
              "contents": [{ "uri": "file:///deals/1", "mimeType": "application/json",
                  "text": "{\"deal\":1}" }] },
            { "id": "loan-7", "resource": "file:///loans/7",
              "contents": [{ "uri": "file:///loans/7", "text": "seven" }] }
        ]
    })
}

fn call(id: u64, tool: &str, arguments: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call",
        "params": { "name": tool, "arguments": arguments } })
}

fn read(id: u64, uri: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": "resources/read", "params": { "uri": uri } })
}

/// The requests, and what each must answer: the `result`, or the refusal's `data.kind`.
fn conversation() -> Vec<(Value, Result<Value, &'static str>)> {
    let text = |text: &str| json!([{ "type": "text", "text": text }]);
    vec![
        (
            // Key order does not matter.
            call(1, "lookup", json!({ "limit": 2, "id": "a" })),
            Ok(
                json!({ "content": text("exact"), "structuredContent": { "rows": [1, 2] },
                "isError": false }),
            ),
        ),
        (
            call(2, "lookup", json!({ "id": "b" })),
            Ok(json!({ "content": text("default"), "isError": false })),
        ),
        (
            call(3, "create_order", json!({})),
            Ok(json!({ "content": text("declined"), "isError": true })),
        ),
        // A removed, missing or mistyped argument fails although a stub would match.
        (
            call(4, "lookup", json!({ "id": "a", "removed": true })),
            Err("schema_validation_failed"),
        ),
        (
            call(5, "lookup", json!({ "limit": 2 })),
            Err("schema_validation_failed"),
        ),
        (
            call(6, "lookup", json!({ "id": 7 })),
            Err("schema_validation_failed"),
        ),
        (
            read(7, "file:///deals/1"),
            Ok(json!({ "contents": [{ "uri": "file:///deals/1",
                "mimeType": "application/json", "text": "{\"deal\":1}" }] })),
        ),
        (
            read(8, "file:///loans/7"),
            Ok(json!({ "contents": [{ "uri": "file:///loans/7", "text": "seven" }] })),
        ),
        // With no stub, behaviour is as before.
        (
            read(9, "file:///loans/8"),
            Ok(json!({ "contents": [{ "uri": "file:///loans/8", "text": "",
                "mimeType": "text/plain" }] })),
        ),
        (
            call(10, "typed", json!({})),
            Ok(json!({ "content": [{ "type": "text", "text": "{}" }], "isError": false })),
        ),
    ]
}

fn assert_answers(answers: &[Value]) {
    let expected = conversation();
    assert_eq!(answers.len(), expected.len(), "{answers:?}");
    let mut wrong = Vec::new();
    for ((request, want), got) in expected.iter().zip(answers) {
        let ok = match want {
            Ok(result) => got["result"] == *result,
            Err(kind) => got["error"]["data"]["kind"] == *kind && got.get("result").is_none(),
        };
        if !ok {
            wrong.push(format!("{request}\n  {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn write(dir: &Path, name: &str, value: &Value) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, value.to_string()).expect("file written");
    path
}

fn scratch(manifest: &Value) -> (TempDir, PathBuf) {
    let dir = tempdir().expect("tempdir");
    let path = write(dir.path(), "manifest.json", manifest);
    (dir, path)
}

fn mcp(manifest: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_twinning"));
    command
        .args(["mcp", "--auth-mode", "bypass", "--manifest"])
        .arg(manifest);
    command
}

fn stdio(mut command: Command, requests: &[Value]) -> (Output, Vec<Value>) {
    let mut child = command
        .arg("--stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("twinning starts");
    let mut input = child.stdin.take().expect("stdin");
    for request in requests {
        // A twin that refused to start has closed its input.
        let _ = writeln!(input, "{request}");
    }
    drop(input);
    let output = child.wait_with_output().expect("twinning ends");
    let answers = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    (output, answers)
}

fn requests() -> Vec<Value> {
    conversation()
        .into_iter()
        .map(|(request, _)| request)
        .collect()
}

#[test]
fn stubs_answer_valid_requests_over_stdio_and_are_counted() {
    let (dir, path) = scratch(&manifest());
    let report = dir.path().join("report.json");
    let mut command = mcp(&path);
    command.arg("--report").arg(&report);
    let (output, answers) = stdio(command, &requests());
    assert!(output.status.success(), "{output:?}");
    assert_answers(&answers);

    let report: Value =
        serde_json::from_str(&fs::read_to_string(report).expect("report")).expect("JSON");
    assert_eq!(report["tool"], "twinning");
    assert_eq!(
        report["session"]["response_stubs"],
        json!({ "deal-1": 1, "loan-7": 1, "lookup-a": 1, "lookup-default": 1,
            "order-fails": 1 })
    );
    assert_eq!(report["policy_signals"]["response_stub_hits"], 5);
    assert_eq!(report["policy_signals"]["argument_refusals"], 3);
    assert_eq!(report["policy_signals"]["refusal_count"], 3);
    // A call a stub answered is not counted as unsupported.
    assert_eq!(report["policy_signals"]["unsupported_tool_calls"], 0);
}

/// Sends the conversation over HTTP from a `--run` child, and checks the answers.
fn assert_http_answers(dir: &Path, mut command: Command) {
    let bodies = requests()
        .iter()
        .enumerate()
        .map(|(index, request)| write(dir, &format!("request-{index}.json"), request))
        .collect::<Vec<_>>();
    let answers = dir.join("answers.jsonl");
    let script = bodies
        .iter()
        .map(|body| {
            format!(
                "curl -sS -H 'Content-Type: application/json' --data @'{}' \"$TWIN_BASE_URL/\" >> '{out}' && echo >> '{out}'",
                body.display(),
                out = answers.display()
            )
        })
        .collect::<Vec<_>>()
        .join(" && ");
    let output = command
        .args(["--port", "0", "--run", &script])
        .output()
        .expect("twinning runs");
    assert!(output.status.success(), "{output:?}");
    let answers: Vec<Value> = fs::read_to_string(answers)
        .expect("answers")
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert_answers(&answers);
}

#[test]
fn stubs_answer_the_same_over_http() {
    let (dir, path) = scratch(&manifest());
    assert_http_answers(dir.path(), mcp(&path));
}

#[test]
fn an_overlay_file_supplies_stubs_beside_the_manifest() {
    let mut bare = manifest();
    let stubs = bare
        .as_object_mut()
        .expect("object")
        .remove("response_stubs")
        .expect("stubs");
    let (dir, path) = scratch(&bare);
    let overlay = write(
        dir.path(),
        "stubs.json",
        &json!({ "x-twinning": { "response-stubs": stubs } }),
    );
    let with_overlay = || {
        let mut command = mcp(&path);
        command.arg("--stubs").arg(&overlay);
        command
    };
    let (output, answers) = stdio(with_overlay(), &requests());
    assert!(output.status.success(), "{output:?}");
    assert_answers(&answers);
    assert_http_answers(dir.path(), with_overlay());
}

#[test]
fn a_stub_that_cannot_be_served_refuses_at_startup() {
    let content = json!([{ "type": "text", "text": "x" }]);
    for (name, stubs) in [
        (
            "unknown tool",
            json!([{ "id": "a", "tool": "nope", "content": content }]),
        ),
        (
            "unknown resource",
            json!([{ "id": "a", "resource": "file:///other", "contents": [] }]),
        ),
        (
            "neither tool nor resource",
            json!([{ "id": "a", "content": content }]),
        ),
        (
            "tool without content",
            json!([{ "id": "a", "tool": "lookup" }]),
        ),
        (
            "unknown field",
            json!([{ "id": "a", "tool": "lookup", "content": content, "argument_equals": {} }]),
        ),
        (
            "repeated id",
            json!([{ "id": "a", "tool": "lookup", "content": content },
                { "id": "a", "tool": "typed", "content": content }]),
        ),
        (
            "two stubs for one match",
            json!([{ "id": "a", "tool": "lookup", "arguments_equals": { "id": "1" },
                    "content": content },
                { "id": "b", "tool": "lookup", "arguments_equals": { "id": "1" },
                    "content": content }]),
        ),
    ] {
        let mut broken = manifest();
        broken["response_stubs"] = stubs;
        let (_dir, path) = scratch(&broken);
        let mut command = mcp(&path);
        command.arg("--json");
        let (output, answers) = stdio(command, &requests()[..1]);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.status.code(), Some(2), "{name}: {said} {answers:?}");
        assert!(said.contains("E_MCP_RESPONSE_STUB"), "{name}: {said}");
    }
}
