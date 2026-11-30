//! bd-s1c9: `rest --include-path` keeps only the matching paths and everything they
//! reference, and `--export-sliced-spec` writes that document.

#![cfg(feature = "rest")]

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

/// Two path families and a neighbour with the same prefix. `Other` and the paths that use it
/// are what a slice of `/v1/intents` must leave out.
const SPEC: &str = r##"
openapi: 3.0.3
info: { title: slice, version: "1.0" }
security:
  - Key: []
components:
  securitySchemes:
    Key: { type: apiKey, name: X-KEY, in: header }
    Unused: { type: apiKey, name: X-OTHER, in: header }
  parameters:
    IntentId: { in: path, name: intent, required: true, schema: { type: string } }
  responses:
    Failure:
      description: Failed.
      content:
        application/json:
          schema: { $ref: "#/components/schemas/Error" }
  requestBodies:
    CreateIntent:
      required: true
      content:
        application/json:
          schema: { $ref: "#/components/schemas/Intent" }
  schemas:
    Error:
      type: object
      properties: { message: { type: string } }
    Intent:
      type: object
      required: [id]
      properties:
        id: { type: string }
        amount: { $ref: "#/components/schemas/Amount" }
    Amount: { type: integer }
    Other:
      type: object
      required: [id]
      properties: { id: { type: string } }
paths:
  /v1/intents:
    post:
      requestBody: { $ref: "#/components/requestBodies/CreateIntent" }
      responses:
        200:
          description: Created.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/Intent" }
        default: { $ref: "#/components/responses/Failure" }
  /v1/intents/{intent}:
    parameters:
      - { $ref: "#/components/parameters/IntentId" }
    get:
      responses:
        200:
          description: One.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/Intent" }
  /v1/intents_archive:
    get:
      responses:
        200:
          description: A neighbour that only shares a prefix.
          content:
            application/json:
              schema: { type: array, items: { $ref: "#/components/schemas/Other" } }
  /v1/admin/reset:
    post:
      responses:
        200: { description: Not a CRUD route. }
x-twinning:
  response-stubs:
    - id: kept
      method: GET
      path: /v1/intents/pi_stub
      status: 200
      body: { stubbed: true }
    - id: dropped
      method: POST
      path: /v1/admin/reset
      status: 200
      body: { stubbed: true }
"##;

fn scratch() -> (TempDir, PathBuf) {
    let dir = tempdir().expect("tempdir");
    let spec = dir.path().join("api.yaml");
    fs::write(&spec, SPEC).expect("spec written");
    (dir, spec)
}

fn rest(spec: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_twinning"))
        .args(["rest", "--spec"])
        .arg(spec)
        .args(args)
        .output()
        .expect("twinning runs")
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn keys(value: &Value) -> Vec<&str> {
    value
        .as_object()
        .map(|object| object.keys().map(String::as_str).collect())
        .unwrap_or_default()
}

#[test]
fn an_export_holds_the_matching_paths_and_what_they_reference() {
    let (dir, spec) = scratch();
    let out = dir.path().join("sliced.json");
    let export = |out: &Path| {
        rest(
            &spec,
            &[
                "--include-path",
                "/v1/intents",
                "--export-sliced-spec",
                out.to_str().expect("utf-8"),
            ],
        )
    };
    let first = export(&out);
    assert_eq!(first.status.code(), Some(0), "{}", text(&first));
    let written = fs::read_to_string(&out).expect("export written");
    let sliced: Value = serde_json::from_str(&written).expect("JSON");

    assert_eq!(
        keys(&sliced["paths"]),
        ["/v1/intents", "/v1/intents/{intent}"]
    );
    let components = &sliced["components"];
    assert_eq!(keys(&components["schemas"]), ["Amount", "Error", "Intent"]);
    assert_eq!(keys(&components["parameters"]), ["IntentId"]);
    assert_eq!(keys(&components["responses"]), ["Failure"]);
    assert_eq!(keys(&components["requestBodies"]), ["CreateIntent"]);
    assert_eq!(keys(&components["securitySchemes"]), ["Key"]);
    // A stub for a removed route goes with it; the other stays.
    assert_eq!(
        sliced["x-twinning"]["response-stubs"]
            .as_array()
            .map(|stubs| stubs
                .iter()
                .map(|stub| stub["id"].clone())
                .collect::<Vec<_>>()),
        Some(vec![json!("kept")])
    );

    // The same input gives the same bytes.
    let again = dir.path().join("again.json");
    assert_eq!(export(&again).status.code(), Some(0));
    assert_eq!(fs::read_to_string(again).expect("second export"), written);

    // The export loads by itself, strictly.
    let reloaded = rest(
        &out,
        &["--strict", "--port", "0", "--run", "true", "--json"],
    );
    assert_eq!(reloaded.status.code(), Some(0), "{}", text(&reloaded));
}

/// Slicing changes which routes the twin classifies at all, so `--strict` judges only the
/// kept ones.
#[test]
fn a_sliced_twin_classifies_only_the_kept_paths() {
    let (_dir, spec) = scratch();
    let whole = rest(&spec, &["--port", "0", "--run", "true", "--json"]);
    assert_eq!(whole.status.code(), Some(0), "{}", text(&whole));
    assert!(text(&whole).contains("/v1/admin"), "{}", text(&whole));
    let whole_strict = rest(
        &spec,
        &["--strict", "--port", "0", "--run", "true", "--json"],
    );
    assert_eq!(
        whole_strict.status.code(),
        Some(2),
        "{}",
        text(&whole_strict)
    );

    let sliced = rest(
        &spec,
        &[
            "--include-path",
            "/v1/intents",
            "--strict",
            "--port",
            "0",
            "--run",
            "true",
            "--json",
        ],
    );
    assert_eq!(sliced.status.code(), Some(0), "{}", text(&sliced));
    assert!(!text(&sliced).contains("/v1/admin"), "{}", text(&sliced));
}

#[test]
fn include_paths_may_come_from_the_spec() {
    let (dir, spec) = scratch();
    fs::write(
        &spec,
        SPEC.replace(
            "x-twinning:\n",
            "x-twinning:\n  include-paths: [\"/v1/intents/{intent}\"]\n",
        ),
    )
    .expect("spec written");
    let out = dir.path().join("sliced.yaml");
    let export = rest(
        &spec,
        &["--export-sliced-spec", out.to_str().expect("utf-8")],
    );
    assert_eq!(export.status.code(), Some(0), "{}", text(&export));
    // A `.yaml` name gets YAML.
    let sliced = fs::read_to_string(out).expect("export");
    assert!(!sliced.trim_start().starts_with('{'), "{sliced}");
    assert!(sliced.contains("/v1/intents/{intent}:"), "{sliced}");
    for left_out in ["/v1/intents:", "/v1/admin", "include-paths", "Unused"] {
        assert!(!sliced.contains(left_out), "{left_out}: {sliced}");
    }
}

#[test]
fn a_pattern_that_matches_nothing_refuses() {
    let (dir, spec) = scratch();
    let out = dir.path().join("never.json");
    for args in [
        vec![
            "--include-path",
            "/v1/nothing",
            "--port",
            "0",
            "--run",
            "true",
        ],
        vec![
            "--include-path",
            "/v1/intents",
            "--include-path",
            "/v1/nothing",
            "--export-sliced-spec",
            out.to_str().expect("utf-8"),
        ],
        // A prefix of a segment is not a prefix of the path.
        vec![
            "--include-path",
            "/v1/inten",
            "--port",
            "0",
            "--run",
            "true",
        ],
    ] {
        let mut args = args;
        args.push("--json");
        let output = rest(&spec, &args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {}", text(&output));
        assert!(
            text(&output).contains("E_REST_INCLUDE_PATH_NO_MATCH"),
            "{args:?}: {}",
            text(&output)
        );
    }
    assert!(!out.exists());

    let bare = rest(
        &spec,
        &[
            "--export-sliced-spec",
            out.to_str().expect("utf-8"),
            "--json",
        ],
    );
    assert_eq!(bare.status.code(), Some(2), "{}", text(&bare));
}
