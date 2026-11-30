//! bd-ty9y: `rest --strict` refuses to start when a route cannot be classified.

#![cfg(feature = "rest")]

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

/// A CRUD pair, and two routes outside the CRUD subset.
const SPEC: &str = r##"
openapi: 3.0.3
info: { title: strict, version: "1.0" }
components:
  schemas:
    Intent:
      type: object
      required: [id]
      properties:
        id: { type: string }
paths:
  /v1/intents:
    get:
      responses:
        "200":
          description: Many.
          content:
            application/json:
              schema: { type: array, items: { $ref: "#/components/schemas/Intent" } }
  /v1/intents/{intent}:
    get:
      parameters:
        - { in: path, name: intent, required: true, schema: { type: string } }
      responses:
        "200":
          description: One.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/Intent" }
  /v1/admin/reset:
    post:
      responses:
        "200": { description: Not a CRUD route. }
  /v1/admin/flush:
    post:
      responses:
        "200": { description: Not a CRUD route. }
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
        .args(["--port", "0", "--json"])
        .args(args)
        .output()
        .expect("twinning runs")
}

/// The JSON object on stdout.
fn refusal(output: &Output) -> Value {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let start = stdout.find('{').unwrap_or(0);
    serde_json::from_str(&stdout[start..]).unwrap_or(Value::Null)
}

#[test]
fn strict_refuses_and_names_every_unclassified_route_before_anything_runs() {
    let (dir, spec) = scratch();
    let ran = dir.path().join("child-ran");
    let report = dir.path().join("report.json");
    let child = format!(": > '{}'", ran.display());

    for mode in [vec!["--run", child.as_str()], vec!["--serve"]] {
        let mut args = vec!["--strict", "--report", report.to_str().expect("utf-8")];
        args.extend(mode);
        let output = rest(&spec, &args);
        let said = refusal(&output);

        assert_eq!(output.status.code(), Some(2), "{args:?}: {said}");
        assert_eq!(
            said["refusal"]["code"], "E_REST_STRICT_UNCLASSIFIED",
            "{said}"
        );
        let routes: Vec<Value> = said["refusal"]["detail"]["routes"]
            .as_array()
            .map(|routes| {
                routes
                    .iter()
                    .map(|route| json!([route["method"], route["path"]]))
                    .collect()
            })
            .unwrap_or_default();
        assert_eq!(
            routes,
            [
                json!(["POST", "/v1/admin/flush"]),
                json!(["POST", "/v1/admin/reset"])
            ],
            "{said}"
        );
        assert!(
            said["refusal"]["detail"]["routes"][0]["reason"]
                .as_str()
                .is_some_and(|reason| !reason.is_empty()),
            "{said}"
        );
        assert!(!ran.exists(), "the command ran");
        assert!(!report.exists(), "a report was written");
    }
}

#[test]
fn without_strict_the_same_spec_starts() {
    let (_dir, spec) = scratch();
    let output = rest(&spec, &["--run", "true"]);
    assert_eq!(output.status.code(), Some(0), "{}", refusal(&output));
}

#[test]
fn strict_starts_when_every_selected_route_is_classified() {
    let (_dir, spec) = scratch();
    let output = rest(
        &spec,
        &["--strict", "--include-path", "/v1/intents", "--run", "true"],
    );
    assert_eq!(output.status.code(), Some(0), "{}", refusal(&output));
}
