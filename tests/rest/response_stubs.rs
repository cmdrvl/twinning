use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::Value;
use tempfile::tempdir;
use twinning::{
    config::RestConfig,
    protocol::rest::{
        config::ChaosConfig, listener::start_embedded_server, policy::RoutingConfig,
        spec::parse_rest_catalog_bytes,
    },
};

struct HttpResponse {
    status: u16,
    headers: String,
    body: String,
}

fn response_stub_spec() -> (tempfile::TempDir, PathBuf) {
    let dir = tempdir().expect("tempdir");
    let spec_path = dir.path().join("response-stubs.yaml");
    fs::write(
        &spec_path,
        r##"
openapi: 3.0.3
info: { title: Response stubs, version: "1.0" }
components:
  securitySchemes:
    ApiKeyAuth:
      type: apiKey
      name: X-TEST-KEY
      in: header
  schemas:
    File:
      type: object
      required: [id, name]
      additionalProperties: false
      properties:
        id: { type: integer }
        name: { type: string }
paths:
  /files:
    post:
      security:
        - ApiKeyAuth: []
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: "#/components/schemas/File"
      responses:
        "201":
          description: Created.
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/File"
x-twinning:
  response-stubs:
    - id: file_create_stub
      method: POST
      path: /files
      when:
        body-json-equals:
          name: Ada
          id: 1
      status: 202
      headers:
        X-Twinning-Stub: file_create_stub
      body:
        stubbed: true
        source: response-stub
"##,
    )
    .expect("write spec");
    (dir, spec_path)
}

fn response_stub_file_spec() -> (tempfile::TempDir, PathBuf) {
    let dir = tempdir().expect("tempdir");
    let body_path = dir.path().join("sample.pdf");
    fs::write(&body_path, b"%PDF-1.7\nfixture pdf bytes\n").expect("write body file");
    let spec_path = dir.path().join("response-stub-file.yaml");
    fs::write(
        &spec_path,
        format!(
            r##"
openapi: 3.0.3
info: {{ title: File response stubs, version: "1.0" }}
components:
  securitySchemes:
    ApiKeyAuth:
      type: apiKey
      name: X-TEST-KEY
      in: header
paths:
  /documents/{{id}}/download:
    get:
      security:
        - ApiKeyAuth: []
      parameters:
        - in: path
          name: id
          required: true
          schema:
            type: string
      responses:
        "200":
          description: PDF download.
          content:
            application/pdf:
              schema:
                type: string
                format: binary
x-twinning:
  response-stubs:
    - id: pdf_download_stub
      method: GET
      path: /documents/signed-doc-1/download
      status: 200
      headers:
        Content-Type: application/pdf
        X-Twinning-Stub: pdf_download_stub
      body-file: {}
"##,
            body_path.display()
        ),
    )
    .expect("write spec");
    (dir, spec_path)
}

/// A form-encoded create route, shaped like Stripe's, with a stub that matches any body.
fn form_stub_spec() -> (tempfile::TempDir, PathBuf) {
    let dir = tempdir().expect("tempdir");
    let spec_path = dir.path().join("form-stubs.yaml");
    fs::write(
        &spec_path,
        r##"
openapi: 3.0.3
info: { title: Form stubs, version: "1.0" }
components:
  schemas:
    payment_intent:
      type: object
      properties:
        id: { type: string }
paths:
  /v1/payment_intents:
    post:
      requestBody:
        required: true
        content:
          application/x-www-form-urlencoded:
            schema:
              type: object
              required: [amount, currency]
              additionalProperties: false
              properties:
                amount: { type: integer }
                currency: { type: string }
                capture: { type: boolean }
                expand:
                  type: array
                  items: { type: string }
                items:
                  type: array
                  items:
                    type: object
                    additionalProperties: false
                    properties:
                      price: { type: string }
                      quantity: { type: integer }
                metadata:
                  anyOf:
                    - type: object
                      additionalProperties: { type: string }
                    - type: string
                      enum: [""]
                shipping:
                  type: object
                  required: [name]
                  properties:
                    name: { type: string }
      responses:
        "200":
          description: Created.
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/payment_intent"
x-twinning:
  response-stubs:
    - id: intent_stub
      method: POST
      path: /v1/payment_intents
      status: 200
      body:
        stubbed: true
"##,
    )
    .expect("write spec");
    (dir, spec_path)
}

#[test]
fn a_form_body_is_validated_before_a_response_stub_answers() {
    let (_dir, spec_path) = form_stub_spec();
    let server = start_embedded_server(test_config(spec_path)).expect("start server");
    let post = |body: &str| {
        request(
            server.addr(),
            "POST",
            "/v1/payment_intents",
            &[("Content-Type", "application/x-www-form-urlencoded")],
            body,
        )
    };

    let mut wrong = Vec::new();
    // Refused: the body, the status, and the code and field in the refusal.
    for (body, status, code, field) in [
        (
            "amount=2000&currency=usd&payment_method_types[]=card",
            422,
            "unknown_field",
            "payment_method_types",
        ),
        (
            "amount=2000&currency=usd&nope=1",
            422,
            "unknown_field",
            "nope",
        ),
        (
            "amount=2000&currency=usd&items[0][color]=red",
            422,
            "unknown_field",
            "items.0.color",
        ),
        (
            "amount=2000&currency=usd&shipping[name]=A&shipping[extra]=B",
            422,
            "unknown_field",
            "shipping.extra",
        ),
        ("amount=2000", 422, "missing_required_field", "currency"),
        (
            "amount=2000&currency=usd&shipping[phone]=1",
            422,
            "unknown_field",
            "shipping.phone",
        ),
        ("amount=ten&currency=usd", 400, "type_mismatch", "amount"),
        (
            "amount=2000&currency=usd&capture=maybe",
            400,
            "type_mismatch",
            "capture",
        ),
        (
            "amount=2000&currency=usd&items[0][quantity]=two",
            400,
            "type_mismatch",
            "items.0.quantity",
        ),
        (
            "amount=2000&amount=3000&currency=usd",
            400,
            "type_mismatch",
            "amount",
        ),
        (
            "amount=2000&currency=usd&metadata=x",
            400,
            "type_mismatch",
            "metadata",
        ),
    ] {
        let response = post(body);
        let said: Value = serde_json::from_str(&response.body).unwrap_or(Value::Null);
        if response.status != status
            || said["code"] != code
            || said["field"] != field
            || (code == "unknown_field" && said["resource"] != "payment_intents")
        {
            wrong.push(format!("{body}: {} {}", response.status, response.body));
        }
    }
    // Valid: the stub answers.
    for body in [
        "amount=2000&currency=usd",
        "amount=2000&currency=usd&capture=false",
        "amount=2000&currency=usd&expand[]=a&expand[]=b",
        "amount=2000&currency=usd&expand=a",
        "amount=2000&currency=usd&items[0][price]=p1&items[0][quantity]=2&items[1][price]=p2",
        "amount=2000&currency=usd&metadata[order]=7&metadata[note]=a+b",
        "amount=2000&currency=usd&metadata=",
        "amount=2000&currency=usd&shipping%5Bname%5D=A",
    ] {
        let response = post(body);
        if response.status != 200 || !response.body.contains("\"stubbed\"") {
            wrong.push(format!("{body}: {} {}", response.status, response.body));
        }
    }
    server.shutdown().expect("shutdown server");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Stripe's shape: `POST /<collection>/{id}` updates, beside an action verb and a
/// `POST /<collection>/{id}` that returns something else.
fn post_update_spec() -> (tempfile::TempDir, PathBuf) {
    let dir = tempdir().expect("tempdir");
    let spec_path = dir.path().join("post-update.yaml");
    fs::write(
        &spec_path,
        r##"
openapi: 3.0.3
info: { title: Post updates, version: "1.0" }
components:
  schemas:
    intent:
      type: object
      required: [id, amount]
      properties:
        id: { type: string }
        amount: { type: integer }
        note: { type: string }
    report:
      type: object
      required: [id]
      properties:
        id: { type: string }
        total: { type: integer }
paths:
  /intents:
    post:
      requestBody:
        required: true
        content:
          application/x-www-form-urlencoded:
            schema:
              type: object
              required: [id, amount]
              additionalProperties: false
              properties:
                id: { type: string }
                amount: { type: integer }
                note: { type: string }
      responses:
        "200":
          description: Created.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/intent" }
  /intents/{intent}:
    get:
      parameters:
        - { in: path, name: intent, required: true, schema: { type: string } }
      responses:
        "200":
          description: One.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/intent" }
    post:
      parameters:
        - { in: path, name: intent, required: true, schema: { type: string } }
      requestBody:
        required: true
        content:
          application/x-www-form-urlencoded:
            schema:
              type: object
              additionalProperties: false
              properties:
                amount: { type: integer }
                note: { type: string }
      responses:
        "200":
          description: Updated.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/intent" }
  /intents/{intent}/confirm:
    post:
      parameters:
        - { in: path, name: intent, required: true, schema: { type: string } }
      requestBody:
        content:
          application/x-www-form-urlencoded:
            schema: { type: object, properties: { note: { type: string } } }
      responses:
        "200":
          description: Confirmed.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/intent" }
  /reports/{report}:
    get:
      parameters:
        - { in: path, name: report, required: true, schema: { type: string } }
      responses:
        "200":
          description: One.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/report" }
    post:
      parameters:
        - { in: path, name: report, required: true, schema: { type: string } }
      requestBody:
        required: true
        content:
          application/x-www-form-urlencoded:
            schema: { type: object, properties: { note: { type: string } } }
      responses:
        "200":
          description: Returns another resource, so this is not an update.
          content:
            application/json:
              schema: { $ref: "#/components/schemas/intent" }
"##,
    )
    .expect("write spec");
    (dir, spec_path)
}

#[test]
fn post_on_an_item_updates_it_when_the_response_is_that_item() {
    let (_dir, spec_path) = post_update_spec();
    let server = start_embedded_server(test_config(spec_path)).expect("start server");
    let send = |method: &str, path: &str, body: &str| {
        request(
            server.addr(),
            method,
            path,
            &[("Content-Type", "application/x-www-form-urlencoded")],
            body,
        )
    };
    let json = |response: &HttpResponse| -> Value {
        serde_json::from_str(&response.body).unwrap_or(Value::Null)
    };

    let created = send("POST", "/intents", "id=pi_1&amount=10&note=first");
    assert!(created.status < 300, "{} {}", created.status, created.body);

    let updated = send("POST", "/intents/pi_1", "amount=25");
    assert_eq!(updated.status, 200, "{}", updated.body);
    // A partial update: the field not sent is kept.
    let read = json(&send("GET", "/intents/pi_1", ""));
    assert_eq!(
        (&read["amount"], &read["note"]),
        (&Value::from(25), &Value::from("first")),
        "{read}"
    );

    let unknown = send("POST", "/intents/pi_1", "amount=1&gone=2");
    assert_eq!(unknown.status, 422, "{}", unknown.body);
    assert_eq!(json(&unknown)["code"], "unknown_field", "{}", unknown.body);

    // An action verb and a differently shaped answer stay unsupported.
    for path in ["/intents/pi_1/confirm", "/reports/r1"] {
        let response = send("POST", path, "note=x");
        assert_eq!(response.status, 501, "{path}: {}", response.body);
        assert_eq!(
            json(&response)["code"],
            "unsupported_shape",
            "{path}: {}",
            response.body
        );
    }
    server.shutdown().expect("shutdown server");
}

fn openfigi_stub_fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("rest")
        .join("openfigi_v2_v3")
        .join("response-stub-schema.yaml")
}

fn openfigi_schema_fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("rest")
        .join("openfigi_v2_v3")
        .join("schema.json")
}

fn test_config(spec_path: PathBuf) -> RestConfig {
    RestConfig {
        spec_path,
        host: String::from("127.0.0.1"),
        port: 0,
        run_command: None,
        serve: true,
        serve_defaulted: false,
        report_path: None,
        canary_path: None,
        strict: false,
        routing: RoutingConfig::default(),
        server_variables: BTreeMap::new(),
        auth_mode: None,
        chaos: None,
        json: false,
    }
}

fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> HttpResponse {
    let mut stream = TcpStream::connect(addr).expect("connect to REST twin");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set read timeout");

    let mut raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        raw.push_str(name);
        raw.push_str(": ");
        raw.push_str(value);
        raw.push_str("\r\n");
    }
    raw.push_str("\r\n");
    raw.push_str(body);
    stream.write_all(raw.as_bytes()).expect("write request");

    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read response");
    parse_response(&response)
}

fn parse_response(raw: &str) -> HttpResponse {
    let (head, body) = raw.split_once("\r\n\r\n").expect("HTTP response head");
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .expect("HTTP status")
        .parse::<u16>()
        .expect("numeric status");

    HttpResponse {
        status,
        headers: head.to_owned(),
        body: body.to_owned(),
    }
}

#[test]
fn query_stubs_match_decoded_multisets_and_validate_structured_filters() {
    let dir = tempdir().expect("tempdir");
    let spec = dir.path().join("query-stubs.yaml");
    fs::write(
        &spec,
        r##"
openapi: 3.0.3
info: { title: Query stubs, version: "1" }
components:
  schemas:
    Fact:
      type: object
      required: [id]
      properties:
        id: { type: integer }
  parameters:
    filter:
      name: filter
      in: query
      style: deepObject
      schema:
        type: object
        properties:
          min: { type: integer }
paths:
  /facts:
    get:
      parameters: &parameters
        - { name: entity.code, in: query, schema: { type: string } }
        - { name: tag, in: query, schema: { type: string } }
        - { name: period.fiscal-year, in: query, schema: { type: integer } }
        - { $ref: '#/components/parameters/filter' }
      x-twinning: &operators
        query-operators: { period.fiscal-year: [gt] }
      requestBody:
        content:
          application/json:
            schema: { type: object }
      responses: &responses
        '200':
          description: Facts
          content:
            application/json:
              schema: { type: array, items: { $ref: '#/components/schemas/Fact' } }
  /strict-facts:
    get:
      parameters: *parameters
      x-twinning: *operators
      responses: *responses
x-twinning:
  response-stubs:
    - { id: fallback, method: GET, path: /facts, status: 200, body: { hit: fallback } }
    - id: broad
      method: GET
      path: /facts
      when: { query-contains: { tag: a } }
      status: 200
      body: { hit: broad }
    - id: narrow
      method: GET
      path: /facts
      when: { query-contains: { tag: [a, a] } }
      status: 200
      body: { hit: narrow }
    - id: exact
      method: GET
      path: /facts
      when:
        query-equals: { entity.code: 'A+B space', tag: [b, a, a] }
        body-json-equals: { ok: true }
      status: 200
      body: { hit: exact }
    - id: structured
      method: GET
      path: /strict-facts
      when:
        query-equals: { 'period.fiscal-year[gt]': '2023', 'filter[min]': '7' }
      status: 200
      body: { hit: structured }
"##,
    )
    .expect("write spec");
    let server = start_embedded_server(test_config(spec)).expect("server starts");
    let cases = [
        (
            "/facts?tag=a&entity%2Ecode=A%2BB+space&tag=b&tag=a",
            r#"{"ok":true}"#,
            "exact",
        ),
        (
            "/facts?entity.code=A%2BB%20space&tag=b&tag=a&tag=a",
            r#"{"ok":true}"#,
            "exact",
        ),
        (
            "/facts?entity.code=A%2BB%20space&tag=b&tag=a&tag=a",
            r#"{"ok":false}"#,
            "narrow",
        ),
        (
            "/facts?entity.code=A%2BB+space&tag=b&tag=a&tag=a&tag=c",
            r#"{"ok":true}"#,
            "narrow",
        ),
        (
            "/facts?entity.code=A%2BB+space&tag=b&tag=a",
            r#"{"ok":true}"#,
            "broad",
        ),
        ("/facts?tag=b", "", "fallback"),
        (
            "/strict-facts?filter%5Bmin%5D=7&period.fiscal-year%5Bgt%5D=2023",
            "",
            "structured",
        ),
    ];
    for (path, body, hit) in cases {
        let response = request(
            server.addr(),
            "GET",
            path,
            &[("Content-Type", "application/json")],
            body,
        );
        assert_eq!(response.status, 200, "{path}: {}", response.body);
        let body: Value = serde_json::from_str(&response.body).expect("stub reply");
        assert_eq!(body["hit"], hit, "{path}");
    }

    for (path, param) in [
        ("/facts?filter%5Bunknown%5D=x", "filter[unknown]"),
        (
            "/facts?filter%5Bmin%5D%5Bnested%5D=1",
            "filter[min][nested]",
        ),
        (
            "/facts?period.fiscal-year%5Blt%5D=2023",
            "period.fiscal-year[lt]",
        ),
        ("/facts?undeclared%5Bgt%5D=2023", "undeclared[gt]"),
        ("/facts?entity.code%5Bgt%5D=2023", "entity.code[gt]"),
    ] {
        let response = request(server.addr(), "GET", path, &[], "");
        assert_eq!(response.status, 400, "{path}: {}", response.body);
        let body: Value = serde_json::from_str(&response.body).expect("query refusal");
        assert_eq!(body["code"], "undeclared_query_param", "{path}");
        assert_eq!(body["param"], param, "{path}");
    }
    let response = request(server.addr(), "GET", "/facts?filter%5Bmin%5D=abc", &[], "");
    assert_eq!(response.status, 400, "{}", response.body);
    assert_eq!(
        serde_json::from_str::<Value>(&response.body).unwrap()["code"],
        "type_mismatch"
    );
    for (path, param) in [
        (
            "/strict-facts?period.fiscal-year%5Bgt%5D=2024",
            "period.fiscal-year[gt]",
        ),
        ("/strict-facts?filter%5Bmin%5D=8", "filter[min]"),
    ] {
        let response = request(server.addr(), "GET", path, &[], "");
        assert_eq!(response.status, 501, "{}", response.body);
        let body: Value = serde_json::from_str(&response.body).expect("filter refusal");
        assert_eq!(body["code"], "unsupported_shape");
        assert!(body["detail"].as_str().unwrap().contains(param));
        assert!(
            body["detail"]
                .as_str()
                .unwrap()
                .contains("requires a matching response stub")
        );
    }
    let session = server.shutdown().expect("shutdown");
    assert_eq!(session.summary.response_stubs["exact"], 2);
    assert_eq!(session.summary.response_stubs["narrow"], 2);
    assert_eq!(session.summary.response_stubs["broad"], 1);
    assert_eq!(session.summary.response_stubs["fallback"], 1);
    assert_eq!(session.summary.response_stubs["structured"], 1);
}

#[test]
fn ambiguous_query_stubs_refuse_before_the_http_listener_starts()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir().expect("tempdir");
    let spec = dir.path().join("ambiguous-query-stubs.yaml");
    fs::write(&spec, r#"
openapi: 3.0.3
paths:
  /facts:
    get:
      responses: {}
x-twinning:
  response-stubs:
    - { id: tag, method: GET, path: /facts, when: { query-contains: { tag: a } }, status: 200, body: [] }
    - { id: region, method: GET, path: /facts, when: { query-contains: { region: us } }, status: 200, body: [] }
"#).expect("write spec");
    let refusal = match start_embedded_server(test_config(spec)) {
        Ok(server) => {
            server
                .shutdown()
                .expect("shutdown unexpectedly started listener");
            return Err(std::io::Error::other("ambiguous stubs allowed to start").into());
        }
        Err(refusal) => refusal,
    };
    let body = serde_json::to_value(refusal.as_ref()).expect("serialize refusal");
    assert_eq!(body["refusal"]["code"], "E_REST_INVALID_X_TWINNING");
    assert_eq!(
        body["refusal"]["detail"]["reason"],
        "ambiguous_stub_matcher"
    );
    Ok(())
}

#[test]
fn response_stub_exact_hit_uses_canonical_json_body_match() {
    let (_dir, spec_path) = response_stub_spec();
    let server = start_embedded_server(test_config(spec_path)).expect("server starts");

    let response = request(
        server.addr(),
        "POST",
        "/files",
        &[
            ("Content-Type", "application/json"),
            ("X-TEST-KEY", "test-token"),
        ],
        r#"{"id":1,"name":"Ada"}"#,
    );
    assert_eq!(response.status, 202, "body: {}", response.body);
    assert!(
        response
            .headers
            .to_ascii_lowercase()
            .contains("x-twinning-stub: file_create_stub"),
        "headers: {}",
        response.headers
    );
    assert_eq!(
        serde_json::from_str::<Value>(&response.body).expect("json response"),
        serde_json::json!({ "stubbed": true, "source": "response-stub" })
    );

    let session = server.shutdown().expect("shutdown");
    assert_eq!(session.summary.response_stubs["file_create_stub"], 1);
}

#[test]
fn response_stub_body_mismatch_falls_through_to_normal_dispatch() {
    let (_dir, spec_path) = response_stub_spec();
    let server = start_embedded_server(test_config(spec_path)).expect("server starts");

    let response = request(
        server.addr(),
        "POST",
        "/files",
        &[
            ("Content-Type", "application/json"),
            ("X-TEST-KEY", "test-token"),
        ],
        r#"{"id":2,"name":"Grace"}"#,
    );
    assert_eq!(response.status, 201, "body: {}", response.body);
    assert!(
        !response.body.contains("response-stub"),
        "body should come from normal dispatch: {}",
        response.body
    );

    let session = server.shutdown().expect("shutdown");
    assert!(session.summary.response_stubs.is_empty());
}

#[test]
fn auth_shape_runs_before_response_stubs() {
    let (_dir, spec_path) = response_stub_spec();
    let server = start_embedded_server(test_config(spec_path)).expect("server starts");

    let response = request(
        server.addr(),
        "POST",
        "/files",
        &[("Content-Type", "application/json")],
        r#"{"id":1,"name":"Ada"}"#,
    );
    assert_eq!(response.status, 401, "body: {}", response.body);
    assert!(response.body.contains(r#""code":"unauthorized""#));

    let session = server.shutdown().expect("shutdown");
    assert!(session.summary.response_stubs.is_empty());
}

#[test]
fn chaos_rate_limit_runs_before_response_stubs() {
    let (_dir, spec_path) = response_stub_spec();
    let mut config = test_config(spec_path);
    config.chaos = Some(ChaosConfig {
        rate_limit_per_million: ChaosConfig::SCALE,
        server_error_per_million: 0,
        timeout_per_million: 0,
    });
    let server = start_embedded_server(config).expect("server starts");

    let response = request(
        server.addr(),
        "POST",
        "/files",
        &[
            ("Content-Type", "application/json"),
            ("X-TEST-KEY", "test-token"),
        ],
        r#"{"id":1,"name":"Ada"}"#,
    );
    assert_eq!(response.status, 429, "body: {}", response.body);
    assert!(
        response
            .headers
            .to_ascii_lowercase()
            .contains("retry-after: 1"),
        "headers: {}",
        response.headers
    );
    assert!(response.body.contains(r#""code":"rate_limited""#));

    let session = server.shutdown().expect("shutdown");
    assert!(session.summary.response_stubs.is_empty());
}

#[test]
fn response_stub_unknown_mounted_route_refuses_startup() -> Result<(), Box<dyn std::error::Error>> {
    let (_dir, spec_path) = response_stub_spec();
    let raw = fs::read_to_string(&spec_path).expect("read spec");
    fs::write(
        &spec_path,
        raw.replace("path: /files", "path: /missing-route"),
    )
    .expect("rewrite spec");

    let error = match start_embedded_server(test_config(spec_path)) {
        Ok(server) => {
            let _ = server.shutdown();
            return Err(std::io::Error::other("startup should fail").into());
        }
        Err(error) => error,
    };
    let rendered = serde_json::to_value(error.as_ref()).expect("serialize refusal");
    assert_eq!(rendered["refusal"]["code"], "E_REST_INVALID_X_TWINNING");
    assert_eq!(
        rendered["refusal"]["detail"]["reason"],
        "unknown_stub_route"
    );
    Ok(())
}

#[test]
fn response_stub_file_body_streams_fixture_bytes() {
    let (_dir, spec_path) = response_stub_file_spec();
    let server = start_embedded_server(test_config(spec_path)).expect("server starts");

    let response = request(
        server.addr(),
        "GET",
        "/documents/signed-doc-1/download",
        &[("X-TEST-KEY", "test-token")],
        "",
    );
    assert_eq!(response.status, 200, "body: {}", response.body);
    assert!(
        response
            .headers
            .to_ascii_lowercase()
            .contains("content-type: application/pdf"),
        "headers: {}",
        response.headers
    );
    assert_eq!(response.body, "%PDF-1.7\nfixture pdf bytes\n");

    let session = server.shutdown().expect("shutdown");
    assert_eq!(session.summary.response_stubs["pdf_download_stub"], 1);
}

#[test]
fn response_stub_missing_file_refuses_startup() -> Result<(), Box<dyn std::error::Error>> {
    let (_dir, spec_path) = response_stub_file_spec();
    let raw = fs::read_to_string(&spec_path).expect("read spec");
    fs::write(&spec_path, raw.replace("sample.pdf", "missing-sample.pdf")).expect("rewrite spec");

    let error = match start_embedded_server(test_config(spec_path)) {
        Ok(server) => {
            let _ = server.shutdown();
            return Err(std::io::Error::other("startup should fail").into());
        }
        Err(error) => error,
    };
    let rendered = serde_json::to_value(error.as_ref()).expect("serialize refusal");
    assert_eq!(rendered["refusal"]["code"], "E_REST_INVALID_X_TWINNING");
    assert_eq!(
        rendered["refusal"]["detail"]["reason"],
        "missing_stub_body_file"
    );
    Ok(())
}

#[test]
fn openfigi_mapping_response_stub_returns_protocol_shaped_array() {
    let mut config = test_config(openfigi_stub_fixture_path());
    config
        .server_variables
        .insert("basePath".to_owned(), "v3".to_owned());
    config.routing.server_variables = config.server_variables.clone();
    let server = start_embedded_server(config).expect("server starts");

    let response = request(
        server.addr(),
        "POST",
        "/v3/mapping",
        &[
            ("Content-Type", "application/json"),
            ("X-OPENFIGI-APIKEY", "test-token"),
        ],
        r#"[{"idType":"ID_CUSIP","idValue":"037833100"}]"#,
    );
    assert_eq!(response.status, 200, "body: {}", response.body);
    assert_ne!(response.body, r#"{"data":null,"warning":null}"#);

    let body = serde_json::from_str::<Value>(&response.body).expect("OpenFIGI JSON");
    assert!(body.is_array(), "body should be top-level array: {body}");
    assert_eq!(body[0]["data"][0]["figi"], "BBG000B9XRY4");
    assert_eq!(body[0]["data"][0]["ticker"], "AAPL");
    assert_eq!(body[0]["data"][0]["name"], "APPLE INC");
    assert_eq!(body[0]["data"][0]["securityType"], "Common Stock");
    assert_eq!(body[0]["data"][0]["exchCode"], "US");

    let session = server.shutdown().expect("shutdown");
    assert_eq!(session.summary.response_stubs["openfigi_cusip_success"], 1);
}

#[test]
fn openfigi_search_response_stub_returns_live_shaped_page() {
    let mut config = test_config(openfigi_schema_fixture_path());
    config
        .server_variables
        .insert("basePath".to_owned(), "v3".to_owned());
    config.routing.server_variables = config.server_variables.clone();
    let server = start_embedded_server(config).expect("server starts");

    let response = request(
        server.addr(),
        "POST",
        "/v3/search",
        &[
            ("Content-Type", "application/json"),
            ("X-OPENFIGI-APIKEY", "test-token"),
        ],
        r#"{"query":"Apple"}"#,
    );
    assert_eq!(response.status, 200, "body: {}", response.body);
    assert!(
        !response.body.contains(r#""contractSize":null"#),
        "search should use the explicit live-shaped stub, not schema fallback: {}",
        response.body
    );

    let body = serde_json::from_str::<Value>(&response.body).expect("OpenFIGI search JSON");
    let data = body["data"]
        .as_array()
        .expect("search response should include a data array");
    assert!(
        data.len() >= 6,
        "expected representative search rows: {body}"
    );
    assert_eq!(data[0]["figi"], "BBG000D0PWH8");
    assert_eq!(data[0]["name"], "APPLE VALLEY");
    assert_eq!(data[0]["marketSector"], "Muni");
    assert!(
        data.iter().any(|row| row["name"] == "APPLE INC"
            && row["marketSector"] == "Equity"
            && row["securityType2"] == "Common Stock"),
        "representative page should include an Apple Inc equity row: {body}"
    );
    assert!(body["next"].as_str().is_some(), "body: {body}");

    let session = server.shutdown().expect("shutdown");
    assert_eq!(session.summary.response_stubs["openfigi_search_apple"], 1);
}

#[test]
fn response_stub_fixture_parses_as_openapi() {
    let path = openfigi_stub_fixture_path();
    let raw = fs::read(&path).expect("read fixture");
    let catalog =
        parse_rest_catalog_bytes(&raw, display_path(&path)).expect("response-stub fixture parses");

    assert_eq!(
        catalog
            .x_twinning
            .as_ref()
            .expect("x-twinning")
            .response_stubs
            .len(),
        2
    );
}

fn display_path(path: &Path) -> String {
    path.display().to_string()
}
