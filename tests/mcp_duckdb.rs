//! bd-jnce: real local data queries through the shipping CLI.

#![cfg(feature = "mcp-duckdb")]

use std::{
    fs,
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

const SLOW_SQL: &str = "SELECT SUM(hash(i)) AS total FROM range(10000000000) AS numbers(i)";

fn fixture() -> (TempDir, Command) {
    let dir = tempdir().expect("temporary dataset");
    let staged = dir.path().join("staged");
    fs::create_dir_all(staged.join("loans")).unwrap();
    fs::write(
        staged.join("loans/deals.csv"),
        "id,region\n1,OH\n2,NY\n3,OH\n",
    )
    .unwrap();
    fs::write(
        staged.join("loans/payments.csv"),
        "deal_id,amount\n1,12\n1,20\n2,5\n3,17\n",
    )
    .unwrap();
    let bindings = json!({
        "database": "edgar_db", "default_rows": 1, "max_rows": 5,
        "handlers": {"run": "run_query", "list": "list_tables", "describe": "describe_table",
                     "sample": "sample_rows", "fetch": "fetch_result"},
        "catalog": {"loans.deals": {"description": "Borrower locations",
                                   "columns": {"region": {"tags": ["geography"]}}}}
    });
    let manifest = json!({
        "serverInfo": {"name": "warehouse-twin", "version": "1"},
        "tools": [
            {"name": "run", "inputSchema": {"type": "object",
                "properties": {"sql": {"type":"string"}, "limit": {"type":"integer"}, "validate": {"type":"boolean"}},
                "required": ["sql"], "additionalProperties": false}},
            {"name": "list", "inputSchema": {"type": "object"}},
            {"name": "describe", "inputSchema": {"type": "object"}},
            {"name": "sample", "inputSchema": {"type": "object"}},
            {"name": "fetch", "inputSchema": {"type": "object"}},
            {"name": "evidence", "inputSchema": {"type": "object"}}
        ]
    });
    let stubs = json!({"response_stubs": [
        {"id": "exact", "tool": "run", "arguments_equals": {"sql": "SELECT 0"},
         "content": [{"type": "text", "text": "exact replay"}]},
        {"id": "default", "tool": "run", "content": [{"type": "text", "text": "default replay"}]},
        {"id": "evidence", "tool": "evidence", "content": [{"type": "text", "text": "evidence replay"}]}
    ]});
    for (name, value) in [
        ("manifest", manifest),
        ("bindings", bindings),
        ("stubs", stubs),
    ] {
        fs::write(dir.path().join(name), value.to_string()).unwrap();
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_twinning"));
    command.current_dir(dir.path()).args([
        "mcp",
        "--manifest",
        "manifest",
        "--duckdb",
        "staged",
        "--data-handlers",
        "bindings",
        "--stubs",
        "stubs",
        "--auth-mode",
        "bypass",
        "--report",
        "report.json",
    ]);
    (dir, command)
}

fn request(tool: &str, arguments: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
           "params": {"name": tool, "arguments": arguments}})
}

#[test]
fn duckdb_interrupts_a_slow_statement_and_reuses_the_connection() {
    let (dir, mut command) = fixture();
    fs::write(
        dir.path().join("bindings"),
        r#"{"handlers":{"run":"run_query"},"statement_timeout_ms":100}"#,
    )
    .unwrap();
    let mut child = command
        .arg("--stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (send, replies) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if send.send(line).is_err() {
                break;
            }
        }
    });
    for sql in [SLOW_SQL, "SELECT count(*) AS deals FROM loans.deals"] {
        writeln!(stdin, "{}", request("run", json!({"sql": sql}))).unwrap();
    }
    drop(stdin);
    let slow = replies.recv_timeout(Duration::from_secs(5));
    let next = replies.recv_timeout(Duration::from_secs(5));
    if slow.is_err() || next.is_err() {
        let _ = child.kill();
    }
    let status = child.wait().unwrap();
    reader.join().unwrap();

    let slow: Value =
        serde_json::from_str(&slow.expect("slow query did not stop").unwrap()).unwrap();
    let next: Value =
        serde_json::from_str(&next.expect("next query did not reply").unwrap()).unwrap();
    assert!(status.success());
    assert_eq!(slow["result"]["isError"], true, "{slow}");
    let timeout = &slow["result"]["structuredContent"];
    assert_eq!(timeout["error_kind"], "query_timeout", "{slow}");
    assert_eq!(timeout["statement_timeout_ms"], 100);
    assert!(timeout.get("result_handle").is_none());
    assert_eq!(next["result"]["isError"], false, "{next}");
    assert_eq!(
        next["result"]["structuredContent"]["rows"],
        json!([{"deals":3}])
    );
}

#[test]
fn rejects_statement_timeout_outside_the_supported_range() {
    for value in [0, 30_001] {
        let (dir, mut command) = fixture();
        let bindings = json!({"handlers":{"run":"run_query"},"statement_timeout_ms":value});
        fs::write(dir.path().join("bindings"), bindings.to_string()).unwrap();
        let output = command
            .args(["--stdio", "--json"])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("E_MCP_DUCKDB") && stdout.contains("statement_timeout_ms"),
            "{output:?}"
        );
    }
}

#[test]
fn stdio_executes_analytical_sql_with_stubs_reports_and_refusals() {
    let (dir, mut command) = fixture();
    let mut child = command
        .arg("--stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut call = |tool, arguments| {
        writeln!(stdin, "{}", request(tool, arguments)).unwrap();
        let mut line = String::new();
        assert!(stdout.read_line(&mut line).unwrap() > 0);
        serde_json::from_str::<Value>(&line).unwrap()
    };

    let read = call(
        "run",
        json!({"sql": "WITH sums AS (
        SELECT d.region, count(DISTINCT d.id) AS deals, sum(p.amount) AS total
        FROM edgar_db.loans.deals d JOIN loans.payments p ON d.id = p.deal_id
        WHERE p.amount > 10 GROUP BY d.region
    ) SELECT * FROM sums QUALIFY row_number() OVER (ORDER BY total DESC) = 1"}),
    );
    assert_eq!(
        read["result"]["structuredContent"]["rows"],
        json!([{"region":"OH", "deals":2, "total":49}]),
        "{read}"
    );
    let text: Value =
        serde_json::from_str(read["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(text, read["result"]["structuredContent"]);

    let list = call("list", json!({"schema":"LOANS", "offset":1}));
    assert_eq!(
        list["result"]["structuredContent"]["tables"][0]["table"],
        "payments"
    );
    assert_eq!(
        list["result"]["structuredContent"]["tables"][0]["row_count"],
        4
    );
    assert_eq!(
        call("list", json!({"match":"BORROWER"}))["result"]["structuredContent"]["rows_total"],
        1
    );
    // `match` is keywords: each word is scored on its own and any hit lists
    // the table, so a phrase no table holds whole still finds the tables.
    let words = call("list", json!({"match":"borrower payments"}));
    let words = &words["result"]["structuredContent"];
    assert_eq!(words["rows_total"], 2, "{words}");
    assert_eq!(words["tables"][0]["table"], "payments", "{words}");
    let ranked = call("list", json!({"match":"Deals, loans"}));
    let ranked = &ranked["result"]["structuredContent"];
    assert_eq!(ranked["rows_total"], 2, "{ranked}");
    assert_eq!(ranked["tables"][0]["table"], "deals", "{ranked}");
    assert_eq!(
        call("list", json!({"match":"new issuance"}))["result"]["structuredContent"]["rows_total"],
        0
    );
    assert_eq!(
        call("list", json!({"match":"  "}))["result"]["structuredContent"]["rows_total"],
        2
    );
    assert_eq!(
        call("list", json!({"limit":6}))["result"]["structuredContent"]["error_kind"],
        "invalid_limit"
    );

    for table in ["deals", "LOANS.DEALS", "snowflake://edgar_db.loans/deals"] {
        let description = call("describe", json!({"table":table}));
        assert_eq!(
            description["result"]["structuredContent"]["description"], "Borrower locations",
            "{description}"
        );
        assert_eq!(
            description["result"]["structuredContent"]["columns"][1]["tags"],
            json!(["geography"])
        );
    }
    let sample = call(
        "sample",
        json!({"table":"deals", "columns":["id"], "limit":2}),
    );
    assert_eq!(
        sample["result"]["structuredContent"]["columns"],
        json!(["id"])
    );
    assert_eq!(sample["result"]["structuredContent"]["row_count"], 2);

    let page = call(
        "run",
        json!({"sql":"SELECT * FROM loans.deals ORDER BY id"}),
    );
    let page = &page["result"]["structuredContent"];
    assert_eq!(page["rows"], json!([{"id":1,"region":"OH"}]));
    assert_eq!(page["rows_total"], 3);
    assert_eq!(page["complete"], false);
    assert_eq!(
        page["page"],
        json!({"offset":0,"limit":1,"total_rows":3,"remaining":2,"next_offset":1})
    );
    let tail = call(
        "fetch",
        json!({"result_handle":page["result_handle"], "offset":1, "limit":3, "columns":["id"]}),
    );
    assert_eq!(
        tail["result"]["structuredContent"]["rows"],
        json!([{"id":2},{"id":3}])
    );
    assert_eq!(tail["result"]["structuredContent"]["complete"], true);
    assert_eq!(
        tail["result"]["structuredContent"]["page"],
        json!({"offset":1,"limit":3,"total_rows":3,"remaining":0,"next_offset":null})
    );
    let past = call(
        "fetch",
        json!({"result_handle":page["result_handle"], "offset":3}),
    );
    assert_eq!(
        past["result"]["structuredContent"]["page"]["next_offset"],
        json!(null)
    );

    let validate = call(
        "run",
        json!({"sql":"SELECT CAST(region AS INTEGER) FROM loans.deals", "validate":true}),
    );
    assert_eq!(
        validate["result"]["structuredContent"]["compiled"], true,
        "{validate}"
    );
    let invalid = call("run", json!({"sql":"SELECT regin FROM loans.deals"}));
    assert_eq!(
        invalid["result"]["structuredContent"]["hint"]["columns_of"], "loans.deals",
        "{invalid}"
    );
    assert!(
        invalid["result"]["structuredContent"]["hint"]["nearest"]
            .as_array()
            .unwrap()
            .contains(&json!("region"))
    );
    assert_eq!(
        call("run", json!({"sql":42}))["error"]["data"]["kind"],
        "schema_validation_failed"
    );

    for (sql, kind) in [
        ("DELETE FROM loans.deals", "write_not_allowed"),
        ("CREATE TABLE changed (id INT)", "write_not_allowed"),
        ("PRAGMA version", "write_not_allowed"),
        ("ATTACH 'elsewhere.db' AS elsewhere", "write_not_allowed"),
        ("COPY loans.deals TO 'written.csv'", "write_not_allowed"),
        ("SELECT 1; SELECT 2", "multi_statement_not_allowed"),
        (
            "SELECT * FROM read_csv_auto('staged/loans/deals.csv')",
            "external_access_denied",
        ),
        (
            "SELECT * FROM read_parquet('outside.parquet')",
            "external_access_denied",
        ),
    ] {
        let refused = call("run", json!({"sql":sql}));
        assert_eq!(refused["result"]["isError"], true, "{sql}: {refused}");
        assert_eq!(
            refused["result"]["structuredContent"]["error_kind"], kind,
            "{sql}: {refused}"
        );
    }

    assert_eq!(
        call("run", json!({"sql":"SELECT 0"}))["result"]["content"][0]["text"],
        "exact replay"
    );
    assert_eq!(
        call("evidence", json!({}))["result"]["content"][0]["text"],
        "evidence replay"
    );
    drop(stdin);
    assert!(child.wait().unwrap().success());
    let report: Value =
        serde_json::from_slice(&fs::read(dir.path().join("report.json")).unwrap()).unwrap();
    assert_eq!(report["version"], "twinning.mcp-report.v0");
    assert_eq!(
        report["session"]["response_stubs"],
        json!({"exact":1,"evidence":1})
    );
    assert_eq!(report["session"]["tool_calls"]["duckdb"], 25);
    assert_eq!(report["policy_signals"]["refusal_count"], 11);
}

#[test]
fn rejects_unknown_binding_at_startup() {
    let (dir, mut command) = fixture();
    fs::write(
        dir.path().join("bindings"),
        r#"{"handlers":{"undeclared":"run_query"}}"#,
    )
    .unwrap();
    let output = command
        .args(["--stdio", "--json"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("E_MCP_DUCKDB"),
        "{output:?}"
    );
}

/// bd-27mj: catalog column metadata matches staged column names whatever
/// the ASCII case on either side.
#[test]
fn column_metadata_matches_without_regard_to_case() {
    let (dir, mut command) = fixture();
    fs::write(
        dir.path().join("staged/loans/deals.csv"),
        "WHOLE_LOAN_KEY,region\n1,OH\n",
    )
    .unwrap();
    let catalog = |columns: Value| {
        json!({"handlers": {"describe": "describe_table"},
               "catalog": {"loans.deals": {"columns": columns}}})
        .to_string()
    };
    fs::write(
        dir.path().join("bindings"),
        catalog(json!({
            "whole_loan_key": {"description": "Loan id", "tags": ["key"]},
            "REGION": {"description": "State", "tags": ["geography"]}
        })),
    )
    .unwrap();
    let mut child = command
        .arg("--stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    writeln!(
        stdin,
        "{}",
        request("describe", json!({"table": "loans.deals"}))
    )
    .unwrap();
    let mut line = String::new();
    assert!(stdout.read_line(&mut line).unwrap() > 0);
    drop(stdin);
    child.wait().unwrap();
    let reply: Value = serde_json::from_str(&line).unwrap();
    let columns = &reply["result"]["structuredContent"]["columns"];
    assert_eq!(columns[0]["COLUMN_NAME"], "WHOLE_LOAN_KEY", "{reply}");
    assert_eq!(columns[0]["description"], "Loan id");
    assert_eq!(columns[0]["tags"], json!(["key"]));
    assert_eq!(columns[1]["COLUMN_NAME"], "region");
    assert_eq!(columns[1]["description"], "State");
    assert_eq!(columns[1]["tags"], json!(["geography"]));

    // Two keys that differ only by case are refused at startup.
    let (dir, mut command) = fixture();
    fs::write(
        dir.path().join("bindings"),
        catalog(json!({"region": {"tags": ["a"]}, "REGION": {"tags": ["b"]}})),
    )
    .unwrap();
    let output = command
        .args(["--stdio", "--json"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.contains("E_MCP_DUCKDB") && text.contains("differing only by case"),
        "{output:?}"
    );
}

#[test]
fn result_labels_and_description_limits_reach_both_wire_representations() {
    for configured in [false, true] {
        let (dir, mut command) = fixture();
        let path = dir.path().join("bindings");
        let mut bindings: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let full = format!("é中🦆{}", "z".repeat(6000));
        let metadata = &mut bindings["catalog"]["loans.deals"];
        metadata["description"] = json!(full);
        metadata["columns"]["id"]["description"] = json!(full);
        metadata["columns"]["region"]["description"] = json!("OH");
        if configured {
            bindings["result_labels"] = json!("snowflake");
            bindings["description_max_chars"] = json!(3);
        }
        fs::write(path, bindings.to_string()).unwrap();
        let mut child = command
            .arg("--stdio")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut call = |name, args| {
            writeln!(stdin, "{}", request(name, args)).unwrap();
            let mut line = String::new();
            assert!(stdout.read_line(&mut line).unwrap() > 0);
            let response: Value = serde_json::from_str(&line).unwrap();
            let result = &response["result"];
            let payload = result["structuredContent"].clone();
            let text: Value =
                serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(text, payload);
            payload
        };
        let label = if configured { "TOTAL" } else { "total" };
        let page = call(
            "run",
            json!({"sql":r#"SELECT sum(id) AS total, max(id) AS "MixedCase" FROM loans.deals GROUP BY id ORDER BY id"#}),
        );
        assert_eq!(page["columns"], json!([label, "MixedCase"]), "{page}");
        assert_eq!(page["rows"][0][label], 1);
        assert_eq!(page["rows"][0]["MixedCase"], 1);
        let tail = call(
            "fetch",
            json!({"result_handle":page["result_handle"],"offset":1,"columns":[label,"MixedCase"]}),
        );
        assert_eq!(tail["columns"], page["columns"]);
        assert_eq!(tail["rows"][0][label], 2);
        let expected = if configured { "é中🦆" } else { &full };
        let list = call("list", json!({"match":"zzz"}));
        assert_eq!(list["tables"][0]["description"], expected);
        assert_eq!(list["tables"][0]["row_count"], 3);
        let desc = call("describe", json!({"table":"loans.deals"}));
        assert_eq!(desc["description"], expected);
        assert_eq!(desc["columns"][0]["description"], expected);
        assert_eq!(desc["columns"][1]["description"], "OH");
        assert_eq!(desc["columns"][1]["tags"], json!(["geography"]));
        if configured {
            let dup = call("run", json!({"sql":r#"SELECT 1 AS total, 2 AS "TOTAL""#}));
            assert_eq!(dup["error_kind"], "ambiguous_result_label", "{dup}");
        }
        drop(stdin);
        assert!(child.wait().unwrap().success());
    }
}

#[cfg(unix)]
#[test]
fn http_run_child_uses_the_same_data_and_report() {
    let (dir, mut command) = fixture();
    let bindings_path = dir.path().join("bindings");
    let mut bindings: Value = serde_json::from_slice(&fs::read(&bindings_path).unwrap()).unwrap();
    bindings["statement_timeout_ms"] = json!(250);
    fs::write(bindings_path, bindings.to_string()).unwrap();
    fs::write(
        dir.path().join("slow.json"),
        request("run", json!({"sql":SLOW_SQL})).to_string(),
    )
    .unwrap();
    fs::write(
        dir.path().join("request.json"),
        request(
            "run",
            json!({"sql":"SELECT SUM(amount) AS total FROM loans.payments"}),
        )
        .to_string(),
    )
    .unwrap();
    let output = command.args(["--port", "0", "--run",
        concat!(
            "curl -fsS --max-time 5 -H 'Content-Type: application/json' --data @slow.json \"$MCP_BASE_URL/\" > timeout.json && ",
            "curl -fsS --max-time 5 -H 'Content-Type: application/json' --data @request.json \"$MCP_BASE_URL/\" > answer.json",
        ),
    ]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("5 DuckDB-backed"),
        "{output:?}"
    );
    let timeout: Value =
        serde_json::from_slice(&fs::read(dir.path().join("timeout.json")).unwrap()).unwrap();
    assert_eq!(timeout["result"]["isError"], true, "{timeout}");
    assert_eq!(
        timeout["result"]["structuredContent"]["error_kind"],
        "query_timeout"
    );
    assert_eq!(
        timeout["result"]["structuredContent"]["statement_timeout_ms"],
        250
    );
    let answer: Value =
        serde_json::from_slice(&fs::read(dir.path().join("answer.json")).unwrap()).unwrap();
    assert_eq!(
        answer["result"]["structuredContent"]["rows"],
        json!([{"total":54}])
    );
    let report: Value =
        serde_json::from_slice(&fs::read(dir.path().join("report.json")).unwrap()).unwrap();
    assert_eq!(report["session"]["tool_calls"]["duckdb"], 2);
    assert_eq!(report["policy_signals"]["refusal_count"], 1);
}
