//! Report and session accounting for the MCP HTTP twin.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use twinning_kernel::report::RunReport;

use super::{
    catalog::{McpCatalog, McpCatalogSource},
    dispatcher::{AnswerKind, ToolExecutability, classify_tool_executability},
    version::SUPPORTED_MCP_PROTOCOL_VERSIONS,
};

pub const MCP_REPORT_VERSION: &str = "twinning.mcp-report.v0";

fn report_tool() -> String {
    "twinning".to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpReport {
    #[serde(default = "report_tool")]
    pub tool: String,
    pub version: String,
    pub outcome: String,
    /// Counts of the session's outcomes, for `assess` policies to match.
    #[serde(default)]
    pub policy_signals: BTreeMap<String, u64>,
    pub catalog: McpCatalogReport,
    pub session: McpSessionSummary,
    pub warnings: Vec<String>,
    /// The `--run` child's result, present only when it failed; same shape as the Postgres
    /// report's `run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunReport>,
    pub next_step: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpCatalogReport {
    pub source: String,
    pub server_name: String,
    pub server_version: String,
    pub catalog_hash: String,
    pub tool_count: usize,
    pub resource_count: usize,
    pub prompt_count: usize,
    pub tools_stubbable: usize,
    pub tools_unsupported: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub tools_duckdb: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct McpSessionSummary {
    pub request_count: usize,
    pub method_counts: BTreeMap<String, u64>,
    pub refusal_count: u64,
    pub tool_calls: McpToolCallSummary,
    /// Hits by response stub id.
    #[serde(default)]
    pub response_stubs: BTreeMap<String, u64>,
    /// `tools/call` requests whose arguments the tool's `inputSchema` rejected.
    #[serde(default)]
    pub argument_refusals: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub captured_calls: Vec<CapturedCall>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub capture_dropped: u64,
    pub protocol_versions: McpProtocolVersionSummary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct McpToolCallSummary {
    pub stubbable: u64,
    pub unsupported: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub duckdb: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpProtocolVersionSummary {
    pub supported: Vec<String>,
    pub requested: BTreeMap<String, u64>,
    pub negotiated: BTreeMap<String, u64>,
    pub unsupported_requested: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct McpSessionLog {
    requests: Vec<McpRequestLog>,
    positions: BTreeMap<String, usize>,
    captured_calls: Vec<CapturedCall>,
    capture_dropped: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapturedCall {
    tool: String,
    arguments: BTreeMap<String, serde_json::Value>,
}

// Count serialized bytes without allocating a second copy of an oversized argument.
struct CaptureBudget(usize);

impl std::io::Write for CaptureBudget {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or_else(|| std::io::Error::other("capture limit"))?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpRequestLog {
    pub method: Option<String>,
    pub refusal: bool,
    pub tool_call: Option<McpToolCallOutcome>,
    pub answer: AnswerKind,
    pub protocol_version: Option<McpProtocolVersionLog>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpToolCallOutcome {
    Stubbable,
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpProtocolVersionLog {
    pub requested: Option<String>,
    pub negotiated: String,
    pub supported: bool,
}

impl McpReport {
    pub fn new(catalog: &McpCatalog, session: McpSessionSummary) -> Self {
        let warnings = protocol_warnings(&session.protocol_versions);
        let mut policy_signals: BTreeMap<_, _> = [
            ("request_count", session.request_count as u64),
            ("refusal_count", session.refusal_count),
            ("unsupported_tool_calls", session.tool_calls.unsupported),
            ("response_stub_hits", session.response_stubs.values().sum()),
            ("argument_refusals", session.argument_refusals),
            (
                "unsupported_protocol_requests",
                session
                    .protocol_versions
                    .unsupported_requested
                    .values()
                    .sum(),
            ),
        ]
        .into_iter()
        .map(|(name, count)| (name.to_owned(), count))
        .collect();
        if session.tool_calls.duckdb > 0 {
            policy_signals.insert("duckdb_tool_calls".to_owned(), session.tool_calls.duckdb);
        }
        Self {
            tool: report_tool(),
            version: MCP_REPORT_VERSION.to_owned(),
            outcome: "PASS".to_owned(),
            policy_signals,
            catalog: McpCatalogReport::from_catalog(catalog),
            session,
            warnings,
            run: None,
            next_step: String::from(
                "Inspect tool executability and session counts. Schema-generated stubs require an output schema; declared response stubs and DuckDB bindings can answer tools without one.",
            ),
        }
    }

    /// A failed child makes the outcome FAIL and is recorded. A successful one changes nothing.
    pub fn record_child(&mut self, child: &RunReport) {
        if child.failed() {
            self.outcome = String::from("FAIL");
            self.run = Some(child.clone());
        }
    }

    pub fn render_json(&self) -> Result<String, serde_json::Error> {
        let mut rendered = serde_json::to_string_pretty(self)?;
        rendered.push('\n');
        Ok(rendered)
    }
}

impl McpCatalogReport {
    pub fn from_catalog(catalog: &McpCatalog) -> Self {
        let mut tools_stubbable = 0;
        let mut tools_unsupported = 0;
        let tools_duckdb = 0;
        #[cfg(feature = "mcp-duckdb")]
        let mut tools_duckdb = tools_duckdb;
        for tool in &catalog.tools {
            #[cfg(feature = "mcp-duckdb")]
            if catalog
                .data
                .as_ref()
                .is_some_and(|data| data.handles(&tool.name))
            {
                tools_duckdb += 1;
                continue;
            }
            match classify_tool_executability(tool) {
                ToolExecutability::Stubbable => tools_stubbable += 1,
                ToolExecutability::UnsupportedShape => tools_unsupported += 1,
            }
        }

        Self {
            source: source_label(&catalog.source).to_owned(),
            server_name: catalog.server_info.name.clone(),
            server_version: catalog.server_info.version.clone(),
            catalog_hash: catalog.catalog_hash.clone(),
            tool_count: catalog.tools.len(),
            resource_count: catalog.resources.len(),
            prompt_count: catalog.prompts.len(),
            tools_stubbable,
            tools_unsupported,
            tools_duckdb,
        }
    }
}

impl McpSessionLog {
    pub(super) fn next_outcome(
        &mut self,
        stub: &super::stubs::McpResponseStub,
    ) -> super::stubs::StubOutcome {
        use super::stubs::StubOutcome;
        if stub.outcomes.is_empty() {
            return StubOutcome::Hit;
        }
        let position = self.positions.entry(stub.id.clone()).or_default();
        if let Some(outcome) = stub.outcomes.get(*position) {
            *position += 1;
            *outcome
        } else {
            StubOutcome::Hit
        }
    }

    pub(super) fn capture(&mut self, catalog: &McpCatalog, tool: &str, args: &serde_json::Value) {
        let Some(policy) = catalog
            .tool_policies
            .get(tool)
            .filter(|p| !p.capture.is_empty())
        else {
            return;
        };
        if self.captured_calls.len() >= 128 {
            self.capture_dropped += 1;
            return;
        }
        let selected: BTreeMap<_, _> = policy
            .capture
            .iter()
            .filter_map(|field| args.get(field).map(|value| (field, value)))
            .collect();
        #[derive(Serialize)]
        struct BorrowedCall<'a> {
            tool: &'a str,
            arguments: BTreeMap<&'a String, &'a serde_json::Value>,
        }
        let call = BorrowedCall {
            tool,
            arguments: selected,
        };
        if serde_json::to_writer(CaptureBudget(4096), &call).is_err() {
            self.capture_dropped += 1;
            return;
        }
        self.captured_calls.push(CapturedCall {
            tool: tool.to_owned(),
            arguments: call
                .arguments
                .into_iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        });
    }

    pub fn record(&mut self, request: McpRequestLog) {
        self.requests.push(request);
    }

    pub fn summary(&self) -> McpSessionSummary {
        let mut summary = McpSessionSummary {
            request_count: self.requests.len(),
            captured_calls: self.captured_calls.clone(),
            capture_dropped: self.capture_dropped,
            ..McpSessionSummary::default()
        };

        for request in &self.requests {
            if let Some(method) = &request.method {
                *summary.method_counts.entry(method.clone()).or_insert(0) += 1;
            }
            if request.refusal {
                summary.refusal_count += 1;
            }
            // `tool_calls` counts calls by what the catalog alone could do with them. A stubbed
            // or refused call never reached that, and is counted on its own.
            match &request.answer {
                AnswerKind::ResponseStub(stub) => {
                    *summary.response_stubs.entry(stub.clone()).or_insert(0) += 1;
                }
                AnswerKind::ArgumentsRefused => summary.argument_refusals += 1,
                #[cfg(feature = "mcp-duckdb")]
                AnswerKind::DuckDb => summary.tool_calls.duckdb += 1,
                AnswerKind::Other => match request.tool_call {
                    Some(McpToolCallOutcome::Stubbable) => summary.tool_calls.stubbable += 1,
                    Some(McpToolCallOutcome::Unsupported) => summary.tool_calls.unsupported += 1,
                    None => {}
                },
            }
            if let Some(protocol_version) = &request.protocol_version {
                if let Some(requested) = &protocol_version.requested {
                    *summary
                        .protocol_versions
                        .requested
                        .entry(requested.clone())
                        .or_insert(0) += 1;
                    if !protocol_version.supported {
                        *summary
                            .protocol_versions
                            .unsupported_requested
                            .entry(requested.clone())
                            .or_insert(0) += 1;
                    }
                }
                *summary
                    .protocol_versions
                    .negotiated
                    .entry(protocol_version.negotiated.clone())
                    .or_insert(0) += 1;
            }
        }

        summary
    }
}

impl Default for McpProtocolVersionSummary {
    fn default() -> Self {
        Self {
            supported: SUPPORTED_MCP_PROTOCOL_VERSIONS
                .iter()
                .map(|version| (*version).to_owned())
                .collect(),
            requested: BTreeMap::new(),
            negotiated: BTreeMap::new(),
            unsupported_requested: BTreeMap::new(),
        }
    }
}

pub fn source_label(source: &McpCatalogSource) -> &'static str {
    match source {
        McpCatalogSource::LiveServer { .. } => "live_server",
        McpCatalogSource::Manifest { .. } => "manifest",
    }
}

fn protocol_warnings(summary: &McpProtocolVersionSummary) -> Vec<String> {
    summary
        .unsupported_requested
        .keys()
        .map(|requested| {
            format!(
                "Unsupported MCP protocol version requested: {requested}; negotiated {}",
                SUPPORTED_MCP_PROTOCOL_VERSIONS
                    .last()
                    .expect("MCP supported protocol versions are checked in")
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::mcp::{
        catalog::{McpCatalog, McpCatalogSource, McpServerInfo, McpTool},
        report::{McpReport, McpRequestLog, McpSessionLog, McpToolCallOutcome, source_label},
    };

    /// bd-a5r2: `assess` reads `tool` and `policy_signals` from a report.
    #[test]
    fn an_mcp_report_names_its_tool_and_counts_what_policies_match() {
        let catalog = McpCatalog {
            server_info: McpServerInfo {
                name: "demo".to_owned(),
                version: "1.0.0".to_owned(),
            },
            tools: Vec::new(),
            resources: Vec::new(),
            prompts: Vec::new(),
            security_schemes: Vec::new(),
            required_auth_schemes: Vec::new(),
            catalog_hash: "sha256:0".to_owned(),
            source: McpCatalogSource::Manifest {
                path: "mcp.json".to_owned(),
            },
            response_stubs: Vec::new(),
            tool_policies: Default::default(),
            #[cfg(feature = "mcp-duckdb")]
            data: None,
        };
        let mut session = McpSessionLog::default().summary();
        session.request_count = 7;
        session.refusal_count = 3;
        session.tool_calls.unsupported = 2;
        session
            .protocol_versions
            .unsupported_requested
            .insert("1999-01-01".to_owned(), 4);

        let rendered = McpReport::new(&catalog, session)
            .render_json()
            .expect("render");
        let json: serde_json::Value = serde_json::from_str(&rendered).expect("JSON");
        assert_eq!(json["tool"], "twinning");
        assert_eq!(
            json["policy_signals"],
            json!({
                "argument_refusals": 0,
                "response_stub_hits": 0,
                "refusal_count": 3,
                "request_count": 7,
                "unsupported_protocol_requests": 4,
                "unsupported_tool_calls": 2
            })
        );
    }

    #[test]
    fn report_counts_catalog_executability_and_session_activity() {
        let catalog = McpCatalog {
            server_info: McpServerInfo {
                name: "demo".to_owned(),
                version: "1.0.0".to_owned(),
            },
            tools: vec![
                McpTool {
                    name: "lookup".to_owned(),
                    description: None,
                    input_schema: json!({}),
                    output_schema: Some(json!({ "type": "object" })),
                },
                McpTool {
                    name: "write_note".to_owned(),
                    description: None,
                    input_schema: json!({}),
                    output_schema: Some(json!({ "type": "object" })),
                },
            ],
            resources: Vec::new(),
            prompts: Vec::new(),
            security_schemes: Vec::new(),
            required_auth_schemes: Vec::new(),
            catalog_hash: "sha256:test".to_owned(),
            source: McpCatalogSource::Manifest {
                path: "mcp.json".to_owned(),
            },
            response_stubs: Vec::new(),
            tool_policies: Default::default(),
            #[cfg(feature = "mcp-duckdb")]
            data: None,
        };
        let mut log = McpSessionLog::default();
        log.record(McpRequestLog {
            method: Some("tools/call".to_owned()),
            refusal: false,
            answer: super::AnswerKind::Other,
            tool_call: Some(McpToolCallOutcome::Stubbable),
            protocol_version: None,
        });
        log.record(McpRequestLog {
            method: Some("tools/call".to_owned()),
            refusal: true,
            answer: super::AnswerKind::Other,
            tool_call: Some(McpToolCallOutcome::Unsupported),
            protocol_version: None,
        });

        let report = McpReport::new(&catalog, log.summary());

        assert_eq!("manifest", source_label(&catalog.source));
        assert_eq!(1, report.catalog.tools_stubbable);
        assert_eq!(1, report.catalog.tools_unsupported);
        assert_eq!(2, report.session.request_count);
        assert_eq!(1, report.session.refusal_count);
        assert_eq!(1, report.session.tool_calls.stubbable);
        assert_eq!(1, report.session.tool_calls.unsupported);
        assert!(report.warnings.is_empty());
    }

    #[test]
    fn report_warns_on_unsupported_protocol_versions() {
        let catalog = McpCatalog {
            server_info: McpServerInfo {
                name: "demo".to_owned(),
                version: "1.0.0".to_owned(),
            },
            tools: Vec::new(),
            resources: Vec::new(),
            prompts: Vec::new(),
            security_schemes: Vec::new(),
            required_auth_schemes: Vec::new(),
            catalog_hash: "sha256:test".to_owned(),
            source: McpCatalogSource::Manifest {
                path: "mcp.json".to_owned(),
            },
            response_stubs: Vec::new(),
            tool_policies: Default::default(),
            #[cfg(feature = "mcp-duckdb")]
            data: None,
        };
        let mut log = McpSessionLog::default();
        log.record(McpRequestLog {
            method: Some("initialize".to_owned()),
            refusal: false,
            answer: super::AnswerKind::Other,
            tool_call: None,
            protocol_version: Some(super::McpProtocolVersionLog {
                requested: Some("2099-01-01".to_owned()),
                negotiated: "2025-03-26".to_owned(),
                supported: false,
            }),
        });

        let report = McpReport::new(&catalog, log.summary());

        assert_eq!(
            Some(&1),
            report
                .session
                .protocol_versions
                .unsupported_requested
                .get("2099-01-01")
        );
        assert_eq!(1, report.warnings.len());
    }
}
