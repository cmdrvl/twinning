//! Declared responses the MCP twin replays for `tools/call` and `resources/read`.

use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};

use crate::refusal::{RefusalEnvelope, RefusalResult};

use super::catalog::McpCatalog;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpResponseStub {
    pub id: String,
    pub target: McpStubTarget,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum McpStubTarget {
    Tool {
        name: String,
        /// `None` is the tool's default: it answers any call no other stub of the tool matches.
        arguments_equals: Option<JsonValue>,
        /// The `CallToolResult` to return.
        result: JsonValue,
    },
    Resource {
        uri: String,
        /// The `ReadResourceResult` to return.
        result: JsonValue,
    },
}

/// Where stubs are declared, in a manifest or in a `--stubs` file.
#[derive(Debug, Default, Deserialize)]
pub struct StubDeclarations {
    #[serde(default, alias = "response-stubs", alias = "responseStubs")]
    pub response_stubs: Vec<JsonValue>,
    #[serde(default, rename = "x-twinning")]
    pub x_twinning: Option<XTwinningStubs>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct XTwinningStubs {
    #[serde(
        default,
        rename = "response-stubs",
        alias = "response_stubs",
        alias = "responseStubs"
    )]
    pub response_stubs: Vec<JsonValue>,
}

impl StubDeclarations {
    pub fn into_values(self) -> Vec<JsonValue> {
        let mut values = self.response_stubs;
        if let Some(extension) = self.x_twinning {
            values.extend(extension.response_stubs);
        }
        values
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStub {
    id: String,
    tool: Option<String>,
    resource: Option<String>,
    #[serde(alias = "argumentsEquals")]
    arguments_equals: Option<JsonValue>,
    content: Option<Vec<JsonValue>>,
    #[serde(rename = "structuredContent", alias = "structured_content")]
    structured_content: Option<JsonValue>,
    #[serde(rename = "isError", alias = "is_error")]
    is_error: Option<bool>,
    contents: Option<Vec<JsonValue>>,
}

/// Parses `declared` and adds it to the catalog's stubs. A stub that could never be served as
/// written refuses, naming it.
pub fn add_response_stubs(catalog: &mut McpCatalog, declared: Vec<JsonValue>) -> RefusalResult<()> {
    for value in declared {
        let label = value
            .get("id")
            .and_then(JsonValue::as_str)
            .unwrap_or("(no id)")
            .to_owned();
        let raw = serde_json::from_value::<RawStub>(value)
            .map_err(|error| stub_refusal(&label, error.to_string()))?;
        let stub = parse_stub(raw, catalog).map_err(|reason| stub_refusal(&label, reason))?;
        if catalog.response_stubs.iter().any(|held| held.id == stub.id) {
            return Err(stub_refusal(&label, "the id is declared more than once"));
        }
        if catalog
            .response_stubs
            .iter()
            .any(|held| same_match(&held.target, &stub.target))
        {
            return Err(stub_refusal(
                &label,
                "another stub already matches the same request",
            ));
        }
        catalog.response_stubs.push(stub);
    }
    Ok(())
}

fn parse_stub(raw: RawStub, catalog: &McpCatalog) -> Result<McpResponseStub, String> {
    if raw.id.trim().is_empty() {
        return Err("id must not be empty".to_owned());
    }
    let target = match (raw.tool, raw.resource) {
        (Some(name), None) => {
            if !catalog.tools.iter().any(|tool| tool.name == name) {
                return Err(format!("the catalog declares no tool `{name}`"));
            }
            if raw.contents.is_some() {
                return Err("`contents` belongs to a resource stub".to_owned());
            }
            if raw
                .arguments_equals
                .as_ref()
                .is_some_and(|arguments| !arguments.is_object())
            {
                return Err("arguments_equals must be an object".to_owned());
            }
            let content = raw.content.ok_or("a tool stub needs `content`")?;
            if content
                .iter()
                .any(|item| !item.get("type").is_some_and(JsonValue::is_string))
            {
                return Err("every content item needs a string `type`".to_owned());
            }
            let mut result = json!({
                "content": content,
                "isError": raw.is_error.unwrap_or(false)
            });
            if let Some(structured) = raw.structured_content {
                if !structured.is_object() {
                    return Err("structuredContent must be an object".to_owned());
                }
                result["structuredContent"] = structured;
            }
            McpStubTarget::Tool {
                name,
                arguments_equals: raw.arguments_equals,
                result,
            }
        }
        (None, Some(uri)) => {
            if !declares_resource(catalog, &uri) {
                return Err(format!("the catalog declares no resource for `{uri}`"));
            }
            if raw.arguments_equals.is_some()
                || raw.content.is_some()
                || raw.structured_content.is_some()
                || raw.is_error.is_some()
            {
                return Err("a resource stub takes only `contents`".to_owned());
            }
            let contents = raw.contents.ok_or("a resource stub needs `contents`")?;
            if contents.iter().any(|item| {
                !item.get("uri").is_some_and(JsonValue::is_string)
                    || !["text", "blob"]
                        .iter()
                        .any(|field| item.get(field).is_some_and(JsonValue::is_string))
            }) {
                return Err(
                    "every contents item needs a string `uri` and a string `text` or `blob`"
                        .to_owned(),
                );
            }
            McpStubTarget::Resource {
                uri,
                result: json!({ "contents": contents }),
            }
        }
        _ => return Err("a stub names exactly one of `tool` or `resource`".to_owned()),
    };
    Ok(McpResponseStub { id: raw.id, target })
}

/// A listed URI, or one that continues the literal start of a listed URI template.
fn declares_resource(catalog: &McpCatalog, uri: &str) -> bool {
    catalog.resources.iter().any(|resource| {
        resource.uri.as_deref() == Some(uri)
            || resource.uri_template.as_deref().is_some_and(|template| {
                template.split_once('{').is_some_and(|(start, _)| {
                    uri.strip_prefix(start).is_some_and(|rest| !rest.is_empty())
                })
            })
    })
}

fn same_match(left: &McpStubTarget, right: &McpStubTarget) -> bool {
    match (left, right) {
        (
            McpStubTarget::Tool {
                name: left_name,
                arguments_equals: left_arguments,
                ..
            },
            McpStubTarget::Tool {
                name: right_name,
                arguments_equals: right_arguments,
                ..
            },
        ) => left_name == right_name && left_arguments == right_arguments,
        (McpStubTarget::Resource { uri: left, .. }, McpStubTarget::Resource { uri: right, .. }) => {
            left == right
        }
        _ => false,
    }
}

type StubHit<'a> = Option<(&'a str, &'a JsonValue)>;

/// Returns an exact match or the default stub for a validated call.
pub fn tool_stub<'a>(catalog: &'a McpCatalog, tool: &str, arguments: &JsonValue) -> StubHit<'a> {
    let (exact, default) = tool_stubs(catalog, tool, arguments);
    exact.or(default)
}

/// Returns the exact and default candidates separately for dynamic dispatch.
pub(super) fn tool_stubs<'a>(
    catalog: &'a McpCatalog,
    tool: &str,
    arguments: &JsonValue,
) -> (StubHit<'a>, StubHit<'a>) {
    let mut default = None;
    for stub in &catalog.response_stubs {
        let McpStubTarget::Tool {
            name,
            arguments_equals,
            result,
        } = &stub.target
        else {
            continue;
        };
        if name != tool {
            continue;
        }
        match arguments_equals {
            Some(expected) if expected == arguments => return (Some((&stub.id, result)), None),
            None => default = Some((stub.id.as_str(), result)),
            Some(_) => {}
        }
    }
    (None, default)
}

pub fn resource_stub<'a>(
    catalog: &'a McpCatalog,
    requested: &str,
) -> Option<(&'a str, &'a JsonValue)> {
    catalog
        .response_stubs
        .iter()
        .find_map(|stub| match &stub.target {
            McpStubTarget::Resource { uri, result } if uri == requested => {
                Some((stub.id.as_str(), result))
            }
            _ => None,
        })
}

pub fn stub_refusal(stub: &str, reason: impl Into<String>) -> Box<RefusalEnvelope> {
    let reason = reason.into();
    Box::new(RefusalEnvelope::new(
        "E_MCP_RESPONSE_STUB",
        format!("MCP response stub `{stub}` cannot be served: {reason}"),
        json!({ "stub": stub, "reason": reason }),
        None,
    ))
}
