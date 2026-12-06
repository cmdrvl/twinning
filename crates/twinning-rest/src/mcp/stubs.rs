//! Declared responses the MCP twin replays for `tools/call` and `resources/read`.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value as JsonValue, json};
use std::collections::{BTreeMap, BTreeSet};

use crate::refusal::{RefusalEnvelope, RefusalResult};

use super::catalog::McpCatalog;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpResponseStub {
    pub id: String,
    pub target: McpStubTarget,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<StubOutcome>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StubOutcome {
    Timeout,
    Miss,
    Hit,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToolPolicy {
    pub normalize: BTreeMap<String, FieldMatch>,
    pub capture: BTreeSet<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FieldMatch {
    pub schema_default: bool,
    pub ascii_case_insensitive: bool,
    pub aliases: BTreeMap<String, String>,
}

impl FieldMatch {
    fn spelling(&self, name: &str) -> String {
        if self.ascii_case_insensitive {
            name.to_ascii_lowercase()
        } else {
            name.to_owned()
        }
    }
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
    #[serde(default)]
    pub tools: BTreeMap<String, ToolPolicy>,
    #[serde(
        default,
        rename = "response-stubs",
        alias = "response_stubs",
        alias = "responseStubs"
    )]
    pub response_stubs: Vec<JsonValue>,
}

impl StubDeclarations {
    pub fn apply(self, catalog: &mut McpCatalog) -> RefusalResult<()> {
        let mut values = self.response_stubs;
        if let Some(extension) = self.x_twinning {
            values.extend(extension.response_stubs);
            for (name, mut policy) in extension.tools {
                let tool = catalog
                    .tool(&name)
                    .ok_or_else(|| stub_refusal(&name, "policy names an undeclared tool"))?;
                for field in policy.normalize.keys().chain(policy.capture.iter()) {
                    if tool.input_schema["properties"].get(field).is_none() {
                        return Err(stub_refusal(
                            &name,
                            format!("undeclared policy field {field}"),
                        ));
                    }
                }
                for (field, rule) in &mut policy.normalize {
                    if rule.schema_default
                        && tool.input_schema["properties"][field]
                            .get("default")
                            .is_none()
                    {
                        return Err(stub_refusal(
                            &name,
                            format!("{field} has no schema default"),
                        ));
                    }
                    for (alias, target) in std::mem::take(&mut rule.aliases) {
                        let key = rule.spelling(&alias);
                        let value = rule.spelling(&target);
                        if rule.aliases.insert(key, value).is_some() {
                            return Err(stub_refusal(
                                &name,
                                format!("duplicate alias for {field}"),
                            ));
                        }
                    }
                    if rule
                        .aliases
                        .iter()
                        .any(|(key, value)| key != value && rule.aliases.contains_key(value))
                    {
                        return Err(stub_refusal(&name, format!("chained alias for {field}")));
                    }
                }
                if catalog.tool_policies.insert(name.clone(), policy).is_some() {
                    return Err(stub_refusal(&name, "duplicate tool policy"));
                }
            }
        }
        // An overlay may introduce a policy for previously loaded recordings.
        for (i, stub) in catalog.response_stubs.iter().enumerate() {
            if catalog.response_stubs[..i]
                .iter()
                .any(|held| same_match(catalog, &held.target, &stub.target))
            {
                return Err(stub_refusal(
                    &stub.id,
                    "another stub already matches the same request",
                ));
            }
        }
        add_response_stubs(catalog, values)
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
    #[serde(default, rename = "_meta", deserialize_with = "deserialize_meta")]
    meta: Option<Map<String, JsonValue>>,
    #[serde(default)]
    outcomes: Vec<StubOutcome>,
}

fn deserialize_meta<'de, D>(deserializer: D) -> Result<Option<Map<String, JsonValue>>, D::Error>
where
    D: Deserializer<'de>,
{
    Map::deserialize(deserializer).map(Some)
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
            .any(|held| same_match(catalog, &held.target, &stub.target))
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
    let mut target = match (raw.tool, raw.resource) {
        (Some(name), None) => {
            if catalog.tool(&name).is_none() {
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
            if !raw.outcomes.is_empty()
                || raw.arguments_equals.is_some()
                || raw.content.is_some()
                || raw.structured_content.is_some()
                || raw.is_error.is_some()
            {
                return Err("a resource stub takes only `contents` and optional `_meta`".to_owned());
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
    if let Some(meta) = raw.meta {
        let result = match &mut target {
            McpStubTarget::Tool { result, .. } | McpStubTarget::Resource { result, .. } => result,
        };
        result["_meta"] = JsonValue::Object(meta);
    }
    Ok(McpResponseStub {
        id: raw.id,
        target,
        outcomes: raw.outcomes,
    })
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

fn equivalent(catalog: &McpCatalog, name: &str, left: &JsonValue, right: &JsonValue) -> bool {
    if left == right {
        return true;
    }
    let Some(policy) = catalog
        .tool_policies
        .get(name)
        .filter(|p| !p.normalize.is_empty())
    else {
        return false;
    };
    let tool = catalog.tool(name).expect("validated tool");
    let (Some(left), Some(right)) = (left.as_object(), right.as_object()) else {
        return false;
    };
    let matches = |field: &String| {
        let (a, b) = (left.get(field), right.get(field));
        if a == b {
            return true;
        }
        let Some(rule) = policy.normalize.get(field) else {
            return false;
        };
        let default = if rule.schema_default {
            tool.input_schema["properties"][field].get("default")
        } else {
            None
        };
        match (a.or(default), b.or(default)) {
            (Some(JsonValue::String(a)), Some(JsonValue::String(b))) => {
                let a = rule.spelling(a);
                let b = rule.spelling(b);
                rule.aliases.get(&a).unwrap_or(&a) == rule.aliases.get(&b).unwrap_or(&b)
            }
            (a, b) => a == b,
        }
    };
    left.keys().all(matches) && right.keys().filter(|k| !left.contains_key(*k)).all(matches)
}

fn same_match(catalog: &McpCatalog, left: &McpStubTarget, right: &McpStubTarget) -> bool {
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
        ) => {
            left_name == right_name
                && match (left_arguments, right_arguments) {
                    (Some(left), Some(right)) => equivalent(catalog, left_name, left, right),
                    (None, None) => true,
                    _ => false,
                }
        }
        (McpStubTarget::Resource { uri: left, .. }, McpStubTarget::Resource { uri: right, .. }) => {
            left == right
        }
        _ => false,
    }
}

type StubHit<'a> = Option<(&'a McpResponseStub, &'a JsonValue)>;

/// Returns an exact match or the default stub for a validated call.
pub fn tool_stub<'a>(
    catalog: &'a McpCatalog,
    tool: &str,
    arguments: &JsonValue,
) -> Option<(&'a str, &'a JsonValue)> {
    let (exact, default) = tool_stubs(catalog, tool, arguments);
    exact
        .or(default)
        .map(|(stub, result)| (stub.id.as_str(), result))
}

/// Returns the exact and default candidates separately for dynamic dispatch.
pub(super) fn tool_stubs<'a>(
    catalog: &'a McpCatalog,
    tool: &str,
    arguments: &JsonValue,
) -> (StubHit<'a>, StubHit<'a>) {
    let mut default = None;
    let mut matched = None;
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
            Some(expected) if equivalent(catalog, tool, expected, arguments) => {
                matched = Some((stub, result))
            }
            None => default = Some((stub, result)),
            Some(_) => {}
        }
    }
    (matched, default)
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
