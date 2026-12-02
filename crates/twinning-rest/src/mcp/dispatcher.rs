//! JSON-RPC 2.0 dispatcher for the MCP twin surface.

use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue, json};

use super::{
    catalog::{McpCatalog, McpPrompt, McpResource, McpTool},
    report::McpSessionLog,
    stubs::{McpResponseStub, StubOutcome, resource_stub, tool_stubs},
    version::negotiate_initialize_protocol,
};

pub const JSONRPC_PARSE_ERROR: i64 = -32700;
pub const JSONRPC_INVALID_REQUEST: i64 = -32600;
pub const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;
pub const JSONRPC_INVALID_PARAMS: i64 = -32602;
pub const JSONRPC_SERVER_ERROR: i64 = -32000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: Option<JsonValue>,
    #[serde(default)]
    pub id: Option<JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: JsonValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<JsonValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolExecutability {
    Stubbable,
    UnsupportedShape,
}

/// How the twin answered, as far as the session report counts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnswerKind {
    /// A declared response stub.
    ResponseStub(String),
    /// A `tools/call` whose arguments the tool's `inputSchema` rejects.
    ArgumentsRefused,
    #[cfg(feature = "mcp-duckdb")]
    DuckDb,
    Other,
}

pub(super) fn response_is_refusal(response: &JsonRpcResponse, _answer: &AnswerKind) -> bool {
    #[cfg(feature = "mcp-duckdb")]
    if *_answer == AnswerKind::DuckDb {
        return response
            .result
            .as_ref()
            .is_some_and(|result| result["isError"] == true);
    }
    response.error.is_some()
}

pub fn dispatch(request: JsonRpcRequest, catalog: &McpCatalog) -> Option<JsonRpcResponse> {
    dispatch_with_kind(request, catalog).0
}

pub fn dispatch_with_kind(
    request: JsonRpcRequest,
    catalog: &McpCatalog,
) -> (Option<JsonRpcResponse>, AnswerKind) {
    dispatch_in_session(request, catalog, &mut McpSessionLog::default())
}

/// Dispatch a request with the replay positions and selected captures of this twin run.
pub fn dispatch_in_session(
    request: JsonRpcRequest,
    catalog: &McpCatalog,
    session: &mut McpSessionLog,
) -> (Option<JsonRpcResponse>, AnswerKind) {
    let mut kind = AnswerKind::Other;
    let response = respond(request, catalog, &mut kind, session);
    (response, kind)
}

fn respond(
    request: JsonRpcRequest,
    catalog: &McpCatalog,
    kind: &mut AnswerKind,
    session: &mut McpSessionLog,
) -> Option<JsonRpcResponse> {
    if request.id.is_none() && request.method.starts_with("notifications/") {
        return None;
    }

    let id = request.id.clone().unwrap_or(JsonValue::Null);
    if request.jsonrpc != "2.0" {
        return Some(error_response(
            id,
            JSONRPC_INVALID_REQUEST,
            "invalid JSON-RPC version",
            None,
        ));
    }

    Some(match request.method.as_str() {
        "initialize" => result_response(id, initialize_result(catalog, request.params.as_ref())),
        "tools/list" => result_response(id, tools_list_result(catalog)),
        "tools/call" => tools_call_response(id, request.params.as_ref(), catalog, kind, session),
        "resources/list" => result_response(id, resources_list_result(catalog)),
        "resources/read" => resources_read_response(id, request.params.as_ref(), catalog, kind),
        "prompts/list" => result_response(id, prompts_list_result(catalog)),
        "prompts/get" => prompts_get_response(id, request.params.as_ref(), catalog),
        _ => error_response(
            id,
            JSONRPC_METHOD_NOT_FOUND,
            format!("method not found: {}", request.method),
            None,
        ),
    })
}

pub fn classify_tool_executability(tool: &McpTool) -> ToolExecutability {
    if tool.output_schema.is_none() || is_stateful_tool_name(&tool.name) {
        return ToolExecutability::UnsupportedShape;
    }
    ToolExecutability::Stubbable
}

fn initialize_result(catalog: &McpCatalog, params: Option<&JsonValue>) -> JsonValue {
    let protocol = negotiate_initialize_protocol(params);
    json!({
        "protocolVersion": protocol.negotiated,
        "capabilities": {
            "tools": { "listChanged": false },
            "resources": { "listChanged": false, "subscribe": false },
            "prompts": { "listChanged": false }
        },
        "serverInfo": {
            "name": catalog.server_info.name,
            "version": catalog.server_info.version
        }
    })
}

fn tools_list_result(catalog: &McpCatalog) -> JsonValue {
    json!({
        "tools": catalog
            .tools
            .iter()
            .map(tool_list_entry)
            .collect::<Vec<_>>()
    })
}

fn tool_list_entry(tool: &McpTool) -> JsonValue {
    json!({
        "name": tool.name,
        "description": tool.description,
        "inputSchema": tool.input_schema
    })
}

fn tools_call_response(
    id: JsonValue,
    params: Option<&JsonValue>,
    catalog: &McpCatalog,
    kind: &mut AnswerKind,
    session: &mut McpSessionLog,
) -> JsonRpcResponse {
    let Some(name) = params
        .and_then(|params| params.get("name"))
        .and_then(JsonValue::as_str)
    else {
        return error_response(
            id,
            JSONRPC_INVALID_PARAMS,
            "tools/call params must include string field `name`",
            None,
        );
    };

    let Some(tool) = catalog.tools.iter().find(|tool| tool.name == name) else {
        return error_response(
            id,
            JSONRPC_INVALID_PARAMS,
            format!("unknown tool: {name}"),
            None,
        );
    };

    if let Err(validation) = validate_tool_arguments(&tool.input_schema, params) {
        let (code, message) = if validation.kind == "unsupported_schema" {
            (
                JSONRPC_SERVER_ERROR,
                format!(
                    "tool {name} input schema is unsupported at {}: {}",
                    validation.path, validation.detail
                ),
            )
        } else {
            *kind = AnswerKind::ArgumentsRefused;
            (
                JSONRPC_INVALID_PARAMS,
                format!(
                    "tool {name} arguments invalid at {}: {}",
                    validation.path, validation.detail
                ),
            )
        };
        return error_response(
            id,
            code,
            message,
            Some(json!({
                "kind": validation.kind,
                "tool": name,
                "path": validation.path,
                "detail": validation.detail
            })),
        );
    }

    let arguments = call_arguments(params);
    session.capture(catalog, name, &arguments);
    let (exact, default) = tool_stubs(catalog, name, &arguments);
    if let Some(hit) = exact
        && let Some(result) = replay(session, hit, kind)
    {
        return result_response(id, result);
    }
    #[cfg(feature = "mcp-duckdb")]
    if let Some(result) = catalog
        .data
        .as_ref()
        .and_then(|data| data.call(name, &arguments))
    {
        *kind = AnswerKind::DuckDb;
        return result_response(id, result);
    }
    if let Some(hit) = default
        && let Some(result) = replay(session, hit, kind)
    {
        return result_response(id, result);
    }

    if classify_tool_executability(tool) == ToolExecutability::UnsupportedShape {
        return error_response(
            id,
            JSONRPC_SERVER_ERROR,
            "unsupported_shape",
            Some(json!({
                "kind": "unsupported_shape",
                "tool": name,
                "reason": "no output schema or stateful operation"
            })),
        );
    }

    let schema = tool
        .output_schema
        .as_ref()
        .expect("stubbable tool has an output schema");
    let stub = stub_from_schema(schema);
    let text = serde_json::to_string(&stub).unwrap_or_else(|_| "<stub>".to_owned());
    result_response(
        id,
        json!({
            "content": [
                {
                    "type": "text",
                    "text": text
                }
            ],
            "isError": false
        }),
    )
}

fn replay(
    session: &mut McpSessionLog,
    (stub, result): (&McpResponseStub, &JsonValue),
    kind: &mut AnswerKind,
) -> Option<JsonValue> {
    let result = match session.next_outcome(stub) {
        StubOutcome::Miss => return None,
        StubOutcome::Hit => result.clone(),
        StubOutcome::Timeout => {
            json!({"isError":true, "content":[{"type":"text","text":"simulated timeout"}],"structuredContent":{"error_kind":"timeout"}})
        }
    };
    *kind = AnswerKind::ResponseStub(stub.id.clone());
    Some(result)
}

fn resources_list_result(catalog: &McpCatalog) -> JsonValue {
    json!({
        "resources": catalog
            .resources
            .iter()
            .map(resource_list_entry)
            .collect::<Vec<_>>()
    })
}

fn resource_list_entry(resource: &McpResource) -> JsonValue {
    let mut entry = JsonMap::new();
    if let Some(uri) = &resource.uri {
        entry.insert("uri".to_owned(), JsonValue::String(uri.clone()));
    }
    if let Some(uri_template) = &resource.uri_template {
        entry.insert(
            "uriTemplate".to_owned(),
            JsonValue::String(uri_template.clone()),
        );
    }
    entry.insert("name".to_owned(), JsonValue::String(resource.name.clone()));
    if let Some(mime_type) = &resource.mime_type {
        entry.insert("mimeType".to_owned(), JsonValue::String(mime_type.clone()));
    }
    JsonValue::Object(entry)
}

fn resources_read_response(
    id: JsonValue,
    params: Option<&JsonValue>,
    catalog: &McpCatalog,
    kind: &mut AnswerKind,
) -> JsonRpcResponse {
    let Some(uri) = params
        .and_then(|params| params.get("uri"))
        .and_then(JsonValue::as_str)
    else {
        return error_response(
            id,
            JSONRPC_INVALID_PARAMS,
            "resources/read params must include string field `uri`",
            None,
        );
    };

    if let Some((stub, result)) = resource_stub(catalog, uri) {
        *kind = AnswerKind::ResponseStub(stub.to_owned());
        return result_response(id, result.clone());
    }

    result_response(
        id,
        json!({
            "contents": [
                {
                    "uri": uri,
                    "text": "",
                    "mimeType": "text/plain"
                }
            ]
        }),
    )
}

fn prompts_list_result(catalog: &McpCatalog) -> JsonValue {
    json!({
        "prompts": catalog
            .prompts
            .iter()
            .map(prompt_list_entry)
            .collect::<Vec<_>>()
    })
}

fn prompt_list_entry(prompt: &McpPrompt) -> JsonValue {
    json!({
        "name": prompt.name,
        "description": prompt.description,
        "arguments": prompt.arguments
    })
}

fn prompts_get_response(
    id: JsonValue,
    params: Option<&JsonValue>,
    catalog: &McpCatalog,
) -> JsonRpcResponse {
    let Some(name) = params
        .and_then(|params| params.get("name"))
        .and_then(JsonValue::as_str)
    else {
        return error_response(
            id,
            JSONRPC_INVALID_PARAMS,
            "prompts/get params must include string field `name`",
            None,
        );
    };

    if !catalog.prompts.iter().any(|prompt| prompt.name == name) {
        return error_response(
            id,
            JSONRPC_INVALID_PARAMS,
            format!("unknown prompt: {name}"),
            None,
        );
    }

    result_response(
        id,
        json!({
            "messages": [
                {
                    "role": "user",
                    "content": {
                        "type": "text",
                        "text": format!("<stub prompt: {name}>")
                    }
                }
            ]
        }),
    )
}

fn result_response(id: JsonValue, result: JsonValue) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0".to_owned(),
        id,
        result: Some(result),
        error: None,
    }
}

fn error_response(
    id: JsonValue,
    code: i64,
    message: impl Into<String>,
    data: Option<JsonValue>,
) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0".to_owned(),
        id,
        result: None,
        error: Some(JsonRpcError {
            code,
            message: message.into(),
            data,
        }),
    }
}

struct InputSchemaError {
    kind: &'static str,
    path: String,
    detail: String,
}

fn validate_tool_arguments(
    schema: &JsonValue,
    params: Option<&JsonValue>,
) -> Result<(), InputSchemaError> {
    validate_json_schema(schema, &call_arguments(params), "$")
}

/// A call with no `arguments` has empty ones.
fn call_arguments(params: Option<&JsonValue>) -> JsonValue {
    params
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| JsonValue::Object(JsonMap::new()))
}

fn validate_json_schema(
    schema: &JsonValue,
    value: &JsonValue,
    path: &str,
) -> Result<(), InputSchemaError> {
    if let Some(schema_is_true) = schema.as_bool() {
        return if schema_is_true {
            Ok(())
        } else {
            Err(schema_validation_error(
                path,
                "value is rejected by the input schema",
            ))
        };
    }
    let Some(schema) = schema.as_object() else {
        return Err(unsupported_schema_error(
            path,
            "input schema must be an object or boolean",
        ));
    };

    const UNSUPPORTED_ASSERTIONS: &[&str] = &[
        "$ref",
        "$dynamicRef",
        "$recursiveRef",
        "allOf",
        "oneOf",
        "not",
        "pattern",
        "format",
        "patternProperties",
        "propertyNames",
        "dependencies",
        "dependentRequired",
        "dependentSchemas",
        "contains",
        "minContains",
        "maxContains",
        "additionalItems",
        "prefixItems",
        "unevaluatedItems",
        "unevaluatedProperties",
        "multipleOf",
        "if",
        "then",
        "else",
        "contentEncoding",
        "contentMediaType",
        "contentSchema",
    ];
    if let Some(keyword) = UNSUPPORTED_ASSERTIONS
        .iter()
        .find(|keyword| schema.contains_key(**keyword))
    {
        return Err(unsupported_schema_error(
            path,
            format!("input schema keyword {keyword} is unsupported"),
        ));
    }

    if let Some(union) = schema.get("anyOf") {
        let unsupported = || {
            unsupported_schema_error(
                path,
                "anyOf supports one typed branch and one plain null branch",
            )
        };
        let [left, right] = union
            .as_array()
            .map(Vec::as_slice)
            .ok_or_else(unsupported)?
        else {
            return Err(unsupported());
        };
        let plain_null = json!({"type": "null"});
        let branch = if left == &plain_null {
            right
        } else if right == &plain_null {
            left
        } else {
            return Err(unsupported());
        };
        let ty = branch
            .get("type")
            .and_then(JsonValue::as_str)
            .ok_or_else(unsupported)?;
        if ty == "null" || !is_supported_json_type(ty) {
            return Err(unsupported());
        }
        // Check unsupported assertions even when the null branch matches.
        match validate_json_schema(branch, value, path) {
            Err(err) if value.is_null() && err.kind == "schema_validation_failed" => {}
            result => result?,
        }
    }

    if let Some(schema_type) = schema.get("type") {
        let allowed_types = match schema_type {
            JsonValue::String(schema_type) => vec![schema_type.as_str()],
            JsonValue::Array(schema_types) => schema_types
                .iter()
                .map(|schema_type| {
                    schema_type.as_str().ok_or_else(|| {
                        unsupported_schema_error(path, "type array must contain only strings")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => {
                return Err(unsupported_schema_error(
                    path,
                    "type must be a string or array",
                ));
            }
        };
        if allowed_types.is_empty()
            || allowed_types
                .iter()
                .any(|schema_type| !is_supported_json_type(schema_type))
        {
            return Err(unsupported_schema_error(
                path,
                "input schema has an empty or unknown type",
            ));
        }
        if !allowed_types
            .iter()
            .any(|schema_type| json_value_matches_type(value, schema_type))
        {
            return Err(schema_validation_error(
                path,
                format!(
                    "expected {}, received {}",
                    allowed_types.join(" or "),
                    json_value_type_name(value)
                ),
            ));
        }
    }

    if let Some(constraint) = schema.get("const")
        && constraint != value
    {
        return Err(schema_validation_error(path, "value does not match const"));
    }
    if let Some(values) = schema.get("enum") {
        let Some(values) = values.as_array() else {
            return Err(unsupported_schema_error(path, "enum must be an array"));
        };
        if !values.contains(value) {
            return Err(schema_validation_error(path, "value is not in enum"));
        }
    }

    if let Some(object) = value.as_object() {
        if let Some(required) = schema.get("required") {
            let Some(required) = required.as_array() else {
                return Err(unsupported_schema_error(path, "required must be an array"));
            };
            for property in required {
                let Some(property) = property.as_str() else {
                    return Err(unsupported_schema_error(
                        path,
                        "required must contain only strings",
                    ));
                };
                if !object.contains_key(property) {
                    return Err(schema_validation_error(
                        &schema_field_path(path, property),
                        "required property is missing",
                    ));
                }
            }
        }

        if let Some(minimum) = schema_integer_keyword(schema, "minProperties", path)?
            && object.len() < minimum
        {
            return Err(schema_validation_error(
                path,
                format!(
                    "expected at least {minimum} properties, received {}",
                    object.len()
                ),
            ));
        }
        if let Some(maximum) = schema_integer_keyword(schema, "maxProperties", path)?
            && object.len() > maximum
        {
            return Err(schema_validation_error(
                path,
                format!(
                    "expected at most {maximum} properties, received {}",
                    object.len()
                ),
            ));
        }

        let properties =
            match schema.get("properties") {
                None => None,
                Some(properties) => Some(properties.as_object().ok_or_else(|| {
                    unsupported_schema_error(path, "properties must be an object")
                })?),
            };
        for (property, property_value) in object {
            let property_path = schema_field_path(path, property);
            if let Some(property_schema) =
                properties.and_then(|properties| properties.get(property))
            {
                validate_json_schema(property_schema, property_value, &property_path)?;
            } else if let Some(additional_schema) = schema.get("additionalProperties") {
                validate_json_schema(additional_schema, property_value, &property_path)?;
            }
        }
    }

    if let Some(items) = value.as_array() {
        if let Some(minimum) = schema_integer_keyword(schema, "minItems", path)?
            && items.len() < minimum
        {
            return Err(schema_validation_error(
                path,
                format!(
                    "expected at least {minimum} items, received {}",
                    items.len()
                ),
            ));
        }
        if let Some(maximum) = schema_integer_keyword(schema, "maxItems", path)?
            && items.len() > maximum
        {
            return Err(schema_validation_error(
                path,
                format!("expected at most {maximum} items, received {}", items.len()),
            ));
        }
        if schema.get("uniqueItems") == Some(&JsonValue::Bool(true)) {
            for index in 0..items.len() {
                if items[..index].contains(&items[index]) {
                    return Err(schema_validation_error(
                        &format!("{path}[{index}]"),
                        "array item is not unique",
                    ));
                }
            }
        }
        if let Some(item_schema) = schema.get("items") {
            for (index, item) in items.iter().enumerate() {
                validate_json_schema(item_schema, item, &format!("{path}[{index}]"))?;
            }
        }
    }

    if let Some(string) = value.as_str() {
        if let Some(minimum) = schema_integer_keyword(schema, "minLength", path)?
            && string.chars().count() < minimum
        {
            return Err(schema_validation_error(
                path,
                format!("expected at least {minimum} characters"),
            ));
        }
        if let Some(maximum) = schema_integer_keyword(schema, "maxLength", path)?
            && string.chars().count() > maximum
        {
            return Err(schema_validation_error(
                path,
                format!("expected at most {maximum} characters"),
            ));
        }
    }

    if let Some(number) = value.as_f64() {
        for keyword in ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] {
            let Some(limit) = schema.get(keyword) else {
                continue;
            };
            let Some(limit) = limit.as_f64() else {
                return Err(unsupported_schema_error(
                    path,
                    format!("{keyword} must be a number"),
                ));
            };
            let violates = match keyword {
                "minimum" => number < limit,
                "maximum" => number > limit,
                "exclusiveMinimum" => number <= limit,
                "exclusiveMaximum" => number >= limit,
                _ => false,
            };
            if violates {
                return Err(schema_validation_error(
                    path,
                    format!("number violates {keyword} {limit}"),
                ));
            }
        }
    }

    Ok(())
}

fn schema_integer_keyword(
    schema: &serde_json::Map<String, JsonValue>,
    keyword: &str,
    path: &str,
) -> Result<Option<usize>, InputSchemaError> {
    let Some(value) = schema.get(keyword) else {
        return Ok(None);
    };
    let Some(value) = value.as_u64().and_then(|value| usize::try_from(value).ok()) else {
        return Err(unsupported_schema_error(
            path,
            format!("{keyword} must be a non-negative integer"),
        ));
    };
    Ok(Some(value))
}

fn schema_field_path(path: &str, field: &str) -> String {
    if !field.is_empty()
        && field
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_')
    {
        format!("{path}.{field}")
    } else {
        format!(
            "{path}[{}]",
            serde_json::to_string(field).expect("string JSON serialization")
        )
    }
}

fn json_value_matches_type(value: &JsonValue, expected: &str) -> bool {
    match expected {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "integer" => {
            value.as_i64().is_some()
                || value.as_u64().is_some()
                || value.as_f64().is_some_and(|number| number.fract() == 0.0)
        }
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    }
}

fn is_supported_json_type(expected: &str) -> bool {
    matches!(
        expected,
        "object" | "array" | "string" | "integer" | "number" | "boolean" | "null"
    )
}

fn json_value_type_name(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(number) if number.is_i64() || number.is_u64() => "integer",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn schema_validation_error(path: &str, detail: impl Into<String>) -> InputSchemaError {
    InputSchemaError {
        kind: "schema_validation_failed",
        path: path.to_owned(),
        detail: detail.into(),
    }
}

fn unsupported_schema_error(path: &str, detail: impl Into<String>) -> InputSchemaError {
    InputSchemaError {
        kind: "unsupported_schema",
        path: path.to_owned(),
        detail: detail.into(),
    }
}

fn is_stateful_tool_name(name: &str) -> bool {
    let lowercase = name.to_ascii_lowercase();
    ["write", "create", "delete", "update", "send", "post"]
        .iter()
        .any(|needle| lowercase.contains(needle))
}

fn stub_from_schema(schema: &JsonValue) -> JsonValue {
    if let Some(value) = schema.get("default") {
        return value.clone();
    }
    if let Some(value) = schema.get("const") {
        return value.clone();
    }
    if let Some(value) = schema
        .get("enum")
        .and_then(JsonValue::as_array)
        .and_then(|values| values.first())
    {
        return value.clone();
    }
    for combinator in ["oneOf", "anyOf", "allOf"] {
        if let Some(value) = schema
            .get(combinator)
            .and_then(JsonValue::as_array)
            .and_then(|schemas| schemas.first())
        {
            return stub_from_schema(value);
        }
    }

    match schema_type(schema).as_deref() {
        Some("object") => object_stub(schema),
        Some("array") => JsonValue::Array(Vec::new()),
        Some("integer" | "number") => json!(0),
        Some("boolean") => JsonValue::Bool(false),
        Some("null") => JsonValue::Null,
        Some("string") => JsonValue::String(String::new()),
        Some(_) | None if schema.get("properties").is_some() => object_stub(schema),
        Some(_) | None => JsonValue::Object(JsonMap::new()),
    }
}

fn schema_type(schema: &JsonValue) -> Option<String> {
    match schema.get("type") {
        Some(JsonValue::String(kind)) => Some(kind.clone()),
        Some(JsonValue::Array(kinds)) => kinds
            .iter()
            .filter_map(JsonValue::as_str)
            .find(|kind| *kind != "null")
            .map(str::to_owned),
        _ => None,
    }
}

fn object_stub(schema: &JsonValue) -> JsonValue {
    let mut object = JsonMap::new();
    if let Some(properties) = schema.get("properties").and_then(JsonValue::as_object) {
        for (name, property_schema) in properties {
            object.insert(name.clone(), stub_from_schema(property_schema));
        }
    }
    JsonValue::Object(object)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        JSONRPC_INVALID_PARAMS, JSONRPC_METHOD_NOT_FOUND, JSONRPC_SERVER_ERROR, JsonRpcRequest,
        ToolExecutability, classify_tool_executability, dispatch,
    };
    use crate::mcp::catalog::{
        McpCatalog, McpCatalogSource, McpPrompt, McpPromptArgument, McpResource, McpServerInfo,
        McpTool,
    };

    #[test]
    fn initialize_returns_capabilities_and_server_info() {
        let response = dispatch(
            request(
                1,
                "initialize",
                Some(json!({ "protocolVersion": "2024-11-05" })),
            ),
            &catalog(),
        )
        .expect("response");
        let result = response.result.expect("result");

        assert_eq!("2024-11-05", result["protocolVersion"]);
        assert_eq!("demo", result["serverInfo"]["name"]);
        assert_eq!(false, result["capabilities"]["tools"]["listChanged"]);
    }

    #[test]
    fn initialize_negotiates_unsupported_client_protocol_to_latest_supported() {
        let response = dispatch(
            request(
                11,
                "initialize",
                Some(json!({ "protocolVersion": "2099-01-01" })),
            ),
            &catalog(),
        )
        .expect("response");
        let result = response.result.expect("result");

        assert_eq!("2025-03-26", result["protocolVersion"]);
    }

    #[test]
    fn tools_list_returns_catalog_tools() {
        let response = dispatch(request(2, "tools/list", None), &catalog()).expect("response");
        let tools = response.result.expect("result")["tools"]
            .as_array()
            .expect("tools array")
            .clone();

        assert_eq!(2, tools.len());
        assert_eq!("lookup", tools[0]["name"]);
        assert_eq!("object", tools[0]["inputSchema"]["type"]);
    }

    #[test]
    fn tools_call_with_output_schema_returns_typed_stub() {
        let response = dispatch(
            request(3, "tools/call", Some(json!({ "name": "lookup" }))),
            &catalog(),
        )
        .expect("response");

        let result = response.result.expect("result");
        assert_eq!(false, result["isError"]);
        assert_eq!(
            r#"{"count":0,"items":[],"ok":false,"title":""}"#,
            result["content"][0]["text"]
        );
    }

    #[test]
    fn tools_call_without_output_schema_returns_unsupported_shape() {
        let response = dispatch(
            request(4, "tools/call", Some(json!({ "name": "read_freeform" }))),
            &catalog(),
        )
        .expect("response");

        let error = response.error.expect("error");
        assert_eq!(JSONRPC_SERVER_ERROR, error.code);
        assert_eq!("unsupported_shape", error.data.expect("data")["kind"]);
    }

    #[test]
    fn unknown_tool_returns_invalid_params() {
        let response = dispatch(
            request(5, "tools/call", Some(json!({ "name": "missing" }))),
            &catalog(),
        )
        .expect("response");

        assert_eq!(JSONRPC_INVALID_PARAMS, response.error.expect("error").code);
    }

    #[test]
    fn resources_list_and_read_return_stub_contents() {
        let response = dispatch(request(6, "resources/list", None), &catalog()).expect("response");
        assert_eq!(
            "file:///tmp/demo",
            response.result.expect("result")["resources"][0]["uri"]
        );

        let response = dispatch(
            request(
                7,
                "resources/read",
                Some(json!({ "uri": "file:///tmp/demo" })),
            ),
            &catalog(),
        )
        .expect("response");
        assert_eq!("", response.result.expect("result")["contents"][0]["text"]);
    }

    #[test]
    fn prompts_list_and_get_return_stub_prompt() {
        let response = dispatch(request(8, "prompts/list", None), &catalog()).expect("response");
        assert_eq!(
            "summarize",
            response.result.expect("result")["prompts"][0]["name"]
        );

        let response = dispatch(
            request(9, "prompts/get", Some(json!({ "name": "summarize" }))),
            &catalog(),
        )
        .expect("response");
        assert_eq!(
            "<stub prompt: summarize>",
            response.result.expect("result")["messages"][0]["content"]["text"]
        );
    }

    #[test]
    fn unknown_method_returns_method_not_found() {
        let response = dispatch(request(10, "not/a-method", None), &catalog()).expect("response");

        assert_eq!(
            JSONRPC_METHOD_NOT_FOUND,
            response.error.expect("error").code
        );
    }

    #[test]
    fn initialized_notification_returns_no_response() {
        let response = dispatch(
            JsonRpcRequest {
                jsonrpc: "2.0".to_owned(),
                method: "notifications/initialized".to_owned(),
                params: None,
                id: None,
            },
            &catalog(),
        );

        assert!(response.is_none());
    }

    #[test]
    fn tool_executability_requires_output_schema_and_non_stateful_name() {
        let catalog = catalog();

        assert_eq!(
            ToolExecutability::Stubbable,
            classify_tool_executability(&catalog.tools[0])
        );
        assert_eq!(
            ToolExecutability::UnsupportedShape,
            classify_tool_executability(&catalog.tools[1])
        );

        let mut stateful_with_schema = catalog.tools[0].clone();
        stateful_with_schema.name = "create_lookup".to_owned();
        assert_eq!(
            ToolExecutability::UnsupportedShape,
            classify_tool_executability(&stateful_with_schema)
        );
    }

    fn request(id: i64, method: &str, params: Option<serde_json::Value>) -> JsonRpcRequest {
        JsonRpcRequest {
            jsonrpc: "2.0".to_owned(),
            method: method.to_owned(),
            params,
            id: Some(json!(id)),
        }
    }

    fn catalog() -> McpCatalog {
        McpCatalog {
            server_info: McpServerInfo {
                name: "demo".to_owned(),
                version: "1.0.0".to_owned(),
            },
            tools: vec![
                McpTool {
                    name: "lookup".to_owned(),
                    description: Some("Lookup a value".to_owned()),
                    input_schema: json!({ "type": "object" }),
                    output_schema: Some(json!({
                        "type": "object",
                        "properties": {
                            "count": { "type": "integer" },
                            "items": { "type": "array", "items": { "type": "string" } },
                            "ok": { "type": "boolean" },
                            "title": { "type": "string" }
                        }
                    })),
                },
                McpTool {
                    name: "read_freeform".to_owned(),
                    description: None,
                    input_schema: json!({ "type": "object" }),
                    output_schema: None,
                },
            ],
            resources: vec![McpResource {
                uri: Some("file:///tmp/demo".to_owned()),
                uri_template: None,
                name: "demo".to_owned(),
                mime_type: Some("text/plain".to_owned()),
            }],
            prompts: vec![McpPrompt {
                name: "summarize".to_owned(),
                description: Some("Summarize input".to_owned()),
                arguments: vec![McpPromptArgument {
                    name: "topic".to_owned(),
                    description: None,
                    required: Some(true),
                }],
            }],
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
        }
    }
}
