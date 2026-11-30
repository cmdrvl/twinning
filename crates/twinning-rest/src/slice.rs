//! `rest --include-path`: an OpenAPI document cut down to the matching paths and everything
//! they reference (bd-s1c9).
//!
//! A pattern matches a path whose first segments are the pattern's, so `/v1/intents` takes
//! `/v1/intents/{intent}` and not `/v1/intents_archive`; a `{...}` segment matches any
//! `{...}` segment. Every pattern must match. Components are kept only where a kept path,
//! or a component kept for one, refers to them; security schemes where a kept requirement
//! names them. Webhooks are dropped. The result is written as canonical JSON, and the twin
//! loads those bytes, so an export is exactly what runs.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

use serde_json::{Map, Value, json};

use crate::refusal::{RefusalEnvelope, RefusalResult};

use super::spec::{
    openapi_refusal, parse_openapi_raw_value, parse_rest_catalog_bytes, read_raw_spec,
};

const HTTP_METHODS: [&str; 8] = [
    "get", "put", "post", "delete", "options", "head", "patch", "trace",
];

/// Writes the sliced document to `out`, as YAML where its name ends in `.yaml` or `.yml` and
/// as JSON otherwise, after checking that it loads. Returns a line saying what was kept.
pub fn export_sliced_spec(spec: &Path, include: &[String], out: &Path) -> RefusalResult<String> {
    let raw = read_raw_spec(spec)?;
    let source = spec.display().to_string();
    let Some(sliced) = slice_spec(&raw, &source, include)? else {
        return Err(Box::new(refusal(
            "E_REST_SLICE_NO_PATTERN",
            "--export-sliced-spec needs --include-path, or x-twinning.include-paths in the spec"
                .to_owned(),
            json!({ "spec": source }),
        )));
    };
    parse_rest_catalog_bytes(&sliced.bytes, source.clone())?;

    let is_yaml = out
        .extension()
        .is_some_and(|extension| extension == "yaml" || extension == "yml");
    let written = if is_yaml {
        serde_yaml::to_string(&sliced.document)
            .map(String::into_bytes)
            .map_err(|error| Box::new(unwritable(out, error.to_string())))?
    } else {
        sliced.bytes
    };
    fs::write(out, written).map_err(|error| Box::new(unwritable(out, error.to_string())))?;
    Ok(format!(
        "Sliced spec written to {}: {} of {} paths.\n",
        out.display(),
        sliced.kept_paths,
        sliced.all_paths
    ))
}

pub(super) struct Sliced {
    /// The document as canonical JSON.
    pub(super) bytes: Vec<u8>,
    document: Value,
    kept_paths: usize,
    all_paths: usize,
}

/// `None` where neither `include` nor `x-twinning.include-paths` names a pattern. `include`
/// replaces the spec's own list.
pub(super) fn slice_spec(
    raw: &[u8],
    source: &str,
    include: &[String],
) -> RefusalResult<Option<Sliced>> {
    // A spec that cannot name patterns of its own is left alone, and unparsed, here.
    if include.is_empty() && !mentions_include_paths(raw) {
        return Ok(None);
    }
    let mut document = to_json(parse_openapi_raw_value(raw, source)?);
    let own = own_patterns(&document, source)?;
    let patterns = if include.is_empty() { &own } else { include };
    if patterns.is_empty() {
        return Ok(None);
    }

    let paths = match document.get_mut("paths").map(Value::take) {
        Some(Value::Object(paths)) => paths,
        _ => Map::new(),
    };
    let all_paths = paths.len();
    for pattern in patterns {
        if !paths.keys().any(|path| pattern_matches(pattern, path)) {
            return Err(Box::new(refusal(
                "E_REST_INCLUDE_PATH_NO_MATCH",
                format!("--include-path `{pattern}` matches no path in `{source}`"),
                json!({ "pattern": pattern, "spec": source, "path_count": all_paths }),
            )));
        }
    }
    let (kept, removed): (BTreeMap<_, _>, BTreeMap<_, _>) =
        paths.into_iter().partition(|(path, _)| {
            patterns
                .iter()
                .any(|pattern| pattern_matches(pattern, path))
        });

    let components = match document.get_mut("components").map(Value::take) {
        Some(Value::Object(components)) => components,
        _ => Map::new(),
    };
    let mut closure = Closure {
        source,
        components: &components,
        kept_paths: kept.keys().map(String::as_str).collect(),
        found: BTreeSet::new(),
        pending: Vec::new(),
    };
    closure.require_security(document.get("security"));
    for item in kept.values() {
        for method in HTTP_METHODS {
            closure.require_security(
                item.get(method)
                    .and_then(|operation| operation.get("security")),
            );
        }
        closure.scan(item)?;
    }
    while let Some(value) = closure.pending.pop() {
        closure.scan(value)?;
    }
    let mut pruned = Map::new();
    for (section, name) in &closure.found {
        if let Some(component) = components.get(section).and_then(|all| all.get(name))
            && let Value::Object(entries) = pruned
                .entry(section.clone())
                .or_insert_with(|| Value::Object(Map::new()))
        {
            entries.insert(name.clone(), component.clone());
        }
    }

    let kept_paths = kept.len();
    let Value::Object(root) = &mut document else {
        return Ok(None);
    };
    trim_extension(
        root.get_mut("x-twinning"),
        &kept.keys().cloned().collect::<Vec<_>>(),
        &removed.keys().cloned().collect::<Vec<_>>(),
    );
    root.insert(
        "paths".to_owned(),
        Value::Object(kept.into_iter().collect()),
    );
    root.remove("webhooks");
    if pruned.is_empty() {
        root.remove("components");
    } else {
        root.insert("components".to_owned(), Value::Object(pruned));
    }

    let mut bytes = serde_json::to_vec_pretty(&document).map_err(|error| {
        Box::new(refusal(
            "E_OPENAPI_PARSE",
            format!("the sliced spec of `{source}` could not be written as JSON"),
            json!({ "spec": source, "error": error.to_string() }),
        ))
    })?;
    bytes.push(b'\n');
    Ok(Some(Sliced {
        bytes,
        document,
        kept_paths,
        all_paths,
    }))
}

fn mentions_include_paths(raw: &[u8]) -> bool {
    ["include-paths", "include_paths", "includePaths"]
        .iter()
        .any(|name| {
            raw.windows(name.len())
                .any(|window| window == name.as_bytes())
        })
}

fn own_patterns(document: &Value, source: &str) -> RefusalResult<Vec<String>> {
    let Some(value) = document.get("x-twinning").and_then(|extension| {
        ["include-paths", "include_paths", "includePaths"]
            .iter()
            .find_map(|name| extension.get(name))
    }) else {
        return Ok(Vec::new());
    };
    serde_json::from_value(value.clone()).map_err(|error| {
        Box::new(refusal(
            "E_REST_INVALID_X_TWINNING",
            format!("x-twinning.include-paths in `{source}` must be a list of paths"),
            json!({ "spec": source, "error": error.to_string() }),
        ))
    })
}

fn segments(path: &str) -> Vec<&str> {
    path.split('/').filter(|part| !part.is_empty()).collect()
}

fn is_parameter(segment: &str) -> bool {
    segment.starts_with('{') && segment.ends_with('}')
}

/// Whether `path` begins with the pattern's whole segments.
fn pattern_matches(pattern: &str, path: &str) -> bool {
    let wanted = segments(pattern);
    let found = segments(path);
    !wanted.is_empty()
        && found.len() >= wanted.len()
        && wanted
            .iter()
            .zip(&found)
            .all(|(wanted, found)| wanted == found || (is_parameter(wanted) && is_parameter(found)))
}

/// Whether a request path, perhaps under a mount prefix, is one the template serves.
fn serves(template: &str, path: &str) -> bool {
    let template = segments(template);
    let path = segments(path);
    path.len() >= template.len()
        && template
            .iter()
            .zip(&path[path.len() - template.len()..])
            .all(|(wanted, found)| is_parameter(wanted) || wanted == found)
}

/// Drops the patterns, now applied, and the stubs of removed paths. A stub that matches no
/// path at all stays, so that loading still refuses it.
fn trim_extension(extension: Option<&mut Value>, kept: &[String], removed: &[String]) {
    let Some(Value::Object(extension)) = extension else {
        return;
    };
    for name in ["include-paths", "include_paths", "includePaths"] {
        extension.remove(name);
    }
    for name in ["response-stubs", "response_stubs", "responseStubs"] {
        if let Some(Value::Array(stubs)) = extension.get_mut(name) {
            stubs.retain(|stub| {
                let Some(path) = stub.get("path").and_then(Value::as_str) else {
                    return true;
                };
                kept.iter().any(|template| serves(template, path))
                    || !removed.iter().any(|template| serves(template, path))
            });
        }
    }
}

struct Closure<'a> {
    source: &'a str,
    components: &'a Map<String, Value>,
    kept_paths: BTreeSet<&'a str>,
    found: BTreeSet<(String, String)>,
    pending: Vec<&'a Value>,
}

impl<'a> Closure<'a> {
    fn require(&mut self, section: &str, name: &str) -> bool {
        let components = self.components;
        let Some(component) = components.get(section).and_then(|all| all.get(name)) else {
            return false;
        };
        if self.found.insert((section.to_owned(), name.to_owned())) {
            self.pending.push(component);
        }
        true
    }

    fn require_security(&mut self, requirements: Option<&Value>) {
        for requirement in requirements.and_then(Value::as_array).into_iter().flatten() {
            for name in requirement.as_object().into_iter().flat_map(Map::keys) {
                self.require("securitySchemes", name);
            }
        }
    }

    fn follow(&mut self, reference: &str) -> RefusalResult<()> {
        // A reference to another document is left as it is.
        let Some(local) = reference.strip_prefix('#') else {
            return Ok(());
        };
        let parts: Vec<String> = local
            .split('/')
            .skip(1)
            .map(|part| part.replace("~1", "/").replace("~0", "~"))
            .collect();
        let resolved = match parts.as_slice() {
            [root, section, name, ..] if root == "components" => self.require(section, name),
            [root, path, ..] if root == "paths" => self.kept_paths.contains(path.as_str()),
            _ => false,
        };
        if resolved {
            Ok(())
        } else {
            Err(Box::new(refusal(
                "E_REST_SLICE_REF",
                format!(
                    "the sliced spec of `{}` would not hold the target of `{reference}`",
                    self.source
                ),
                json!({ "spec": self.source, "ref": reference }),
            )))
        }
    }

    fn scan(&mut self, value: &'a Value) -> RefusalResult<()> {
        match value {
            Value::Object(fields) => {
                for (name, child) in fields {
                    match (name.as_str(), child) {
                        ("$ref", Value::String(reference)) => self.follow(reference)?,
                        // Example values are data, whatever keys they hold.
                        ("example", _) => {}
                        ("discriminator", _) => {
                            let mapping = child.get("mapping").and_then(Value::as_object);
                            for target in mapping.into_iter().flat_map(Map::values) {
                                match target.as_str() {
                                    Some(target) if target.starts_with('#') => {
                                        self.follow(target)?;
                                    }
                                    Some(name) => {
                                        self.require("schemas", name);
                                    }
                                    None => {}
                                }
                            }
                        }
                        _ => self.scan(child)?,
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    self.scan(item)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// YAML allows keys that are not strings, such as a bare response code.
fn to_json(value: serde_yaml::Value) -> Value {
    use serde_yaml::Value as Yaml;
    match value {
        Yaml::Null => Value::Null,
        Yaml::Bool(value) => Value::Bool(value),
        Yaml::Number(number) => number
            .as_i64()
            .map(Value::from)
            .or_else(|| number.as_u64().map(Value::from))
            .or_else(|| number.as_f64().map(Value::from))
            .unwrap_or(Value::Null),
        Yaml::String(value) => Value::String(value),
        Yaml::Sequence(items) => Value::Array(items.into_iter().map(to_json).collect()),
        Yaml::Mapping(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(key, value)| {
                    let key = match to_json(key) {
                        Value::String(key) => key,
                        other => other.to_string(),
                    };
                    (key, to_json(value))
                })
                .collect(),
        ),
        Yaml::Tagged(tagged) => to_json(tagged.value),
    }
}

fn unwritable(out: &Path, error: String) -> RefusalEnvelope {
    refusal(
        "E_REST_SLICE_WRITE",
        format!("the sliced spec could not be written to {}", out.display()),
        json!({ "path": out.display().to_string(), "error": error }),
    )
}

fn refusal(code: &str, message: String, detail: Value) -> RefusalEnvelope {
    openapi_refusal(code, message, detail, None)
}

#[cfg(test)]
mod tests {
    use super::{pattern_matches, serves};

    #[test]
    fn a_pattern_matches_whole_leading_segments() {
        for (pattern, path, matches) in [
            ("/v1/intents", "/v1/intents", true),
            ("/v1/intents", "/v1/intents/{intent}/confirm", true),
            ("/v1/intents/{id}", "/v1/intents/{intent}", true),
            ("/v1/intents/{id}", "/v1/intents/search", false),
            ("/v1/intents", "/v1/intents_archive", false),
            ("/v1/inten", "/v1/intents", false),
            ("/", "/v1/intents", false),
            ("", "/v1/intents", false),
        ] {
            assert_eq!(pattern_matches(pattern, path), matches, "{pattern} {path}");
        }
    }

    #[test]
    fn a_stub_path_is_served_by_its_template_under_any_mount() {
        assert!(serves("/intents/{id}", "/intents/pi_1"));
        assert!(serves("/intents/{id}", "/v1/intents/pi_1"));
        assert!(!serves("/intents/{id}", "/intents"));
        assert!(!serves("/intents", "/intents/pi_1"));
    }
}
