//! Validation of an `application/x-www-form-urlencoded` request body against the operation's
//! declared form schema (bd-f4u8). It runs where a response stub or a refusal route would
//! answer without the body ever being normalized.
//!
//! Form values are text, so a value satisfies a number or boolean schema when it reads as
//! one. Bracketed keys build objects (`a[b]`), arrays (`a[]`) and indexed arrays
//! (`a[0][b]`); a repeated key is an array. As on create routes, a field that an object with
//! declared `properties` does not list is refused unless `additionalProperties` allows it.

use std::collections::BTreeMap;

use serde_json::Value as JsonValue;

use super::{
    normalize::{RestRefusal, parse_query},
    spec::{RestCatalog, SchemaObject},
};

/// How deep a schema or a bracketed key is followed.
const MAX_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Node {
    Text(String),
    List(Vec<Node>),
    Map(BTreeMap<String, Node>),
}

impl Node {
    fn kind(&self) -> &'static str {
        match self {
            Self::Text(_) => "string",
            Self::List(_) => "array",
            Self::Map(_) => "object",
        }
    }
}

pub(super) fn validate_form_body(
    catalog: &RestCatalog,
    schema: &SchemaObject,
    resource: &str,
    body: &[u8],
) -> Result<(), RestRefusal> {
    let raw = std::str::from_utf8(body).map_err(|error| RestRefusal::InvalidJson {
        detail: format!("form-urlencoded body is not valid UTF-8: {error}"),
    })?;
    let mut fields = BTreeMap::new();
    for (key, value) in parse_query(raw) {
        let path = split_key(&key);
        insert(&mut fields, &path, value, &key)?;
    }
    Form { catalog, resource }.check(schema, &Node::Map(fields), "", 0)
}

/// `a[b][]` as `["a", "b", ""]`. A key whose brackets do not pair is one name.
fn split_key(key: &str) -> Vec<String> {
    let whole = || vec![key.to_owned()];
    let Some(open) = key.find('[') else {
        return whole();
    };
    let mut parts = vec![key[..open].to_owned()];
    let mut rest = &key[open..];
    while let Some(inner) = rest.strip_prefix('[') {
        let Some(close) = inner.find(']') else {
            return whole();
        };
        parts.push(inner[..close].to_owned());
        rest = &inner[close + 1..];
    }
    if parts[0].is_empty() || !rest.is_empty() {
        return whole();
    }
    parts
}

fn insert(
    fields: &mut BTreeMap<String, Node>,
    path: &[String],
    value: String,
    key: &str,
) -> Result<(), RestRefusal> {
    let unsupported = || RestRefusal::UnsupportedShape {
        detail: format!("form-urlencoded key `{key}` cannot be combined with the other keys"),
    };
    let Some((head, tail)) = path.split_first() else {
        return Ok(());
    };
    if path.len() > MAX_DEPTH || (head.is_empty() && !tail.is_empty()) {
        return Err(unsupported());
    }
    match tail {
        [] => match fields.get_mut(head) {
            None => {
                fields.insert(head.clone(), Node::Text(value));
            }
            Some(Node::List(items)) => items.push(Node::Text(value)),
            Some(existing @ Node::Text(_)) => {
                let first = existing.clone();
                *existing = Node::List(vec![first, Node::Text(value)]);
            }
            Some(Node::Map(_)) => return Err(unsupported()),
        },
        [last] if last.is_empty() => match fields
            .entry(head.clone())
            .or_insert_with(|| Node::List(Vec::new()))
        {
            Node::List(items) => items.push(Node::Text(value)),
            _ => return Err(unsupported()),
        },
        _ => match fields
            .entry(head.clone())
            .or_insert_with(|| Node::Map(BTreeMap::new()))
        {
            Node::Map(child) => insert(child, tail, value, key)?,
            _ => return Err(unsupported()),
        },
    }
    Ok(())
}

struct Form<'a> {
    catalog: &'a RestCatalog,
    resource: &'a str,
}

impl Form<'_> {
    fn check(
        &self,
        schema: &SchemaObject,
        node: &Node,
        path: &str,
        depth: usize,
    ) -> Result<(), RestRefusal> {
        if depth > MAX_DEPTH {
            return Err(RestRefusal::UnsupportedShape {
                detail: format!("form schema at `{path}` nests too deeply"),
            });
        }
        let schema = self.resolve(schema, path)?;
        if schema.nullable && matches!(node, Node::Text(text) if text.is_empty()) {
            return Ok(());
        }

        if !schema.all_of.is_empty() {
            // Properties are spread over the parts, so judge unknown fields on their union.
            if matches!(node, Node::Map(_)) {
                let merged = self.merge(schema, path, depth)?;
                return self.check_typed(&merged, node, path, depth);
            }
            for part in &schema.all_of {
                self.check(part, node, path, depth + 1)?;
            }
        }

        let variants = if schema.any_of.is_empty() {
            &schema.one_of
        } else {
            &schema.any_of
        };
        if !variants.is_empty() {
            let mut closest = None;
            for variant in variants {
                match self.check(variant, node, path, depth + 1) {
                    Ok(()) => return Ok(()),
                    // The refusal from a variant of the value's own shape says most.
                    Err(refusal) => {
                        let same_shape = self.accepts_shape(variant, node);
                        if closest.as_ref().is_none_or(|(_, same)| !same && same_shape) {
                            closest = Some((refusal, same_shape));
                        }
                    }
                }
            }
            return match closest {
                Some((refusal, true)) => Err(refusal),
                _ => Err(mismatch(path, "a declared schema variant", node.kind())),
            };
        }

        self.check_typed(schema, node, path, depth)
    }

    fn check_typed(
        &self,
        schema: &SchemaObject,
        node: &Node,
        path: &str,
        depth: usize,
    ) -> Result<(), RestRefusal> {
        if !schema.enum_values.is_empty()
            && let Node::Text(text) = node
            && !schema.enum_values.iter().any(|allowed| match allowed {
                JsonValue::String(allowed) => allowed == text,
                JsonValue::Null => text.is_empty(),
                // A number or boolean in the enum, read from the form's text.
                other => {
                    serde_json::from_str::<JsonValue>(text).is_ok_and(|written| written == *other)
                }
            })
        {
            return Err(mismatch(path, "a value in the declared enum", "another"));
        }

        let types = declared_types(schema);
        if types.is_empty() {
            return match node {
                Node::Map(fields) if is_object_like(schema) => {
                    self.check_object(schema, fields, path, depth)
                }
                _ => Ok(()),
            };
        }
        let mut first = None;
        for kind in &types {
            match self.check_kind(schema, kind, node, path, depth) {
                Ok(()) => return Ok(()),
                Err(refusal) => {
                    first.get_or_insert(refusal);
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    fn check_kind(
        &self,
        schema: &SchemaObject,
        kind: &str,
        node: &Node,
        path: &str,
        depth: usize,
    ) -> Result<(), RestRefusal> {
        let ok = match (kind, node) {
            ("object", Node::Map(fields)) => {
                return self.check_object(schema, fields, path, depth);
            }
            ("array", Node::List(items)) => {
                return self.check_items(schema, items.iter(), path, depth);
            }
            // `a[0][b]=...`: an array written with indexes.
            ("array", Node::Map(fields))
                if fields
                    .keys()
                    .all(|key| key.bytes().all(|byte| byte.is_ascii_digit())) =>
            {
                return self.check_items(schema, fields.values(), path, depth);
            }
            // A key sent once may be an array of one.
            ("array", Node::Text(_)) => {
                return self.check_items(schema, std::iter::once(node), path, depth);
            }
            ("string", Node::Text(_)) => true,
            ("integer", Node::Text(text)) => {
                text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok()
            }
            ("number", Node::Text(text)) => text.parse::<f64>().is_ok_and(f64::is_finite),
            ("boolean", Node::Text(text)) => {
                text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false")
            }
            ("null", Node::Text(text)) => text.is_empty(),
            _ => false,
        };
        if ok {
            Ok(())
        } else {
            Err(mismatch(path, kind, node.kind()))
        }
    }

    fn check_items<'n>(
        &self,
        schema: &SchemaObject,
        items: impl Iterator<Item = &'n Node>,
        path: &str,
        depth: usize,
    ) -> Result<(), RestRefusal> {
        let Some(item_schema) = schema.items.as_deref() else {
            return Ok(());
        };
        for (index, item) in items.enumerate() {
            self.check(
                item_schema,
                item,
                &join(path, &index.to_string()),
                depth + 1,
            )?;
        }
        Ok(())
    }

    fn check_object(
        &self,
        schema: &SchemaObject,
        fields: &BTreeMap<String, Node>,
        path: &str,
        depth: usize,
    ) -> Result<(), RestRefusal> {
        let closed = match &schema.additional_properties {
            Some(JsonValue::Bool(allowed)) => !allowed,
            Some(_) => false,
            None => !schema.properties.is_empty(),
        };
        let additional = schema
            .additional_properties
            .as_ref()
            .filter(|value| value.is_object())
            .map(|value| serde_json::from_value::<SchemaObject>(value.clone()))
            .transpose()
            .map_err(|error| RestRefusal::UnsupportedShape {
                detail: format!("additionalProperties at `{path}` cannot be read: {error}"),
            })?;
        for (name, node) in fields {
            let field = join(path, name);
            match schema.properties.get(name).or(additional.as_ref()) {
                Some(property) => self.check(property, node, &field, depth + 1)?,
                None if closed => {
                    return Err(RestRefusal::UnknownField {
                        field,
                        resource: self.resource.to_owned(),
                    });
                }
                None => {}
            }
        }
        match schema
            .required
            .iter()
            .find(|required| !fields.contains_key(*required))
        {
            Some(missing) => Err(RestRefusal::MissingRequiredField {
                field: join(path, missing),
                resource: self.resource.to_owned(),
            }),
            None => Ok(()),
        }
    }

    fn resolve<'s>(
        &'s self,
        schema: &'s SchemaObject,
        path: &str,
    ) -> Result<&'s SchemaObject, RestRefusal> {
        let mut schema = schema;
        for _ in 0..MAX_DEPTH {
            let Some(reference) = &schema.reference else {
                return Ok(schema);
            };
            schema = reference
                .strip_prefix("#/components/schemas/")
                .and_then(|name| self.catalog.component_schemas.get(name))
                .ok_or_else(|| RestRefusal::UnsupportedShape {
                    detail: format!(
                        "form schema reference `{reference}` at `{path}` cannot be resolved"
                    ),
                })?;
        }
        Err(RestRefusal::UnsupportedShape {
            detail: format!("form schema references at `{path}` do not end"),
        })
    }

    /// One object schema holding the properties and required names of an `allOf`.
    fn merge(
        &self,
        schema: &SchemaObject,
        path: &str,
        depth: usize,
    ) -> Result<SchemaObject, RestRefusal> {
        let mut merged = schema.clone();
        merged.all_of.clear();
        for part in &schema.all_of {
            let part = self.resolve(part, path)?;
            let part = if part.all_of.is_empty() || depth >= MAX_DEPTH {
                part.clone()
            } else {
                self.merge(part, path, depth + 1)?
            };
            merged.properties.extend(part.properties);
            merged.required.extend(part.required);
            if merged.additional_properties.is_none() {
                merged.additional_properties = part.additional_properties;
            }
        }
        Ok(merged)
    }

    /// Whether the variant is written for values of this shape.
    fn accepts_shape(&self, variant: &SchemaObject, node: &Node) -> bool {
        let Ok(variant) = self.resolve(variant, "") else {
            return false;
        };
        let types = declared_types(variant);
        match node {
            Node::Map(_) => {
                types.iter().any(|kind| kind == "object" || kind == "array")
                    || is_object_like(variant)
                    || !variant.all_of.is_empty()
            }
            Node::List(_) => types.iter().any(|kind| kind == "array"),
            Node::Text(_) => !types.iter().any(|kind| kind == "object"),
        }
    }
}

fn is_object_like(schema: &SchemaObject) -> bool {
    !schema.properties.is_empty() || !schema.required.is_empty()
}

fn declared_types(schema: &SchemaObject) -> Vec<String> {
    match &schema.schema_type {
        Some(JsonValue::String(kind)) => vec![kind.clone()],
        Some(JsonValue::Array(kinds)) => kinds
            .iter()
            .filter_map(|kind| kind.as_str().map(str::to_owned))
            .collect(),
        _ => Vec::new(),
    }
}

fn join(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_owned()
    } else {
        format!("{path}.{name}")
    }
}

fn mismatch(path: &str, expected: &str, received: &str) -> RestRefusal {
    RestRefusal::TypeMismatch {
        field: path.to_owned(),
        expected: expected.to_owned(),
        received: received.to_owned(),
    }
}
