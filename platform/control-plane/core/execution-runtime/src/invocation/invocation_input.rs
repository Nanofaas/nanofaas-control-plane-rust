//! Binding and bounded shape validation of invocation inputs.

use std::cell::Cell;
use std::collections::BTreeMap;

use serde::Deserializer;
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use serde_json::value::RawValue;

use crate::config::Config;

/// One parsed `:invoke`/`:enqueue` body.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct IngressInvocation<'a> {
    #[serde(borrow)]
    pub input: Option<&'a RawValue>,
    pub metadata: Option<BTreeMap<String, Value>>,
    pub headers: Option<BTreeMap<String, Value>>,
}

/// The two Java `Map<String,String>` bindings carried by an invocation.
pub type StringMaps = (
    Option<BTreeMap<String, String>>,
    Option<BTreeMap<String, String>>,
);

/// A metadata/headers map held something other than a JSON string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapBindingError;

impl<'a> IngressInvocation<'a> {
    /// Converts the optional metadata/headers maps to the Java `Map<String,String>`
    /// shape. A non-object or non-string value is a binding failure.
    pub fn string_maps(&self) -> Result<StringMaps, MapBindingError> {
        Ok((
            string_map(self.metadata.as_ref())?,
            string_map(self.headers.as_ref())?,
        ))
    }
}

fn string_map(
    map: Option<&BTreeMap<String, Value>>,
) -> Result<Option<BTreeMap<String, String>>, MapBindingError> {
    let Some(map) = map else {
        return Ok(None);
    };
    let mut converted = BTreeMap::new();
    for (key, value) in map {
        let Some(value) = value.as_str() else {
            return Err(MapBindingError);
        };
        converted.insert(key.clone(), value.to_string());
    }
    Ok(Some(converted))
}

/// Validates the retained-input shape and returns the accounted bytes.
///
/// Mirrors `RetainedInputEstimator`: depth, container width, visited nodes and
/// then the byte ceiling, in that order. Structured JSON is retained as text,
/// so its price is the raw lexeme length plus the Java holder overhead.
pub fn validate_input(raw: &RawValue, config: &Config) -> Result<usize, &'static str> {
    let scan = ShapeScan {
        max_depth: config.retained_input_max_depth,
        depth_exceeded: Cell::new(false),
        malformed: Cell::new(false),
    };
    let shape = shape_of(raw.get(), 0, &scan);
    if scan.depth_exceeded.get() {
        return Err("depth_limit");
    }
    if scan.malformed.get() {
        return Err("unsupported_representation");
    }
    if shape.depth > config.retained_input_max_depth {
        return Err("depth_limit");
    }
    if shape.width > config.retained_input_max_entries {
        return Err("container_width_limit");
    }
    if shape.nodes > config.retained_input_max_nodes {
        return Err("node_limit");
    }
    let bytes = 64usize.saturating_add(raw.get().len());
    if bytes > config.retained_input_max_bytes {
        return Err("byte_limit");
    }
    Ok(bytes)
}

/// Java `RawJsonReader` counts every token: container start and end markers,
/// object keys, and scalar values. `width` is the widest container measured the
/// same way: its start marker plus its direct child tokens.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Shape {
    nodes: usize,
    depth: usize,
    width: usize,
}

/// Per-document scan state. Depth is reported through a flag so a too-deep
/// subtree can stop being descended without aborting the serde parse of its
/// still-bounded parent (which must consume its remaining entries).
struct ShapeScan {
    max_depth: usize,
    depth_exceeded: Cell<bool>,
    malformed: Cell<bool>,
}

/// Deserializes one raw JSON value (borrowed from the caller) and counts its
/// shape. The first byte decides whether it is a container: with
/// `arbitrary_precision` serde_json presents a number as a synthetic
/// `{"$serde_json::private::Number": "..."}` map, so only the raw lexeme can
/// tell that apart from a user object using that very key. Duplicate keys stay
/// visible because the map access yields every pair.
fn shape_of(text: &str, depth: usize, scan: &ShapeScan) -> Shape {
    let trimmed = text.trim_start_matches([' ', '\n', '\r', '\t']);
    match trimmed.as_bytes().first() {
        Some(b'{') | Some(b'[') => {
            if depth.saturating_add(1) > scan.max_depth {
                scan.depth_exceeded.set(true);
                return Shape::default();
            }
            ContainerSeed { depth, scan }
                .deserialize(&mut serde_json::Deserializer::from_str(trimmed))
                .unwrap_or_else(|_| {
                    scan.malformed.set(true);
                    Shape::default()
                })
        }
        Some(_) => Shape {
            nodes: 1,
            depth,
            width: 0,
        },
        None => {
            scan.malformed.set(true);
            Shape::default()
        }
    }
}

struct ContainerSeed<'a> {
    depth: usize,
    scan: &'a ShapeScan,
}

impl<'de> DeserializeSeed<'de> for ContainerSeed<'_> {
    type Value = Shape;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(ContainerVisitor {
            depth: self.depth,
            scan: self.scan,
        })
    }
}

struct ContainerVisitor<'a> {
    depth: usize,
    scan: &'a ShapeScan,
}

impl<'de> Visitor<'de> for ContainerVisitor<'_> {
    type Value = Shape;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON array or object")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Shape, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut shape = Shape {
            nodes: 2,
            depth: self.depth.saturating_add(1),
            width: 1,
        };
        let mut members: usize = 0;
        while let Some(child) = sequence.next_element::<&RawValue>()? {
            let child_shape = shape_of(child.get(), self.depth.saturating_add(1), self.scan);
            shape.nodes = shape.nodes.saturating_add(child_shape.nodes);
            shape.depth = shape.depth.max(child_shape.depth);
            shape.width = shape.width.max(child_shape.width);
            members = members.saturating_add(1);
        }
        shape.width = shape.width.max(members.saturating_add(1));
        Ok(shape)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Shape, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut shape = Shape {
            nodes: 2,
            depth: self.depth.saturating_add(1),
            width: 1,
        };
        let mut members: usize = 0;
        while map.next_key::<IgnoredAny>()?.is_some() {
            shape.nodes = shape.nodes.saturating_add(1);
            let child = map.next_value::<&RawValue>()?;
            let child_shape = shape_of(child.get(), self.depth.saturating_add(1), self.scan);
            shape.nodes = shape.nodes.saturating_add(child_shape.nodes);
            shape.depth = shape.depth.max(child_shape.depth);
            shape.width = shape.width.max(child_shape.width);
            members = members.saturating_add(1);
        }
        shape.width = shape.width.max(members.saturating_mul(2).saturating_add(1));
        Ok(shape)
    }
}
