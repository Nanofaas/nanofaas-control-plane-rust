//! Build-only OpenAPI composition shared by `build.rs` and contract tests.
//!
//! This follows the pinned Gradle plugin v0.1.3 `OpenApiComposer` semantics:
//!
//! 1. Module ids are applied in lexicographic order, independent of input order.
//! 2. A fragment may only contain the roots `paths`, `components` and
//!    `x-nanofaas-overlays`.
//! 3. Path items merge per method: different methods on the same path are
//!    allowed, an exact method duplicate is rejected.
//! 4. Component categories and names merge independently; a duplicate
//!    `category/name` is rejected.
//! 5. Operation ids must be unique across all indexed HTTP methods.
//! 6. Overlays target an existing `operationId` and apply JSON-merge-patch-like
//!    writes: maps recurse, null removes, every other leaf replaces. Repeating
//!    the same leaf value is allowed; disagreeing values are rejected.
//!
//! Conflict detection is deliberately per leaf JSON pointer, not subtree-aware,
//! matching the original source. This is not a general JSON merge-patch
//! implementation or a full OpenAPI validator.

use serde_json::{Map, Value};
use std::collections::BTreeMap;

const ALLOWED_FRAGMENT_KEYS: [&str; 3] = ["paths", "components", "x-nanofaas-overlays"];
const HTTP_METHODS: [&str; 8] = [
    "get", "put", "post", "delete", "options", "head", "patch", "trace",
];

/// Compose a core document with module fragments identified by module id.
pub fn compose(core: &Value, fragments: &[(String, Value)]) -> Result<Value, String> {
    let mut document = core
        .as_object()
        .cloned()
        .ok_or_else(|| "core OpenAPI document is not an object".to_string())?;
    ensure_object_entry(&mut document, "paths")?;
    ensure_object_entry(&mut document, "components")?;

    let mut modules: Vec<&(String, Value)> = fragments.iter().collect();
    modules.sort_by(|left, right| left.0.cmp(&right.0));

    for (module_id, fragment) in &modules {
        let fragment_object = fragment
            .as_object()
            .ok_or_else(|| format!("module '{module_id}' fragment is not an object"))?;
        for key in fragment_object.keys() {
            if !ALLOWED_FRAGMENT_KEYS.contains(&key.as_str()) {
                return Err(format!(
                    "module '{module_id}' fragment has forbidden top-level key '{key}'"
                ));
            }
        }
        {
            let paths = document
                .get_mut("paths")
                .and_then(Value::as_object_mut)
                .expect("paths was ensured as an object");
            merge_paths(paths, fragment_object.get("paths"), module_id)?;
        }
        {
            let components = document
                .get_mut("components")
                .and_then(Value::as_object_mut)
                .expect("components was ensured as an object");
            merge_components(components, fragment_object.get("components"), module_id)?;
        }
    }

    let operations = index_operations(&document)?;
    let mut writes = BTreeMap::new();
    for (module_id, fragment) in &modules {
        let fragment_object = fragment
            .as_object()
            .expect("fragment objects were validated in the merge pass");
        let overlays = match fragment_object.get("x-nanofaas-overlays") {
            None | Some(Value::Null) => continue,
            Some(Value::Array(overlays)) => overlays,
            Some(_) => {
                return Err(format!(
                    "module '{module_id}' x-nanofaas-overlays is not a list"
                ));
            }
        };
        for entry in overlays {
            let overlay = entry.as_object().ok_or_else(|| {
                format!(
                    "module '{module_id}' has an x-nanofaas-overlays entry that is not an object"
                )
            })?;
            let operation_id = match overlay.get("operationId") {
                Some(Value::String(id)) => id,
                _ => return Err(missing_overlay_entry(module_id)),
            };
            let patch = match overlay.get("patch") {
                Some(patch) if !patch.is_null() => patch,
                _ => return Err(missing_overlay_entry(module_id)),
            };
            let (path, method) = operations.get(operation_id).ok_or_else(|| {
                format!("module '{module_id}' overlay targets unknown operationId '{operation_id}'")
            })?;
            let operation = document
                .get_mut("paths")
                .and_then(Value::as_object_mut)
                .and_then(|paths| paths.get_mut(path))
                .and_then(Value::as_object_mut)
                .and_then(|item| item.get_mut(method))
                .and_then(Value::as_object_mut)
                .ok_or_else(|| format!("operation '{operation_id}' is no longer an object"))?;
            apply_patch(operation, patch, operation_id, "", module_id, &mut writes)?;
        }
    }

    Ok(Value::Object(document))
}

fn missing_overlay_entry(module_id: &str) -> String {
    format!(
        "module '{module_id}' has an x-nanofaas-overlays entry missing 'operationId' or 'patch'"
    )
}

/// Java's `computeIfAbsent` treats an absent *or null* entry as missing.
fn ensure_object_entry(document: &mut Map<String, Value>, key: &str) -> Result<(), String> {
    let entry = document
        .entry(key.to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    if entry.is_null() {
        *entry = Value::Object(Map::new());
    }
    if !entry.is_object() {
        return Err(format!("core OpenAPI document '{key}' is not an object"));
    }
    Ok(())
}

fn merge_paths(
    target: &mut Map<String, Value>,
    incoming: Option<&Value>,
    module_id: &str,
) -> Result<(), String> {
    let incoming = match incoming {
        None | Some(Value::Null) => return Ok(()),
        Some(value) => value
            .as_object()
            .ok_or_else(|| format!("module '{module_id}' paths is not an object"))?,
    };

    for (path, item) in incoming {
        let methods = match item {
            Value::Null => None,
            Value::Object(methods) => Some(methods),
            _ => {
                return Err(format!(
                    "module '{module_id}' path '{path}' is not an object"
                ));
            }
        };
        let target_item = target
            .entry(path.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if target_item.is_null() {
            *target_item = Value::Object(Map::new());
        }
        let target_methods = target_item
            .as_object_mut()
            .ok_or_else(|| format!("OpenAPI path '{path}' is not an object"))?;
        let Some(methods) = methods else {
            continue;
        };
        for (method, operation) in methods {
            if target_methods.contains_key(method) {
                return Err(format!(
                    "module '{module_id}' duplicates path '{method} {path}'"
                ));
            }
            target_methods.insert(method.clone(), operation.clone());
        }
    }
    Ok(())
}

fn merge_components(
    target: &mut Map<String, Value>,
    incoming: Option<&Value>,
    module_id: &str,
) -> Result<(), String> {
    let incoming = match incoming {
        None | Some(Value::Null) => return Ok(()),
        Some(value) => value
            .as_object()
            .ok_or_else(|| format!("module '{module_id}' components is not an object"))?,
    };

    for (category, names) in incoming {
        let names = match names {
            Value::Null => None,
            Value::Object(names) => Some(names),
            _ => {
                return Err(format!(
                    "module '{module_id}' component category '{category}' is not an object"
                ));
            }
        };
        let target_names = target
            .entry(category.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if target_names.is_null() {
            *target_names = Value::Object(Map::new());
        }
        let target_names = target_names
            .as_object_mut()
            .ok_or_else(|| format!("OpenAPI component category '{category}' is not an object"))?;
        let Some(names) = names else {
            continue;
        };
        for (name, component) in names {
            if target_names.contains_key(name) {
                return Err(format!(
                    "module '{module_id}' duplicates component '{category}/{name}'"
                ));
            }
            target_names.insert(name.clone(), component.clone());
        }
    }
    Ok(())
}

/// Index HTTP operations by `operationId`, rejecting duplicate ids.
///
/// The returned locations avoid holding mutable references into the document
/// while overlays are applied. Path-item fields such as `parameters` are not
/// operations; null path items and null operations are treated like Java's
/// `asMap(null)` empty maps.
fn index_operations(
    document: &Map<String, Value>,
) -> Result<BTreeMap<String, (String, String)>, String> {
    let paths = document
        .get("paths")
        .and_then(Value::as_object)
        .ok_or_else(|| "core OpenAPI document has no paths object".to_string())?;
    let mut index = BTreeMap::new();
    for (path, item) in paths {
        let item = match item {
            Value::Null => continue,
            Value::Object(item) => item,
            _ => return Err(format!("OpenAPI path '{path}' is not an object")),
        };
        for (method, operation) in item {
            if !HTTP_METHODS.contains(&method.as_str()) {
                continue;
            }
            let operation = match operation {
                Value::Null => continue,
                Value::Object(operation) => operation,
                _ => {
                    return Err(format!(
                        "OpenAPI operation '{method} {path}' is not an object"
                    ));
                }
            };
            if let Some(Value::String(operation_id)) = operation.get("operationId")
                && index
                    .insert(operation_id.clone(), (path.clone(), method.clone()))
                    .is_some()
            {
                return Err(format!("duplicate operationId '{operation_id}'"));
            }
        }
    }
    Ok(index)
}

fn apply_patch(
    target: &mut Map<String, Value>,
    patch: &Value,
    operation_id: &str,
    pointer: &str,
    module_id: &str,
    writes: &mut BTreeMap<String, (String, Value)>,
) -> Result<(), String> {
    let patch_object = patch.as_object().ok_or_else(|| {
        format!(
            "module '{module_id}' overlay patch for operation '{operation_id}' is not an object"
        )
    })?;

    for (key, value) in patch_object {
        let child_pointer = if pointer.is_empty() {
            key.clone()
        } else {
            format!("{pointer}/{key}")
        };
        if value.is_object() {
            let child = target
                .entry(key.clone())
                .or_insert_with(|| Value::Object(Map::new()));
            if child.is_null() {
                *child = Value::Object(Map::new());
            }
            let child = child.as_object_mut().ok_or_else(|| {
                format!(
                    "module '{module_id}' overlay for operation '{operation_id}' at '{child_pointer}' targets a non-object"
                )
            })?;
            apply_patch(
                child,
                value,
                operation_id,
                &child_pointer,
                module_id,
                writes,
            )?;
        } else {
            record_write(operation_id, &child_pointer, module_id, value, writes)?;
            if value.is_null() {
                target.remove(key);
            } else {
                target.insert(key.clone(), value.clone());
            }
        }
    }
    Ok(())
}

fn record_write(
    operation_id: &str,
    pointer: &str,
    module_id: &str,
    value: &Value,
    writes: &mut BTreeMap<String, (String, Value)>,
) -> Result<(), String> {
    let write_key = format!("{operation_id}#{pointer}");
    if let Some((existing_module, existing_value)) = writes.get(&write_key) {
        if existing_value != value {
            return Err(format!(
                "conflicting overlay for operation '{operation_id}' at '{pointer}': module '{existing_module}' and module '{module_id}' disagree"
            ));
        }
    } else {
        writes.insert(write_key, (module_id.to_string(), value.clone()));
    }
    Ok(())
}
