//! Count LCOV lines under the Rust product source roots while excluding test-only items.
//! Run from the worktree that produced the reports.

use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::fs::{File, read_to_string};
use std::io::{BufRead, BufReader};
use std::ops::RangeInclusive;
use std::path::{Component, Path, PathBuf};

use serde_json::{Value, json};
use syn::visit::{self, Visit};
use syn::{Attribute, ImplItem, Item, Meta, Token, punctuated::Punctuated, spanned::Spanned};

type SourceLines = HashMap<PathBuf, BTreeMap<usize, bool>>;

fn main() -> Result<(), Box<dyn Error>> {
    let root = std::env::current_dir()?;
    let reports: Vec<_> = std::env::args_os().skip(1).collect();
    if reports.is_empty() {
        return Err("usage: coverage-scope <report.lcov>...".into());
    }
    let mut sources = SourceLines::new();
    for report in reports {
        merge_report(BufReader::new(File::open(report)?), &root, &mut sources)?;
    }
    if sources.is_empty() {
        return Err("no LCOV source records found".into());
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&summarize(&root, sources)?)?
    );
    Ok(())
}

// Rust can refer to an included module through a relative #[path] alias.
fn normalize_source(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            component => normalized.push(component),
        }
    }
    normalized
}

fn merge_report(
    reader: impl BufRead,
    root: &Path,
    sources: &mut SourceLines,
) -> Result<(), Box<dyn Error>> {
    let mut source = None;
    for line in reader.lines() {
        let line = line?;
        if let Some(path) = line.strip_prefix("SF:") {
            let path = normalize_source(&root.join(path));
            sources.entry(path.clone()).or_default();
            source = Some(path);
        } else if let Some(data) = line.strip_prefix("DA:") {
            let (line, count) = data.split_once(',').ok_or("invalid LCOV line record")?;
            let count = count.split(',').next().unwrap_or(count).parse::<u64>()?;
            let lines = sources
                .get_mut(source.as_ref().ok_or("LCOV line record has no source")?)
                .expect("a source declaration creates its line map");
            *lines.entry(line.parse()?).or_default() |= count != 0;
        } else if line == "end_of_record" {
            source = None;
        }
    }
    Ok(())
}

#[derive(Default)]
struct LineCounts {
    covered: usize,
    total: usize,
}

impl LineCounts {
    fn record(&mut self, covered: bool) {
        self.covered += usize::from(covered);
        self.total += 1;
    }

    fn summary(&self) -> Value {
        let percent = (self.total != 0).then(|| self.covered as f64 * 100.0 / self.total as f64);
        json!({"covered": self.covered, "total": self.total, "percent": percent})
    }
}

fn product_component(path: &Path) -> Option<&str> {
    if path.extension()?.to_str()? != "rs" {
        return None;
    }
    for root in [
        "clients",
        "platform/control-plane/core",
        "platform/control-plane",
        "platform/modules",
        "platform/libs",
    ] {
        if let Ok(relative) = path.strip_prefix(root) {
            return relative.components().next()?.as_os_str().to_str();
        }
    }
    path.starts_with("tools/xtask").then_some("xtask")
}

fn summarize(root: &Path, sources: SourceLines) -> Result<Value, Box<dyn Error>> {
    let mut product = LineCounts::default();
    let mut tests = LineCounts::default();
    let mut other = LineCounts::default();
    let mut components: BTreeMap<String, LineCounts> = BTreeMap::new();
    for (file, lines) in sources {
        let path = file.strip_prefix(root).unwrap_or(&file);
        if path
            .components()
            .any(|part| matches!(part.as_os_str().to_str(), Some("tests" | "benches")))
        {
            for covered in lines.into_values() {
                tests.record(covered);
            }
        } else if let Some(component) = product_component(path) {
            let component = components.entry(component.to_owned()).or_default();
            let source = read_to_string(&file)?;
            let spans = test_spans(&source).map_err(|error| {
                format!("{}: cannot parse Rust source: {error}", path.display())
            })?;
            for (line, covered) in lines {
                if spans.iter().any(|span| span.contains(&line)) {
                    tests.record(covered);
                } else {
                    product.record(covered);
                    component.record(covered);
                }
            }
        } else {
            for covered in lines.into_values() {
                other.record(covered);
            }
        }
    }
    if product.total == 0 {
        return Err("no product lines found under the current worktree".into());
    }
    let components: BTreeMap<_, _> = components
        .into_iter()
        .map(|(component, counts)| (component, counts.summary()))
        .collect();
    Ok(json!({
        "product": product.summary(),
        "components": components,
        "tests": tests.summary(),
        "other": other.summary(),
    }))
}

fn test_spans(source: &str) -> syn::Result<Vec<RangeInclusive<usize>>> {
    let mut spans = TestSpans(Vec::new());
    spans.visit_file(&syn::parse_file(source)?);
    Ok(spans.0)
}

// Evaluate with `test` disabled. Other atoms are unknown because the report
// combines several build profiles. Exclude only expressions that become false.
fn evaluate_without_tests(meta: &Meta) -> Option<bool> {
    match meta {
        Meta::Path(path) if path.is_ident("test") => Some(false),
        Meta::List(list) => {
            let terms = list
                .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                .ok()?;
            let values: Vec<_> = terms.iter().map(evaluate_without_tests).collect();
            if list.path.is_ident("all") {
                if values.contains(&Some(false)) {
                    Some(false)
                } else {
                    values
                        .iter()
                        .all(|value| *value == Some(true))
                        .then_some(true)
                }
            } else if list.path.is_ident("any") {
                if values.contains(&Some(true)) {
                    Some(true)
                } else {
                    values
                        .iter()
                        .all(|value| *value == Some(false))
                        .then_some(false)
                }
            } else if list.path.is_ident("not") && values.len() == 1 {
                values[0].map(|value| !value)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn test_only(attributes: &[Attribute]) -> bool {
    attributes.iter().any(|attr| {
        attr.path()
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "test")
            || (attr.path().is_ident("cfg")
                && attr
                    .parse_args::<Meta>()
                    .ok()
                    .as_ref()
                    .and_then(evaluate_without_tests)
                    == Some(false))
    })
}

struct TestSpans(Vec<RangeInclusive<usize>>);

impl TestSpans {
    fn record(&mut self, item: &impl Spanned, attributes: &[Attribute]) -> bool {
        if !test_only(attributes) {
            return false;
        }
        let span = item.span();
        self.0.push(span.start().line..=span.end().line);
        true
    }
}

impl<'ast> Visit<'ast> for TestSpans {
    fn visit_file(&mut self, file: &'ast syn::File) {
        if test_only(&file.attrs) {
            self.0.push(1..=usize::MAX);
        } else {
            visit::visit_file(self, file);
        }
    }

    fn visit_item(&mut self, item: &'ast Item) {
        let attributes: &[Attribute] = match item {
            Item::Const(item) => &item.attrs,
            Item::Enum(item) => &item.attrs,
            Item::ExternCrate(item) => &item.attrs,
            Item::Fn(item) => &item.attrs,
            Item::ForeignMod(item) => &item.attrs,
            Item::Impl(item) => &item.attrs,
            Item::Macro(item) => &item.attrs,
            Item::Mod(item) => &item.attrs,
            Item::Static(item) => &item.attrs,
            Item::Struct(item) => &item.attrs,
            Item::Trait(item) => &item.attrs,
            Item::TraitAlias(item) => &item.attrs,
            Item::Type(item) => &item.attrs,
            Item::Union(item) => &item.attrs,
            Item::Use(item) => &item.attrs,
            _ => &[],
        };
        if !self.record(item, attributes) {
            visit::visit_item(self, item);
        }
    }

    fn visit_impl_item(&mut self, item: &'ast ImplItem) {
        let attributes: &[Attribute] = match item {
            ImplItem::Const(item) => &item.attrs,
            ImplItem::Fn(item) => &item.attrs,
            ImplItem::Macro(item) => &item.attrs,
            ImplItem::Type(item) => &item.attrs,
            _ => &[],
        };
        if !self.record(item, attributes) {
            visit::visit_impl_item(self, item);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_removes_items_that_need_the_test_harness() {
        let source = r#"fn production() {}
#[cfg(any(test, feature = "optional"))]
fn shared() {}
#[cfg(all(test, unix))]
mod fixture {
    fn helper() {}
}
#[tokio::test]
async fn async_test() {}
impl Thing {
    #[cfg(not(not(test)))]
    fn only_in_tests() {}
}"#;
        assert_eq!(test_spans(source).unwrap(), [4..=7, 8..=9, 11..=12]);
        assert!(test_spans("fn incomplete(").is_err());
    }

    #[test]
    fn merged_input_counts_each_line_once() {
        let root = Path::new("/repo");
        let mut sources = SourceLines::new();
        merge_report(
            "SF:crates/demo/src/lib.rs\nDA:1,0\nDA:2,3\nend_of_record\n".as_bytes(),
            root,
            &mut sources,
        )
        .unwrap();
        merge_report(
            "SF:/repo/crates/example/../demo/src/lib.rs\nDA:1,7\nDA:2,0\nend_of_record\n"
                .as_bytes(),
            root,
            &mut sources,
        )
        .unwrap();
        assert_eq!(
            sources[&root.join("crates/demo/src/lib.rs")],
            BTreeMap::from([(1, true), (2, true)])
        );
        assert!(merge_report("DA:1,1\n".as_bytes(), root, &mut sources).is_err());
    }
}
