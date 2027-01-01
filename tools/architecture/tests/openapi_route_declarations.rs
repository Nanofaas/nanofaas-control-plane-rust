//! Check source-visible Axum registrations against the union of OpenAPI fragments.
//! Per-profile and HTTP tests in the control plane cover composition and activation.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use serde_json::Value;
use syn::{
    Expr, ExprMethodCall, Item, ItemMod, Lit, Meta,
    visit::{self, Visit},
};

const VERBS: &[&str] = &[
    "get", "put", "post", "delete", "patch", "options", "head", "trace",
];

fn literal_path(expression: &Expr) -> Option<String> {
    let Expr::Lit(expression) = expression else {
        return None;
    };
    match &expression.lit {
        Lit::Str(value) => Some(value.value()),
        _ => None,
    }
}

fn method_chain(expression: &Expr, methods: &mut Vec<String>) {
    match expression {
        Expr::Call(call) => {
            if let Expr::Path(path) = call.func.as_ref()
                && let Some(segment) = path.path.segments.last()
                && VERBS.contains(&segment.ident.to_string().as_str())
            {
                methods.push(segment.ident.to_string());
            }
        }
        Expr::MethodCall(call) => {
            if VERBS.contains(&call.method.to_string().as_str()) {
                methods.push(call.method.to_string());
            }
            method_chain(&call.receiver, methods);
        }
        _ => {}
    }
}

fn path_shape(path: &str) -> String {
    let mut shape = String::new();
    let mut rest = path;
    while let Some((prefix, placeholder)) = rest.split_once('{') {
        let Some((_, suffix)) = placeholder.split_once('}') else {
            break;
        };
        shape.push_str(prefix);
        shape.push_str("{}");
        rest = suffix;
    }
    shape.push_str(rest);
    shape
}

fn documented(fragments: &[Value], method: &str, path: &str) -> bool {
    let expected_shape = path_shape(path);
    fragments.iter().any(|fragment| {
        fragment["paths"].as_object().is_some_and(|paths| {
            paths
                .iter()
                .any(|(path, item)| path_shape(path) == expected_shape && item[method].is_object())
        })
    })
}

struct Routes<'a> {
    file: &'a str,
    constants: BTreeMap<String, String>,
    fragments: &'a [Value],
    findings: Vec<String>,
    checked: usize,
}

impl<'ast> Visit<'ast> for Routes<'_> {
    fn visit_item_mod(&mut self, module: &'ast ItemMod) {
        let test_module = module.attrs.iter().any(|attribute| {
            attribute.path().is_ident("cfg")
                && attribute
                    .parse_args::<Meta>()
                    .is_ok_and(|meta| meta.path().is_ident("test"))
        });
        if !test_module {
            visit::visit_item_mod(self, module);
        }
    }

    fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
        if call.method == "route" && call.args.len() == 2 {
            let path_arg = &call.args[0];
            let line = call.method.span().start().line;
            let path = literal_path(path_arg).or_else(|| {
                let Expr::Path(path) = path_arg else {
                    return None;
                };
                let constant = path.path.get_ident()?.to_string();
                self.constants.get(&constant).cloned()
            });
            let mut methods = Vec::new();
            method_chain(&call.args[1], &mut methods);
            match path {
                Some(path) if path.starts_with('/') && methods.is_empty() => {
                    self.findings.push(format!(
                        "{}:{line} cannot extract HTTP methods for {path}",
                        self.file
                    ));
                }
                Some(path) => {
                    for method in methods {
                        self.check(line, &method, &path);
                    }
                }
                None if !methods.is_empty() => self.findings.push(format!(
                    "{}:{line} cannot resolve route path to a local string literal",
                    self.file
                )),
                None => {}
            }
        }
        visit::visit_expr_method_call(self, call);
    }
}

impl Routes<'_> {
    fn check(&mut self, line: usize, method: &str, path: &str) {
        if path.starts_with("/v1/internal/")
            || (self.file == "api.rs" && method == "get" && path == "/openapi.yaml")
            || (self.file == "management.rs" && path.starts_with("/actuator/"))
        {
            return;
        }
        // Axum registers a shared POST handler for the two action suffixes.
        if self.file == "api.rs" && method == "post" && path == "/v1/functions/{name}" {
            self.check(line, method, "/v1/functions/{name}:invoke");
            self.check(line, method, "/v1/functions/{name}:enqueue");
            return;
        }
        self.checked += 1;
        if !documented(self.fragments, method, path) {
            self.findings.push(format!(
                "{}:{line} missing OpenAPI operation {method} {path}",
                self.file
            ));
        }
    }
}

fn inspect<'a>(file: &'a str, source: &str, fragments: &'a [Value]) -> Routes<'a> {
    let syntax = syn::parse_file(source).unwrap_or_else(|error| panic!("{file}: {error}"));
    let constants = syntax
        .items
        .iter()
        .filter_map(|item| match item {
            Item::Const(item) => Some((item.ident.to_string(), literal_path(&item.expr)?)),
            _ => None,
        })
        .collect();
    let mut routes = Routes {
        file,
        constants,
        fragments,
        findings: Vec::new(),
        checked: 0,
    };
    routes.visit_file(&syntax);
    routes
}

fn rust_sources(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            let path = entry.path();
            if kind.is_dir() {
                pending.push(path);
            } else if kind.is_file() && path.extension().is_some_and(|extension| extension == "rs")
            {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn scan_sources(source: &Path, fragments: &[Value]) -> (usize, Vec<String>) {
    let mut findings = Vec::new();
    let mut checked = 0;
    for path in rust_sources(source) {
        let file = path
            .strip_prefix(source)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let content = fs::read_to_string(&path).unwrap();
        let result = inspect(&file, &content, fragments);
        if result.checked > 0
            && !path
                .parent()
                .is_some_and(|p| p.ends_with("platform/control-plane/core/http/src"))
            && !path.ends_with("platform/control-plane/core/http/api/mod.rs")
            && !path.ends_with("platform/modules/managed-deployment/src/http.rs")
        {
            findings.push(format!("{file}: declare routes through the HTTP module"));
        }
        checked += result.checked;
        findings.extend(result.findings);
    }
    (checked, findings)
}

#[test]
fn declared_axum_operations_have_openapi_entries() {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../platform/control-plane/app/src");
    let platform = source.join("../../../modules");
    let fragments: Vec<Value> = fs::read_dir(source.join("adapters"))
        .unwrap()
        .chain(fs::read_dir(&platform).unwrap())
        .map(|entry| entry.unwrap().path().join("openapi"))
        .filter(|path| path.is_dir())
        .chain([source.join("../../core/http/api/openapi")])
        .flat_map(|dir| fs::read_dir(dir).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .map(|path| serde_json::from_slice(&fs::read(path).unwrap()).unwrap())
        .collect();
    assert!(!fragments.is_empty(), "no OpenAPI fragments found");
    let (mut checked, mut findings) = scan_sources(&source, &fragments);

    let root = source.join("../../../..").canonicalize().unwrap();
    let mut bindings = 0;
    for group in [
        "platform/modules",
        "platform/control-plane/core",
        "platform/libs",
        "clients",
    ] {
        for entry in fs::read_dir(root.join(group)).unwrap() {
            let package = entry.unwrap().path();
            if !package.is_dir() {
                continue;
            }
            for section in ["src", "api"] {
                let directory = package.join(section);
                if !directory.is_dir() {
                    continue;
                }
                let (count, errors) = scan_sources(&directory, &fragments);
                checked += count;
                if directory.ends_with("core/http/api") {
                    bindings = count;
                }
                findings.extend(
                    errors
                        .into_iter()
                        .map(|message| format!("{}: {message}", directory.display())),
                );
            }
        }
    }
    assert!(checked > bindings, "no core operations were discovered");
    assert!(bindings > 0, "no HTTP bindings were checked");
    findings.sort();
    assert!(findings.is_empty(), "{}", findings.join("\n"));
}

#[test]
fn nested_production_routes_are_scanned() {
    let root = std::env::temp_dir().join(format!("openapi-route-scan-{}", std::process::id()));
    let nested = root.join("modules/example");
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(&nested).unwrap();
    fs::write(
        nested.join("routes.rs"),
        "fn routes(router: Router) { router.route(\"/v1/nested-undocumented\", get(read)); }",
    )
    .unwrap();
    let (_, mut findings) = scan_sources(&root, &[]);
    findings.sort();
    assert_eq!(
        findings,
        [
            "modules/example/routes.rs: declare routes through the HTTP module",
            "modules/example/routes.rs:1 missing OpenAPI operation get /v1/nested-undocumented"
        ]
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn new_verbs_and_paths_are_detected_and_unknown_paths_are_reported() {
    let source = r#"
        const KNOWN: &str = "/v1/known/{internal_name}";
        fn routes(router: Router, dynamic: &str) {
            router.route(KNOWN, get(read).patch(change).layer(limit))
                .route("/v1/new", axum::routing::post(create))
                .route(dynamic, get(read))
                .route("/v1/hidden-method", routes_from_helper());
        }
        #[cfg(test)]
        mod tests {
            fn fixture(router: Router) {
                router.route("/fixture", get(read));
            }
        }
    "#;
    let fragments = [serde_json::json!({"paths": {"/v1/known/{publicName}": {"get": {}}}})];
    let mut result = inspect("fixture.rs", source, &fragments);
    result.findings.sort();
    assert_eq!(result.checked, 3);
    assert_eq!(
        result.findings,
        [
            "fixture.rs:4 missing OpenAPI operation patch /v1/known/{internal_name}",
            "fixture.rs:5 missing OpenAPI operation post /v1/new",
            "fixture.rs:6 cannot resolve route path to a local string literal",
            "fixture.rs:7 cannot extract HTTP methods for /v1/hidden-method",
        ]
    );
}
