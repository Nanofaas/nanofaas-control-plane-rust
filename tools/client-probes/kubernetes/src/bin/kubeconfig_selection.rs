use kube::{
    Config,
    config::{KubeConfigOptions, Kubeconfig, KubeconfigError},
};
use serde_json::json;

fn document(label: &str, current: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c-{label}\n  cluster:\n    server: http://127.0.0.1:1/\nusers:\n- name: u-{label}\n  user:\n    token: synthetic-{label}\ncontexts:\n- name: ctx-{label}\n  context:\n    cluster: c-{label}\n    user: u-{label}\n    namespace: ns-{label}\ncurrent-context: {current}\n"
    )
}

async fn inspect(documents: Vec<String>) -> Result<Config, KubeconfigError> {
    let mut merged = Kubeconfig::default();
    for document in documents {
        merged = merged.merge(Kubeconfig::from_yaml(&document)?)?;
    }
    Config::from_custom_kubeconfig(merged, &KubeConfigOptions::default()).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cases = [
        ("valid-kubeconfig", vec![document("a", "ctx-a")], "ns-a"),
        (
            "no-context",
            vec!["apiVersion: v1\nkind: Config\n".into()],
            "CurrentContextNotSet",
        ),
        (
            "two-valid-files",
            vec![document("a", "ctx-a"), document("b", "ctx-b")],
            "ns-a",
        ),
        (
            "first-current-context-missing",
            vec![document("a", "absent"), document("b", "ctx-b")],
            "LoadContext",
        ),
        (
            "empty-then-valid",
            vec![String::new(), document("b", "ctx-b")],
            "ns-b",
        ),
        (
            "malformed-then-valid",
            vec!["contexts: [invalid yaml".into(), document("b", "ctx-b")],
            "Parse",
        ),
    ];
    for (name, documents, expected) in cases {
        let output = match inspect(documents).await {
            Ok(config) => {
                assert_eq!(config.default_namespace, expected, "{name}");
                json!({"case": name, "namespace": config.default_namespace, "error": null})
            }
            Err(error) => {
                let kind = match error {
                    KubeconfigError::CurrentContextNotSet => "CurrentContextNotSet",
                    KubeconfigError::LoadContext(_) => "LoadContext",
                    KubeconfigError::Parse(_) => "Parse",
                    other => panic!("unexpected fixture error: {other}"),
                };
                assert_eq!(kind, expected, "{name}");
                json!({"case": name, "namespace": null, "error": kind})
            }
        };
        println!("{output}");
    }
}
