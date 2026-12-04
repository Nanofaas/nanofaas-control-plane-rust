use hyper::{Request, header::AUTHORIZATION};
use kube::Config;
use kube::client::{Body, ConfigExt};
use tower::{Layer, ServiceExt, service_fn};

type Error = Box<dyn std::error::Error + Send + Sync>;

fn exec_config(count: &std::path::Path, status: serde_json::Value) -> Result<Config, Error> {
    let response = serde_json::json!({
        "apiVersion": "client.authentication.k8s.io/v1beta1",
        "kind": "ExecCredential", "status": status
    });
    let mut config = Config::new("http://127.0.0.1:1".parse()?);
    config.auth_info = serde_json::from_value(serde_json::json!({"exec": {
        "apiVersion": "client.authentication.k8s.io/v1beta1",
        "command": "/bin/sh",
        "args": ["-c", "printf x >> \"$1\"; printf '%s\\n' \"$2\"", "probe", count, response.to_string()],
        "interactiveMode": "Never"
    }}))?;
    Ok(config)
}

async fn capture(config: Config) -> Result<hyper::header::HeaderValue, Error> {
    let layer = config.auth_layer()?.expect("token auth layer");
    let capture = service_fn(|request: Request<Body>| async move {
        Ok::<_, Error>(hyper::Response::new(
            request.headers().get(AUTHORIZATION).cloned(),
        ))
    });
    Ok(layer
        .layer(capture)
        .oneshot(Request::new(Body::empty()))
        .await?
        .into_body()
        .expect("authorization"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut config = Config::new("http://127.0.0.1:1".parse()?);
    config.auth_info.token = Some("synthetic-native".into());
    let header = capture(config).await?;
    assert_eq!(header, "Bearer synthetic-native");
    assert!(header.is_sensitive());

    let dir =
        std::env::temp_dir().join(format!("nanofaas-native-auth-probe-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let count = dir.join("count");
    let config = exec_config(&count, serde_json::json!({"token": "synthetic-exec"}))?;
    let header = capture(config).await?;
    assert_eq!(header, "Bearer synthetic-exec");
    assert!(header.is_sensitive());
    assert_eq!(std::fs::read(&count)?, b"x", "exec must run exactly once");
    std::fs::remove_file(&count)?;

    let expired = exec_config(
        &count,
        serde_json::json!({
            "token": "synthetic-expired", "expirationTimestamp": "2000-01-01T00:00:00Z"
        }),
    )?;
    let header = capture(expired).await?;
    assert_eq!(header, "Bearer synthetic-expired");
    assert!(header.is_sensitive());
    assert_eq!(
        std::fs::read(&count)?,
        b"xx",
        "expired exec runs again during header capture"
    );
    std::fs::remove_file(&count)?;

    let mut certificate = exec_config(
        &count,
        serde_json::json!({
            "clientCertificateData": "synthetic-invalid-certificate",
            "clientKeyData": "synthetic-invalid-key"
        }),
    )?;
    assert!(
        certificate.auth_layer()?.is_none(),
        "certificate is not exposed as an auth header"
    );
    assert_eq!(std::fs::read(&count)?, b"x");
    let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
    certificate.root_cert = Some(vec![]); // No OS trust lookup or network in this probe.
    assert!(
        certificate.rustls_client_config().is_err(),
        "synthetic identity must fail TLS parsing"
    );
    assert_eq!(
        std::fs::read(&count)?,
        b"xx",
        "TLS identity extraction executes the plugin again"
    );
    std::fs::remove_file(&count)?;
    std::fs::remove_dir(dir)?;
    println!(
        "native auth probe: inline sensitive; no-expiry exec once; expired exec twice; certificate auth returns no header and TLS extraction executes again; no Client or HTTP"
    );
    Ok(())
}
