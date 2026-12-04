use hyper::{Request, header::AUTHORIZATION};
use kube::Config;
use kube::client::{Body, ConfigExt};
use tower::{Layer, ServiceExt, service_fn};

type Error = Box<dyn std::error::Error + Send + Sync>;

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
    let mut config = Config::new("http://127.0.0.1:1".parse()?);
    config.auth_info = serde_json::from_value(serde_json::json!({"exec": {
        "apiVersion": "client.authentication.k8s.io/v1beta1",
        "command": "/bin/sh",
        "args": ["-c", "printf x >> \"$1\"; printf '%s\\n' '{\"apiVersion\":\"client.authentication.k8s.io/v1beta1\",\"kind\":\"ExecCredential\",\"status\":{\"token\":\"synthetic-exec\"}}'", "probe", count],
        "interactiveMode": "Never"
    }}))?;
    let header = capture(config).await?;
    assert_eq!(header, "Bearer synthetic-exec");
    assert!(header.is_sensitive());
    assert_eq!(std::fs::read(&count)?, b"x", "exec must run exactly once");
    std::fs::remove_file(count)?;
    std::fs::remove_dir(dir)?;
    println!(
        "inline and synthetic exec: sensitive headers captured without Client construction or HTTP; exec ran once"
    );
    Ok(())
}
