use nanofaas::{BoxError, Context, HandlerResponse, Runtime};
use serde_json::{Value, json};
use std::io::Write;

async fn probe(context: Context, input: Value) -> Result<HandlerResponse, BoxError> {
    if let Some(path) = std::env::var_os("SDK_PROBE_HANDLER_STARTS") {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?
            .write_all(b"+")?;
    }
    let status = input.get("status").and_then(Value::as_u64).unwrap_or(200) as u16;
    Ok(HandlerResponse::new(
        json!({
            "input": input,
            "executionId": context.execution_id(),
            "traceId": context.trace_id(),
            "metadata": context.metadata(),
            "headers": context.headers()
        }),
        status,
    )
    .header("ETag", "SDK-Unchanged"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let port: u16 = std::env::var("PORT").unwrap().parse().unwrap();
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let runtime = Runtime::from_env().register("probe", probe);
    if let Err(error) = runtime
        .serve(listener, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
    {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
