use crate::java_text::java_is_blank;
use nanofaas_protocol::{FunctionSpec, RuntimeMode};

pub(crate) const TIMEOUT_ENV: &str = "TIMEOUT_MS";
pub(crate) const HANDLER_TIMEOUT_ENV: &str = "NANOFAAS_HANDLER_TIMEOUT";

const RESERVED_ENV: [&str; 6] = [
    "FUNCTION_NAME",
    "WARM",
    TIMEOUT_ENV,
    "EXECUTION_MODE",
    "WATCHDOG_CMD",
    "CALLBACK_URL",
];

/// Distinguishes an explicit runtime `null` from missing or invalid metadata.
#[cfg(all(unix, any(test, feature = "container-deployment-provider")))]
pub(crate) fn inspected_timeout_ms(env: &[String]) -> Option<Option<i32>> {
    let mut timeouts = env
        .iter()
        .filter_map(|pair| pair.strip_prefix("TIMEOUT_MS="));
    let timeout = timeouts.next()?;
    if timeouts.next().is_some() {
        return None;
    }
    if timeout == "null" {
        return Some(None);
    }
    timeout.parse().ok().map(Some)
}

/// Shared runtime contract for Kubernetes and locally managed containers.
/// Keep the default variables first and preserve the submitted environment's
/// order for transports that expose it. The handler timeout permits override.
pub(crate) fn runtime_environment(
    spec: &FunctionSpec,
    callback_url: Option<&str>,
) -> Vec<(String, String)> {
    let timeout = spec
        .timeout_ms
        .map_or_else(|| "null".to_owned(), |timeout| timeout.to_string());
    let mut env = vec![
        (
            "FUNCTION_NAME".to_owned(),
            spec.name.clone().unwrap_or_default(),
        ),
        ("WARM".to_owned(), "true".to_owned()),
        (TIMEOUT_ENV.to_owned(), timeout.clone()),
    ];
    if spec.timeout_ms.is_some()
        && !spec
            .env
            .as_ref()
            .is_some_and(|env| env.contains_key(HANDLER_TIMEOUT_ENV))
    {
        env.push((HANDLER_TIMEOUT_ENV.to_owned(), timeout));
    }
    if let Some(mode) = spec.runtime_mode {
        let value = match mode {
            RuntimeMode::Http => "HTTP",
            RuntimeMode::Stdio => "STDIO",
            RuntimeMode::File => "FILE",
        };
        env.push(("EXECUTION_MODE".to_owned(), value.to_owned()));
    }
    if let Some(command) = spec
        .runtime_command
        .as_ref()
        .filter(|value| !java_is_blank(value))
    {
        env.push(("WATCHDOG_CMD".to_owned(), command.clone()));
    }
    if let Some(callback) = callback_url.filter(|value| !java_is_blank(value)) {
        env.push(("CALLBACK_URL".to_owned(), callback.to_owned()));
    }
    if let Some(spec_env) = &spec.env {
        env.extend(
            spec_env
                .iter()
                .filter(|(key, _)| !RESERVED_ENV.contains(&key.as_str()))
                .map(|(key, value)| (key.clone(), value.clone())),
        );
    }
    env
}
