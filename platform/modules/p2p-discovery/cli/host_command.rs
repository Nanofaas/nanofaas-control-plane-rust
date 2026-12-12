//! CLI host adapter; request parsing and routing live in the standalone module.
use crate::CliError;
use reqwest::Method;

pub(super) const COMMAND: super::Entry = (
    "p2p",
    "p2p information [peer ID] | state get|set STATE | peers list|mode ID MODE | config get|patch JSON | overrides clear",
    parse,
);

fn parse(args: &[String]) -> Result<super::Request, CliError> {
    let parsed =
        nanofaas_p2p_discovery::cli::parse(args).map_err(|error| CliError::Usage(error.0))?;
    let method = match parsed.method {
        nanofaas_p2p_discovery::cli::Method::Get => Method::GET,
        nanofaas_p2p_discovery::cli::Method::Put => Method::PUT,
        nanofaas_p2p_discovery::cli::Method::Patch => Method::PATCH,
        nanofaas_p2p_discovery::cli::Method::Delete => Method::DELETE,
    };
    let request = super::Request::new(method, parsed.path);
    Ok(match parsed.body {
        Some(value) => request.json(value),
        None => request,
    })
}
