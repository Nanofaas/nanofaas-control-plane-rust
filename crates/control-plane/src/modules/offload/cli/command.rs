pub(super) const COMMAND: super::Entry = (
    "offload",
    "offload status | events EPOCH [--after N] [--limit N] | config --revision N -f FILE | profile ID --revision N -f FILE | clock-health -f FILE | prepare EPOCH -f FILE | drain-and-release | session start ID -f FILE | session prepare ID EPOCH -f FILE | session activate ID EPOCH",
    parse,
);
use super::{Request, document};
use crate::CliError;
use reqwest::Method;
use ring::digest::{SHA256, digest};

const BASE: &str = "v1/admin/offload/one-shot/";

pub(super) fn parse(args: &[String]) -> Result<Request, CliError> {
    let mut request = match args {
        [op] if op == "status" => Ok(Request::new(Method::GET, format!("{BASE}status"))),
        [op, epoch, rest @ ..] if op == "events" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            let mut after = 0i64;
            let mut limit = 100i64;
            let mut i = 0;
            while i < rest.len() {
                let target = match rest[i].as_str() {
                    "--after" => &mut after,
                    "--limit" => &mut limit,
                    other => return Err(CliError::Usage(format!("Unknown option: '{other}'"))),
                };
                i += 1;
                *target = rest
                    .get(i)
                    .ok_or_else(|| CliError::Usage("Missing option value".into()))?
                    .parse()
                    .map_err(|_| CliError::Usage("Invalid events option value".into()))?;
                i += 1;
            }
            if after < 0 || !(1..=1000).contains(&limit) {
                return Err(CliError::Usage(
                    "Expected --after >= 0 and --limit between 1 and 1000".into(),
                ));
            }
            Ok(Request::new(
                Method::GET,
                format!("{BASE}epochs/{epoch}/events?after={after}&limit={limit}"),
            ))
        }
        [op, rest @ ..] if op == "config" => upload_with_revision(rest, "config", false),
        [op, id, rest @ ..] if op == "profile" => {
            upload_with_revision(rest, &format!("profiles/{}", segment(id)?), true)
        }
        [op, rest @ ..] if op == "clock-health" => {
            upload_with_file(rest, "clock-health", Method::PUT)
        }
        [op, epoch, rest @ ..] if op == "prepare" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            upload_with_file(rest, &format!("epochs/{epoch}/prepare"), Method::POST)
        }
        [op] if op == "drain-and-release" => Ok(Request::new(
            Method::POST,
            format!("{BASE}drain-and-release"),
        )),
        [command, sub, id, rest @ ..] if command == "session" && sub == "start" => {
            upload_with_file(
                rest,
                &format!("sessions/{}/start", segment(id)?),
                Method::POST,
            )
        }
        [command, sub, id, epoch, rest @ ..] if command == "session" && sub == "prepare" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            upload_with_file(
                rest,
                &format!("sessions/{}/{}/prepare", segment(id)?, epoch_path(epoch)),
                Method::POST,
            )
        }
        [command, sub, id, epoch] if command == "session" && sub == "activate" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            Ok(Request::new(
                Method::POST,
                format!(
                    "{BASE}sessions/{}/{}/activate",
                    segment(id)?,
                    epoch_path(epoch)
                ),
            ))
        }
        _ => Err(CliError::Usage("Invalid offload command arguments".into())),
    }?;
    // Attach response handling to the command rather than inferring it from a URL.
    request.finish = match args {
        [op] if op == "status" => |reply| match reply {
            Err(crate::ClientError::Http { status: 404, .. }) => Err(CliError::Runtime(
                "One-shot offload status is unavailable (the offload admin API may be disabled)."
                    .into(),
            )),
            other => other
                .map(|body| (body, 0))
                .map_err(crate::ClientError::into_cli),
        },
        [op] if op == "drain-and-release" => |reply| {
            let body = reply.map_err(crate::ClientError::into_cli)?;
            let exit = i32::from(body != true);
            Ok((body, exit))
        },
        [op, ..] if op == "prepare" => activation_result,
        [op, sub, ..] if op == "session" && matches!(sub.as_str(), "prepare" | "activate") => {
            activation_result
        }
        _ => request.finish,
    };
    Ok(request)
}

fn activation_result(reply: super::Reply) -> Result<(serde_json::Value, i32), CliError> {
    let body = reply.map_err(crate::ClientError::into_cli)?;
    let exit = i32::from(body["status"] == "FAILED");
    Ok((body, exit))
}

fn upload_with_revision(
    args: &[String],
    relative: &str,
    profile: bool,
) -> Result<Request, CliError> {
    let (revision, file) = options(args, true)?;
    let bytes = document(file)?;
    let mut request = Request::new(Method::PUT, format!("{BASE}{relative}"))
        .header("If-Match", revision.unwrap().to_string());
    if profile {
        let hash = digest(&SHA256, &bytes);
        request = request.header("X-Content-SHA256", format!("sha256:{}", hex(hash.as_ref())));
    }
    Ok(request.bytes(bytes))
}
fn upload_with_file(args: &[String], relative: &str, method: Method) -> Result<Request, CliError> {
    let (_, file) = options(args, false)?;
    Ok(Request::new(method, format!("{BASE}{relative}")).bytes(document(file)?))
}
fn options(args: &[String], revision_required: bool) -> Result<(Option<i64>, &str), CliError> {
    let mut revision = None;
    let mut file = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--revision" if revision.is_none() => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| CliError::Usage("Missing --revision value".into()))?;
                revision = Some(
                    v.parse::<i64>()
                        .map_err(|_| CliError::Usage("Revision must be non-negative".into()))?,
                );
            }
            "--revision" => return Err(CliError::Usage("Duplicate '--revision' option".into())),
            "-f" | "--file" if file.is_none() => {
                i += 1;
                file = Some(
                    args.get(i)
                        .ok_or_else(|| CliError::Usage("Missing file value".into()))?
                        .as_str(),
                );
            }
            value if value.starts_with('-') => {
                return Err(CliError::Usage(format!("Unknown option: '{value}'")));
            }
            value => return Err(CliError::Usage(format!("Unexpected argument: '{value}'"))),
        }
        i += 1;
    }
    if revision_required && revision.is_none() {
        return Err(CliError::Usage(
            "Missing required option: '--revision'".into(),
        ));
    }
    if !revision_required && revision.is_some() {
        return Err(CliError::Usage(
            "'--revision' is not supported for this command".into(),
        ));
    }
    if revision.is_some_and(|value| value < 0) {
        return Err(CliError::Usage("Revision must be non-negative".into()));
    }
    Ok((
        revision,
        file.ok_or_else(|| CliError::Usage("Missing required option: '--file'".into()))?,
    ))
}
fn parse_nonnegative(value: &str, label: &str) -> Result<i64, CliError> {
    let parsed = value
        .parse::<i64>()
        .map_err(|_| CliError::Usage(format!("{label} must be non-negative")))?;
    if parsed < 0 {
        return Err(CliError::Usage(format!("{label} must be non-negative")));
    }
    Ok(parsed)
}
fn segment(value: &str) -> Result<String, CliError> {
    if value.chars().count() > 256 {
        return Err(CliError::Usage("Expected an ID of 1–256 characters".into()));
    }
    super::segment(value)
}
fn epoch_path(epoch: i64) -> String {
    format!("epochs/{epoch}")
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(crate) fn show_routing(show: impl Fn(&str)) {
    for name in [
        "X-NanoFaaS-Execution-Node",
        "X-NanoFaaS-Offloaded",
        "X-NanoFaaS-Terminal-Execution-Id",
    ] {
        show(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| (*v).into()).collect()
    }
    #[test]
    fn parses_events_defaults_and_ranges() {
        let req = parse(&args(&["events", "4"])).unwrap();
        assert_eq!(req.path, format!("{BASE}epochs/4/events?after=0&limit=100"));
        assert!(parse(&args(&["events", "4", "--limit", "1001"])).is_err());
        assert!(parse(&args(&["events", "-1"])).is_err());
    }
    #[test]
    fn response_policy_follows_the_command() {
        let exit = |args_list: &[&str], body| {
            let request = parse(&args(args_list)).unwrap();
            (request.finish)(Ok(body)).unwrap().1
        };
        let failed = serde_json::json!({"status":"FAILED"});
        assert_eq!(exit(&["events", "1"], failed.clone()), 0);
        assert_eq!(exit(&["session", "activate", "id", "1"], failed), 1);
        assert_eq!(exit(&["drain-and-release"], false.into()), 1);
        assert_eq!(exit(&["drain-and-release"], true.into()), 0);
    }
    #[test]
    fn computes_expected_sha256_hex() {
        assert_eq!(
            hex(digest(&SHA256, b"abc").as_ref()),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
