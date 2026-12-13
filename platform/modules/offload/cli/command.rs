use ring::digest::{SHA256, digest};
use serde_json::Value;

pub const COMMAND: &str = "offload";
pub const USAGE: &str = "offload status | events EPOCH [--after N] [--limit N] | config --revision N -f FILE | profile ID --revision N -f FILE | clock-health -f FILE | prepare EPOCH -f FILE | drain-and-release | session start ID -f FILE | session prepare ID EPOCH -f FILE | session activate ID EPOCH";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Method {
    Get,
    Put,
    Post,
}

#[derive(Debug)]
pub struct Request<'a> {
    pub method: Method,
    pub path: String,
    pub upload: Option<Upload<'a>>,
    pub response: ResponsePolicy,
}

impl Request<'_> {
    fn new(method: Method, path: String) -> Self {
        Self {
            method,
            path,
            upload: None,
            response: ResponsePolicy::Default,
        }
    }
}

#[derive(Debug)]
pub struct Upload<'a> {
    pub file: &'a str,
    revision: Option<i64>,
    profile: bool,
}

impl Upload<'_> {
    pub fn headers(&self, bytes: &[u8]) -> Vec<(&'static str, String)> {
        let mut headers = Vec::new();
        if let Some(revision) = self.revision {
            headers.push(("If-Match", revision.to_string()));
        }
        if self.profile {
            let hash = digest(&SHA256, bytes);
            headers.push(("X-Content-SHA256", format!("sha256:{}", hex(hash.as_ref()))));
        }
        headers
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponsePolicy {
    Default,
    Status,
    Drain,
    Activation,
}

impl ResponsePolicy {
    pub fn error_message(self, status: u16) -> Option<&'static str> {
        (self == Self::Status && status == 404).then_some(
            "One-shot offload status is unavailable (the offload admin API may be disabled).",
        )
    }

    pub fn exit_code(self, body: &Value) -> i32 {
        match self {
            Self::Drain => i32::from(body.as_bool() != Some(true)),
            Self::Activation => i32::from(body["status"] == "FAILED"),
            _ => 0,
        }
    }
}

const BASE: &str = "v1/admin/offload/one-shot/";

pub fn parse<'a>(
    args: &'a [String],
    encode: impl Fn(&str) -> String,
) -> Result<Request<'a>, String> {
    let segment = |value: &str| segment(value, &encode);
    let mut request = match args {
        [op] if op == "status" => Ok(Request::new(Method::Get, format!("{BASE}status"))),
        [op, epoch, rest @ ..] if op == "events" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            let mut after = 0i64;
            let mut limit = 100i64;
            let mut i = 0;
            while i < rest.len() {
                let target = match rest[i].as_str() {
                    "--after" => &mut after,
                    "--limit" => &mut limit,
                    other => return Err(format!("Unknown option: '{other}'")),
                };
                i += 1;
                *target = rest
                    .get(i)
                    .ok_or_else(|| "Missing option value".to_owned())?
                    .parse()
                    .map_err(|_| "Invalid events option value".to_owned())?;
                i += 1;
            }
            if after < 0 || !(1..=1000).contains(&limit) {
                return Err("Expected --after >= 0 and --limit between 1 and 1000".into());
            }
            Ok(Request::new(
                Method::Get,
                format!("{BASE}epochs/{epoch}/events?after={after}&limit={limit}"),
            ))
        }
        [op, rest @ ..] if op == "config" => upload_with_revision(rest, "config", false),
        [op, id, rest @ ..] if op == "profile" => {
            upload_with_revision(rest, &format!("profiles/{}", segment(id)?), true)
        }
        [op, rest @ ..] if op == "clock-health" => {
            upload_with_file(rest, "clock-health", Method::Put)
        }
        [op, epoch, rest @ ..] if op == "prepare" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            upload_with_file(rest, &format!("epochs/{epoch}/prepare"), Method::Post)
        }
        [op] if op == "drain-and-release" => Ok(Request::new(
            Method::Post,
            format!("{BASE}drain-and-release"),
        )),
        [command, sub, id, rest @ ..] if command == "session" && sub == "start" => {
            upload_with_file(
                rest,
                &format!("sessions/{}/start", segment(id)?),
                Method::Post,
            )
        }
        [command, sub, id, epoch, rest @ ..] if command == "session" && sub == "prepare" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            upload_with_file(
                rest,
                &format!("sessions/{}/{}/prepare", segment(id)?, epoch_path(epoch)),
                Method::Post,
            )
        }
        [command, sub, id, epoch] if command == "session" && sub == "activate" => {
            let epoch = parse_nonnegative(epoch, "Epoch")?;
            Ok(Request::new(
                Method::Post,
                format!(
                    "{BASE}sessions/{}/{}/activate",
                    segment(id)?,
                    epoch_path(epoch)
                ),
            ))
        }
        _ => Err("Invalid offload command arguments".to_owned()),
    }?;
    request.response = match args {
        [op] if op == "status" => ResponsePolicy::Status,
        [op] if op == "drain-and-release" => ResponsePolicy::Drain,
        [op, ..] if op == "prepare" => ResponsePolicy::Activation,
        [op, sub, ..] if op == "session" && matches!(sub.as_str(), "prepare" | "activate") => {
            ResponsePolicy::Activation
        }
        _ => ResponsePolicy::Default,
    };
    Ok(request)
}

fn upload_with_revision<'a>(
    args: &'a [String],
    relative: &str,
    profile: bool,
) -> Result<Request<'a>, String> {
    let (revision, file) = options(args, true)?;
    let mut request = Request::new(Method::Put, format!("{BASE}{relative}"));
    request.upload = Some(Upload {
        file,
        revision,
        profile,
    });
    Ok(request)
}

fn upload_with_file<'a>(
    args: &'a [String],
    relative: &str,
    method: Method,
) -> Result<Request<'a>, String> {
    let (revision, file) = options(args, false)?;
    let mut request = Request::new(method, format!("{BASE}{relative}"));
    request.upload = Some(Upload {
        file,
        revision,
        profile: false,
    });
    Ok(request)
}
fn options(args: &[String], revision_required: bool) -> Result<(Option<i64>, &str), String> {
    let mut revision = None;
    let mut file = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--revision" if revision.is_none() => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| "Missing --revision value".to_owned())?;
                revision = Some(
                    v.parse::<i64>()
                        .map_err(|_| "Revision must be non-negative".to_owned())?,
                );
            }
            "--revision" => return Err("Duplicate '--revision' option".into()),
            "-f" | "--file" if file.is_none() => {
                i += 1;
                file = Some(
                    args.get(i)
                        .ok_or_else(|| "Missing file value".to_owned())?
                        .as_str(),
                );
            }
            value if value.starts_with('-') => {
                return Err(format!("Unknown option: '{value}'"));
            }
            value => return Err(format!("Unexpected argument: '{value}'")),
        }
        i += 1;
    }
    if revision_required && revision.is_none() {
        return Err("Missing required option: '--revision'".into());
    }
    if !revision_required && revision.is_some() {
        return Err("'--revision' is not supported for this command".into());
    }
    if revision.is_some_and(|value| value < 0) {
        return Err("Revision must be non-negative".to_owned());
    }
    Ok((
        revision,
        file.ok_or_else(|| "Missing required option: '--file'".to_owned())?,
    ))
}
fn parse_nonnegative(value: &str, label: &str) -> Result<i64, String> {
    let parsed = value
        .parse::<i64>()
        .map_err(|_| format!("{label} must be non-negative"))?;
    if parsed < 0 {
        return Err(format!("{label} must be non-negative"));
    }
    Ok(parsed)
}
fn segment(value: &str, encode: impl Fn(&str) -> String) -> Result<String, String> {
    if value.chars().count() > 256 {
        return Err("Expected an ID of 1–256 characters".into());
    }
    if value.trim().is_empty() || matches!(value, "." | "..") {
        return Err("Expected a non-empty resource ID".into());
    }
    Ok(encode(value))
}
fn epoch_path(epoch: i64) -> String {
    format!("epochs/{epoch}")
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
