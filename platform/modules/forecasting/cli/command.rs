use super::{PATH, Trace, parse};

pub const COMMAND: &str = "forecast";
pub const USAGE: &str = "forecast trace get | trace replace --revision N FILE";

pub struct Request<'a> {
    pub path: &'static str,
    pub replace: Option<Replacement<'a>>,
}

pub struct Replacement<'a> {
    pub file: &'a str,
    pub header: (&'static str, String),
}

pub fn request(args: &[String]) -> Result<Request<'_>, String> {
    let replace = match parse(args)? {
        Trace::Get => None,
        Trace::Replace { revision, file } => Some(Replacement {
            file,
            header: ("If-Match", revision.to_string()),
        }),
    };
    Ok(Request {
        path: PATH,
        replace,
    })
}
