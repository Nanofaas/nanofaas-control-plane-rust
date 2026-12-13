mod command;

pub use command::{COMMAND, Replacement, Request, USAGE, request};

pub const PATH: &str = "v1/admin/forecasting/trace";
#[derive(Debug, PartialEq)]
pub enum Trace<'a> {
    Get,
    Replace { revision: i64, file: &'a str },
}
pub fn parse(args: &[String]) -> Result<Trace<'_>, String> {
    match args {
        [area, operation] if area == "trace" && operation == "get" => Ok(Trace::Get),
        [area, operation, rest @ ..] if area == "trace" && operation == "replace" => {
            let mut revision = None;
            let mut file = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--revision" if revision.is_none() => {
                        i += 1;
                        let raw = rest
                            .get(i)
                            .ok_or_else(|| String::from("Missing value for '--revision'"))?;
                        let value =
                            raw.parse::<i64>().ok().filter(|v| *v >= 0).ok_or_else(|| {
                                String::from("--revision must be zero or greater")
                            })?;
                        revision = Some(value);
                    }
                    value if value.starts_with('-') => {
                        return Err(String::from(format!("Unknown option: '{value}'")));
                    }
                    value if file.is_none() => file = Some(value),
                    _ => return Err(String::from("Unexpected forecast arguments")),
                }
                i += 1;
            }
            let revision =
                revision.ok_or_else(|| String::from("Missing required option: '--revision'"))?;
            let file = file.ok_or_else(|| String::from("Missing forecast trace file"))?;
            Ok(Trace::Replace { revision, file })
        }
        _ => Err(String::from("Invalid forecast command arguments")),
    }
}
