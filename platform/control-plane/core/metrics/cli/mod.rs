use crate::{CliError, admin, input, missing, option_value, unknown_option, unmatched};

pub(crate) const HELP_CONTROL_PLANE_METRICS: &str = "\
Usage: nanofaas control-plane metrics --name <metric> [--label <label>=<value>] [--period 10m] [--step 15s]

Prints the recent past of the metrics listed in nanofaas.metrics.keep.

Options:
  --name <metric>          Metric, as Prometheus names it (required, repeatable).
  --label <label>=<value>  Label the metrics must have, such as function=echo (repeatable).
  --period <duration>      How far back to go, such as 5m (default and maximum: 10m).
  --step <duration>        Length of a row, a multiple of 5s (default: 15s).
";

#[derive(Default)]
pub(crate) struct Query {
    names: Vec<(String, String)>,
    labels: Vec<(String, String)>,
    period: Option<(String, String)>,
    step: Option<(String, String)>,
}

impl Query {
    pub(crate) fn consume(&mut self, args: &[String], index: &mut usize) -> Result<(), CliError> {
        let argument = &args[*index];
        if let Some(value) = option_value(args, index, &["--name"])? {
            self.names.push(("name".to_owned(), value));
        } else if let Some(value) = option_value(args, index, &["--period"])? {
            self.period = Some(("period".to_owned(), value));
        } else if let Some(value) = option_value(args, index, &["--step"])? {
            self.step = Some(("step".to_owned(), value));
        } else if let Some(value) = option_value(args, index, &["--label"])? {
            let (label, value) = value.split_once('=').ok_or_else(|| {
                CliError::Usage(format!("--label must use LABEL=VALUE: '{value}'"))
            })?;
            self.labels.push((label.to_owned(), value.to_owned()));
        } else {
            let option = argument.split('=').next().unwrap_or(argument);
            return Err(if option.starts_with('-') {
                unknown_option(option)
            } else {
                unmatched(argument)
            });
        }
        Ok(())
    }

    pub(crate) fn request(self) -> Result<admin::Request, CliError> {
        let Self {
            names,
            labels,
            period,
            step,
        } = self;
        if names.is_empty() {
            return Err(missing("option: '--name'"));
        }
        let query = names.iter().chain(&labels).chain(&period).chain(&step);
        let encode = input::encode_path_segment;
        let query: Vec<_> = query
            .map(|(key, value)| format!("{}={}", encode(key), encode(value)))
            .collect();
        let path = format!("v1/metrics?{}", query.join("&"));
        Ok(admin::Request::new(reqwest::Method::GET, path))
    }
}

#[cfg(test)]
#[path = "../tests/cli/contract.rs"]
mod tests;
