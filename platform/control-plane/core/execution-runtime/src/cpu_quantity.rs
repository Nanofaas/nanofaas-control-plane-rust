use nanofaas_protocol::{ResourceQuantity, ResourceSpec};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CpuQuantityError {
    Precision,
    Range,
}

/// Converts an exact JSON CPU number to millicores within the catalog's
/// nine-integral-digit domain. Trailing zeroes do not change the quantity.
pub fn millicores(value: &serde_json::Number) -> Result<i64, CpuQuantityError> {
    use CpuQuantityError::{Precision, Range};

    let text = value.as_str();
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(unsigned) => (true, unsigned),
        None => (false, text),
    };
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let exponent = i64::from(exponent.parse::<i32>().map_err(|_| Range)?);
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{integer}{fraction}");
    let digits = digits.trim_start_matches('0');
    let significant = digits.trim_end_matches('0');
    if significant.is_empty() {
        return Ok(0);
    }

    let fraction_len = i64::try_from(fraction.len()).map_err(|_| Range)?;
    let trailing_zeroes = i64::try_from(digits.len() - significant.len()).map_err(|_| Range)?;
    let power = (exponent + 3)
        .checked_sub(fraction_len - trailing_zeroes)
        .ok_or(Range)?;
    if power < 0 {
        return Err(Precision);
    }
    if power >= 12 || significant.len() > 12 - power as usize {
        return Err(Range);
    }
    let magnitude = significant.parse::<i64>().map_err(|_| Range)? * 10_i64.pow(power as u32);
    Ok(if negative { -magnitude } else { magnitude })
}

/// The shortest plain decimal for `millicores`, in cores.
pub fn cores(millicores: i64) -> serde_json::Number {
    let (whole, thousandths) = (millicores / 1000, millicores % 1000);
    let text = if thousandths == 0 {
        whole.to_string()
    } else {
        let text = format!("{whole}.{thousandths:03}");
        text.trim_end_matches('0').to_owned()
    };
    text.parse().expect("a plain decimal is a JSON number")
}

/// The CPU limit of `resources`, when it has one.
pub fn cpu_limit(resources: Option<&ResourceSpec>) -> Option<&serde_json::Number> {
    resources?.limits.as_ref()?.cpu.as_ref()
}

/// Container runtimes refuse a quota below a hundredth of a CPU, and Docker one
/// above the CPUs of its host: `host` is that count and the backend's name.
pub fn check_container_limit(
    limit: &serde_json::Number,
    host: Option<(u32, &str)>,
) -> Result<(), String> {
    let too_high = |milli| host.is_some_and(|(cpus, _)| milli > i64::from(cpus) * 1000);
    if millicores(limit).is_ok_and(|milli| milli >= 10 && !too_high(milli)) {
        return Ok(());
    }
    let at_most = host.map_or_else(String::new, |(cpus, backend)| {
        format!(" and at most {cpus}, the CPUs of the host of backend '{backend}'")
    });
    Err(format!("CPU limit must be at least 0.01{at_most}"))
}

/// The declared resources with another CPU limit, for a function that already
/// runs. A request equal to the limit moves with it; a different one stays, and
/// the limit must remain above it. Together they keep the QoS class Kubernetes
/// gave the pod, which it refuses to change on a running one.
pub fn with_cpu_limit(
    declared: Option<&ResourceSpec>,
    limit: &serde_json::Number,
) -> Result<ResourceSpec, String> {
    let limits = declared.and_then(|declared| declared.limits.as_ref());
    let (Some(limits), Some(declared_limit)) = (limits, limits.and_then(|l| l.cpu.as_ref())) else {
        return Err("resources.limits.cpu must be declared to change the CPU limit".to_owned());
    };
    let text = limit.as_str();
    let mantissa = text.split(['e', 'E']).next().unwrap_or_default();
    if text.starts_with('-') || !mantissa.contains(|digit| matches!(digit, '1'..='9')) {
        return Err("CPU limit must be positive".to_owned());
    }
    let limit = millicores(limit)
        .map_err(|_| "CPU limit accepts at most 9 integer and 3 decimal digits".to_owned())?;
    let with_cpu = |quantity: &ResourceQuantity| ResourceQuantity {
        cpu: Some(cores(limit)),
        memory_mib: quantity.memory_mib,
    };
    let mut requests = declared.and_then(|declared| declared.requests.clone());
    if let Some(quantity) = &mut requests
        && let Some(request) = quantity.cpu.as_ref()
    {
        // Declared quantities passed the same bounds at registration.
        let request = millicores(request).unwrap_or(i64::MAX);
        if Ok(request) == millicores(declared_limit) {
            *quantity = with_cpu(quantity);
        } else if request >= limit {
            return Err(format!(
                "CPU limit must be greater than the declared CPU request {}",
                cores(request)
            ));
        }
    }
    Ok(ResourceSpec {
        requests,
        limits: Some(with_cpu(limits)),
    })
}

#[cfg(test)]
mod tests {
    use super::with_cpu_limit;
    use nanofaas_protocol::ResourceSpec;
    use serde_json::{Value, json};

    fn change(declared: Value, limit: &str) -> Result<Value, String> {
        let declared: Option<ResourceSpec> = serde_json::from_value(declared).unwrap();
        with_cpu_limit(declared.as_ref(), &limit.parse().unwrap())
            .map(|changed| serde_json::to_value(changed).unwrap())
    }

    #[test]
    fn only_the_limit_moves_unless_the_request_equals_it() {
        for (request, limit, wanted, expected_request, expected_limit) in [
            (json!(0.25), json!(1), "0.5", json!(0.25), json!(0.5)),
            (json!(1), json!(1.0), "2.50", json!(2.5), json!(2.5)),
            (Value::Null, json!(1), "3.000", Value::Null, json!(3)),
            (json!(0.1), json!(1), "1e1", json!(0.1), json!(10)),
        ] {
            let changed = change(
                json!({"requests": {"cpu": request, "memoryMiB": 64}, "limits": {"cpu": limit, "memoryMiB": 128}}),
                wanted,
            );
            assert_eq!(
                changed.unwrap(),
                json!({
                    "requests": {"cpu": expected_request, "memoryMiB": 64},
                    "limits": {"cpu": expected_limit, "memoryMiB": 128}
                }),
                "{wanted}"
            );
        }
        assert_eq!(
            change(
                json!({"requests": null, "limits": {"cpu": 1, "memoryMiB": null}}),
                "2"
            ),
            Ok(json!({"requests": null, "limits": {"cpu": 2, "memoryMiB": null}}))
        );
    }

    #[test]
    fn a_limit_that_cannot_be_applied_is_refused() {
        const UNDECLARED: &str = "resources.limits.cpu must be declared to change the CPU limit";
        const POSITIVE: &str = "CPU limit must be positive";
        const DIGITS: &str = "CPU limit accepts at most 9 integer and 3 decimal digits";
        for declared in [
            Value::Null,
            json!({"requests": {"cpu": 1, "memoryMiB": null}, "limits": null}),
            json!({"requests": null, "limits": {"cpu": null, "memoryMiB": 64}}),
        ] {
            assert_eq!(change(declared, "1"), Err(UNDECLARED.to_owned()));
        }
        let declared = || json!({"requests": {"cpu": 0.5, "memoryMiB": null}, "limits": {"cpu": 1, "memoryMiB": null}});
        for (limit, message) in [
            ("0", POSITIVE),
            ("0.000", POSITIVE),
            ("-1", POSITIVE),
            ("-0.0001", POSITIVE),
            ("1.0001", DIGITS),
            ("1234567890", DIGITS),
            ("1e400", DIGITS),
            ("1e-400", DIGITS),
            ("1e2147483647", DIGITS),
            (
                "0.5",
                "CPU limit must be greater than the declared CPU request 0.5",
            ),
            (
                "0.25",
                "CPU limit must be greater than the declared CPU request 0.5",
            ),
        ] {
            assert_eq!(
                change(declared(), limit),
                Err(message.to_owned()),
                "{limit}"
            );
        }
    }
}
