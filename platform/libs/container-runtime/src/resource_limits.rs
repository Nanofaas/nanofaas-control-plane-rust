//! The CPU and memory limits of a function that already runs: which ones it can
//! get, and which ones a container has.

use crate::cpu_quantity::{cores, millicores};
use nanofaas_protocol::{ResourceQuantity, ResourceSpec};
use std::fmt;

const MEBIBYTE: i64 = 1024 * 1024;

/// Docker refuses less. Kept for the other runtimes too: a container could not
/// even start with it.
const MIN_RUNTIME_MEMORY_MIB: i32 = 6;

#[derive(Clone, Copy, PartialEq, PartialOrd)]
struct Millicores(i64);

impl fmt::Display for Millicores {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        cores(self.0).fmt(out)
    }
}

/// The declared resources with other limits; one that `changed` omits stays as
/// declared. A request equal to its limit moves with it; a different one stays,
/// and the limit must remain above it. Together they keep the QoS class
/// Kubernetes gave the pod, which it refuses to change on a running one.
pub fn with_limits(
    declared: Option<&ResourceSpec>,
    changed: &ResourceQuantity,
) -> Result<ResourceSpec, String> {
    if changed.cpu.is_none() && changed.memory_mib.is_none() {
        return Err("at least one of limits.cpu and limits.memoryMiB is required".to_owned());
    }
    let mut requests = declared.and_then(|declared| declared.requests.clone());
    let mut limits = declared
        .and_then(|declared| declared.limits.clone())
        .unwrap_or(ResourceQuantity {
            cpu: None,
            memory_mib: None,
        });
    if let Some(cpu) = &changed.cpu {
        let limit = valid_cpu(cpu)?;
        // Declared quantities passed the same bounds at registration.
        let declared = |quantity: &ResourceQuantity| {
            let cpu = quantity.cpu.as_ref()?;
            Some(Millicores(millicores(cpu).unwrap_or(i64::MAX)))
        };
        let request = requests.as_ref().and_then(declared);
        if request_moves("cpu", request, declared(&limits), limit)?
            && let Some(requests) = &mut requests
        {
            requests.cpu = Some(cores(limit.0));
        }
        limits.cpu = Some(cores(limit.0));
    }
    if let Some(limit) = changed.memory_mib {
        if limit <= 0 {
            return Err("memory limit must be positive".to_owned());
        }
        let request = requests.as_ref().and_then(|requests| requests.memory_mib);
        if request_moves("memoryMiB", request, limits.memory_mib, limit)?
            && let Some(requests) = &mut requests
        {
            requests.memory_mib = Some(limit);
        }
        limits.memory_mib = Some(limit);
    }
    Ok(ResourceSpec {
        requests,
        limits: Some(limits),
    })
}

fn valid_cpu(limit: &serde_json::Number) -> Result<Millicores, String> {
    let text = limit.as_str();
    let mantissa = text.split(['e', 'E']).next().unwrap_or_default();
    if text.starts_with('-') || !mantissa.contains(|digit| matches!(digit, '1'..='9')) {
        return Err("CPU limit must be positive".to_owned());
    }
    millicores(limit)
        .map(Millicores)
        .map_err(|_| "CPU limit accepts at most 9 integer and 3 decimal digits".to_owned())
}

fn request_moves<T: PartialOrd + fmt::Display>(
    resource: &str,
    request: Option<T>,
    declared_limit: Option<T>,
    limit: T,
) -> Result<bool, String> {
    let Some(declared_limit) = declared_limit else {
        return Err(format!(
            "resources.limits.{resource} must be declared to change it"
        ));
    };
    match request {
        Some(request) if request == declared_limit => Ok(true),
        Some(request) if request >= limit => Err(format!(
            "limits.{resource} must be greater than the declared request {request}"
        )),
        _ => Ok(false),
    }
}

/// Container runtimes refuse a quota below a hundredth of a CPU, and Docker one
/// above the CPUs of its host: `host` is that count and the backend's name.
pub fn check_container_limits(
    limits: &ResourceQuantity,
    host: Option<(u32, &str)>,
) -> Result<(), String> {
    if limits
        .memory_mib
        .is_some_and(|memory| memory < MIN_RUNTIME_MEMORY_MIB)
    {
        return Err(format!(
            "memory limit must be at least {MIN_RUNTIME_MEMORY_MIB} MiB"
        ));
    }
    let too_high = |milli| host.is_some_and(|(cpus, _)| milli > i64::from(cpus) * 1000);
    let fits = |cpu| millicores(cpu).is_ok_and(|milli| milli >= 10 && !too_high(milli));
    if limits.cpu.as_ref().is_none_or(fits) {
        return Ok(());
    }
    let at_most = host.map_or_else(String::new, |(cpus, backend)| {
        format!(" and at most {cpus}, the CPUs of the host of backend '{backend}'")
    });
    Err(format!("CPU limit must be at least 0.01{at_most}"))
}

pub fn mebibytes(mib: i32) -> i64 {
    i64::from(mib) * MEBIBYTE
}

/// Refuses to lower the memory to what the container holds, or less: the kernel
/// would kill its processes.
pub fn check_held_memory(container: &str, held: i64, limit_mib: i32) -> Result<(), String> {
    if held < mebibytes(limit_mib) {
        return Ok(());
    }
    Err(format!(
        "container {container} holds {} MiB of memory, too much for a limit of {limit_mib} MiB",
        held / MEBIBYTE
    ))
}

/// The limits of a container in millicores and MiB, comparable whatever the
/// form of the numbers they come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ContainerLimits {
    pub cpu: Option<i64>,
    pub memory_mib: Option<i32>,
}

impl ContainerLimits {
    pub fn of(resources: Option<&ResourceSpec>) -> Self {
        let limits = resources.and_then(|resources| resources.limits.as_ref());
        Self {
            cpu: limits
                .and_then(|limits| limits.cpu.as_ref())
                .and_then(|cpu| millicores(cpu).ok()),
            memory_mib: limits.and_then(|limits| limits.memory_mib),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ContainerLimits, check_container_limits, check_held_memory, with_limits};
    use nanofaas_protocol::{ResourceQuantity, ResourceSpec};
    use serde_json::{Value, json};

    fn quantity(value: Value) -> ResourceQuantity {
        serde_json::from_value(value).unwrap()
    }

    fn change(declared: Value, limits: &str) -> Result<Value, String> {
        let declared: Option<ResourceSpec> = serde_json::from_value(declared).unwrap();
        with_limits(declared.as_ref(), &serde_json::from_str(limits).unwrap())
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
                &format!(r#"{{"cpu":{wanted}}}"#),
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
        for (request, wanted, expected_request) in [
            (json!(64), 256, json!(64)),
            (json!(128), 256, json!(256)),
            (json!(128), 96, json!(96)),
            (Value::Null, 96, Value::Null),
        ] {
            let changed = change(
                json!({"requests": {"cpu": 1, "memoryMiB": request}, "limits": {"cpu": 1, "memoryMiB": 128}}),
                &format!(r#"{{"memoryMiB":{wanted}}}"#),
            );
            assert_eq!(
                changed.unwrap(),
                json!({
                    "requests": {"cpu": 1, "memoryMiB": expected_request},
                    "limits": {"cpu": 1, "memoryMiB": wanted}
                }),
            );
        }
        assert_eq!(
            change(
                json!({"requests": null, "limits": {"cpu": 1, "memoryMiB": 64}}),
                r#"{"cpu":2,"memoryMiB":32}"#
            ),
            Ok(json!({"requests": null, "limits": {"cpu": 2, "memoryMiB": 32}}))
        );
    }

    #[test]
    fn a_limit_that_cannot_be_applied_is_refused() {
        const POSITIVE: &str = "CPU limit must be positive";
        const DIGITS: &str = "CPU limit accepts at most 9 integer and 3 decimal digits";
        const CPU_UNDECLARED: &str = "resources.limits.cpu must be declared to change it";
        const MEMORY_UNDECLARED: &str = "resources.limits.memoryMiB must be declared to change it";
        const MEMORY_REQUEST: &str =
            "limits.memoryMiB must be greater than the declared request 64";
        for (declared, limits, message) in [
            (Value::Null, r#"{"cpu":1}"#, CPU_UNDECLARED),
            (
                json!({"requests": {"cpu": 1, "memoryMiB": null}, "limits": null}),
                r#"{"cpu":1}"#,
                CPU_UNDECLARED,
            ),
            (
                json!({"requests": null, "limits": {"cpu": null, "memoryMiB": 64}}),
                r#"{"cpu":1,"memoryMiB":128}"#,
                CPU_UNDECLARED,
            ),
            (
                json!({"requests": null, "limits": {"cpu": 1, "memoryMiB": null}}),
                r#"{"memoryMiB":64}"#,
                MEMORY_UNDECLARED,
            ),
        ] {
            assert_eq!(change(declared, limits), Err(message.to_owned()));
        }
        let declared = || json!({"requests": {"cpu": 0.5, "memoryMiB": 64}, "limits": {"cpu": 1, "memoryMiB": 128}});
        for (limits, message) in [
            (
                "{}",
                "at least one of limits.cpu and limits.memoryMiB is required",
            ),
            (r#"{"cpu":0}"#, POSITIVE),
            (r#"{"cpu":0.000}"#, POSITIVE),
            (r#"{"cpu":-1}"#, POSITIVE),
            (r#"{"cpu":-0.0001}"#, POSITIVE),
            (r#"{"cpu":1.0001}"#, DIGITS),
            (r#"{"cpu":1234567890}"#, DIGITS),
            (r#"{"cpu":1e400}"#, DIGITS),
            (r#"{"cpu":1e-400}"#, DIGITS),
            (r#"{"cpu":1e2147483647}"#, DIGITS),
            (
                r#"{"cpu":0.5}"#,
                "limits.cpu must be greater than the declared request 0.5",
            ),
            (
                r#"{"cpu":0.25}"#,
                "limits.cpu must be greater than the declared request 0.5",
            ),
            (r#"{"memoryMiB":0}"#, "memory limit must be positive"),
            (r#"{"memoryMiB":-5}"#, "memory limit must be positive"),
            (r#"{"memoryMiB":64}"#, MEMORY_REQUEST),
            (r#"{"cpu":2,"memoryMiB":32}"#, MEMORY_REQUEST),
        ] {
            assert_eq!(
                change(declared(), limits),
                Err(message.to_owned()),
                "{limits}"
            );
        }
    }

    #[test]
    fn a_container_runtime_has_its_own_bounds() {
        let check = |limits, host| check_container_limits(&quantity(limits), host);
        let both = |cpu: Value, memory: i32| json!({"cpu": cpu, "memoryMiB": memory});
        assert_eq!(check(both(json!(0.01), 6), None), Ok(()));
        assert_eq!(check(both(json!(999), 6), None), Ok(()));
        assert_eq!(check(both(json!(4), 6), Some((4, "docker"))), Ok(()));
        assert_eq!(
            check(json!({"cpu": null, "memoryMiB": 5}), None),
            Err("memory limit must be at least 6 MiB".to_owned())
        );
        assert_eq!(
            check(both(json!(0.009), 64), None),
            Err("CPU limit must be at least 0.01".to_owned())
        );
        assert_eq!(
            check(both(json!(4.001), 64), Some((4, "docker"))),
            Err(
                "CPU limit must be at least 0.01 and at most 4, the CPUs of the host of backend 'docker'"
                    .to_owned()
            )
        );
    }

    #[test]
    fn memory_in_use_must_fit_the_limit() {
        assert_eq!(check_held_memory("c", 128 * 1024 * 1024 - 1, 128), Ok(()));
        assert_eq!(
            check_held_memory("c", 128 * 1024 * 1024, 128),
            Err("container c holds 128 MiB of memory, too much for a limit of 128 MiB".to_owned())
        );
    }

    #[test]
    fn container_limits_compare_by_value() {
        let of = |text: &str| ContainerLimits::of(Some(&serde_json::from_str(text).unwrap()));
        assert_eq!(
            of(r#"{"requests":null,"limits":{"cpu":1.50,"memoryMiB":64}}"#),
            of(r#"{"requests":null,"limits":{"cpu":15e-1,"memoryMiB":64}}"#)
        );
        assert_eq!(ContainerLimits::of(None), ContainerLimits::default());
    }
}
