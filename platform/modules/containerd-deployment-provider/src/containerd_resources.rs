//! Convert NanoFaaS resource requests and limits to containerd OCI values.
//!
//! The probe library owns the OCI document shape and runtime-specific integer
//! encoding. This module owns only the exact NanoFaaS-to-runtime conversion and
//! is compiled solely for the internal Linux `containerd-backend` feature.
//! Positive-only and request-versus-limit checks remain in the existing core
//! registration validation; this conversion rejects negative input defensively
//! without normalizing it.

use nanofaas_containerd_transport_probe::OciResourceSettings;
use nanofaas_protocol::ResourceSpec;

use nanofaas_execution_runtime::cpu_quantity::{CpuQuantityError, millicores};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerdResourceError {
    CpuQuantity(CpuQuantityError),
    NegativeCpu,
    NegativeMemory,
    Overflow,
}

impl From<CpuQuantityError> for ContainerdResourceError {
    fn from(error: CpuQuantityError) -> Self {
        Self::CpuQuantity(error)
    }
}

/// Convert an optional resource spec into already-normalized OCI settings.
///
/// Omitted resource objects and omitted fields stay omitted. Memory requests
/// remain present even when they equal the limit because containerd encodes a
/// reservation and a limit as separate cgroup values.
pub fn oci_resource_settings(
    resources: Option<&ResourceSpec>,
) -> Result<OciResourceSettings, ContainerdResourceError> {
    let Some(resources) = resources else {
        return Ok(OciResourceSettings::default());
    };
    let requests = resources.requests.as_ref();
    let limits = resources.limits.as_ref();
    Ok(OciResourceSettings {
        cpu_shares: requests
            .and_then(|quantity| quantity.cpu.as_ref())
            .map(cpu_shares)
            .transpose()?,
        cpu_quota: limits
            .and_then(|quantity| quantity.cpu.as_ref())
            .map(cpu_quota)
            .transpose()?,
        memory_reservation: requests
            .and_then(|quantity| quantity.memory_mib)
            .map(memory_bytes)
            .transpose()?,
        memory_limit: limits
            .and_then(|quantity| quantity.memory_mib)
            .map(memory_bytes)
            .transpose()?,
    })
}

/// Java's containerd adapter keeps CPU shares in a `long`: clamp the smallest
/// positive value to two shares, round half up, and never apply Docker's Java
/// `int` cap.
fn cpu_shares(cpu: &serde_json::Number) -> Result<u64, ContainerdResourceError> {
    let milli = nonnegative_millicores(cpu)?;
    let shares = milli
        .checked_mul(1024)
        .and_then(|value| value.checked_add(500))
        .ok_or(ContainerdResourceError::Overflow)?
        / 1000;
    u64::try_from(shares.max(2)).map_err(|_| ContainerdResourceError::Overflow)
}

/// A containerd CPU quota is exact millicores times one hundred microseconds.
fn cpu_quota(cpu: &serde_json::Number) -> Result<i64, ContainerdResourceError> {
    nonnegative_millicores(cpu)?
        .checked_mul(100)
        .ok_or(ContainerdResourceError::Overflow)
}

fn nonnegative_millicores(cpu: &serde_json::Number) -> Result<i64, ContainerdResourceError> {
    let milli = millicores(cpu)?;
    if milli < 0 {
        return Err(ContainerdResourceError::NegativeCpu);
    }
    Ok(milli)
}

fn memory_bytes(mib: i32) -> Result<i64, ContainerdResourceError> {
    if mib < 0 {
        return Err(ContainerdResourceError::NegativeMemory);
    }
    i64::from(mib)
        .checked_mul(1024 * 1024)
        .ok_or(ContainerdResourceError::Overflow)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(value: serde_json::Value) -> ResourceSpec {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn omitted_resource_objects_and_fields_stay_omitted() {
        assert_eq!(
            oci_resource_settings(None),
            Ok(OciResourceSettings::default())
        );
        assert_eq!(
            oci_resource_settings(Some(&spec(json!({})))),
            Ok(OciResourceSettings::default())
        );
        let only_cpu_request = spec(json!({"requests": {"cpu": 0.5}}));
        assert_eq!(
            oci_resource_settings(Some(&only_cpu_request)),
            Ok(OciResourceSettings {
                cpu_shares: Some(512),
                ..OciResourceSettings::default()
            })
        );
    }

    #[test]
    fn request_cpu_rounds_half_up_and_clamps_the_smallest_value_to_two_shares() {
        let fractional = spec(json!({"requests": {"cpu": 0.025}}));
        assert_eq!(
            oci_resource_settings(Some(&fractional)).unwrap().cpu_shares,
            Some(26)
        );
        let smallest = spec(json!({"requests": {"cpu": 0.001}}));
        assert_eq!(
            oci_resource_settings(Some(&smallest)).unwrap().cpu_shares,
            Some(2)
        );
    }

    #[test]
    fn limit_cpu_is_exact_millicores_times_one_hundred_microseconds() {
        let limit = spec(json!({"limits": {"cpu": 0.625}}));
        assert_eq!(
            oci_resource_settings(Some(&limit)).unwrap().cpu_quota,
            Some(62_500)
        );
    }

    #[test]
    fn equal_memory_request_and_limit_stay_present_in_both_fields() {
        let equal = spec(json!({
            "requests": {"memoryMiB": 16},
            "limits": {"memoryMiB": 16}
        }));
        let settings = oci_resource_settings(Some(&equal)).unwrap();
        assert_eq!(settings.memory_reservation, Some(16 * 1024 * 1024));
        assert_eq!(settings.memory_limit, Some(16 * 1024 * 1024));
    }

    #[test]
    fn cpu_shares_use_the_long_range_not_a_java_int_cap() {
        let large = spec(json!({"requests": {"cpu": 3_000_000}}));
        let shares = oci_resource_settings(Some(&large))
            .unwrap()
            .cpu_shares
            .unwrap();
        assert!(shares > 2_147_483_647);
    }

    #[test]
    fn negative_cpu_and_memory_are_rejected_instead_of_normalized() {
        let negative_cpu = spec(json!({"requests": {"cpu": -0.5}}));
        assert_eq!(
            oci_resource_settings(Some(&negative_cpu)),
            Err(ContainerdResourceError::NegativeCpu)
        );
        let negative_memory = spec(json!({"limits": {"memoryMiB": -1}}));
        assert_eq!(
            oci_resource_settings(Some(&negative_memory)),
            Err(ContainerdResourceError::NegativeMemory)
        );
    }
}
