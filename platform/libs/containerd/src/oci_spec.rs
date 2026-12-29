//! Compose the OCI runtime document consumed by containerd.

use std::{io, path::Path};

use prost::Message;
use prost_types::Any;
use serde_json::{Value, json};

use crate::{ImageProcess, ImageUser};

/// containerd type URL for an OCI runtime specification document.
const OCI_SPEC_TYPE_URL: &str = "types.containerd.io/opencontainers/runtime-spec/1/Spec";

/// containerd type URL for the OCI resources of a task update.
const OCI_RESOURCES_TYPE_URL: &str =
    "types.containerd.io/opencontainers/runtime-spec/1/LinuxResources";

/// containerd type URL for the runc v1 runtime options consumed by the v2 shim.
const RUNC_OPTIONS_TYPE_URL: &str = "containerd.runc.v1.Options";

/// Options for the `io.containerd.runc.v2` runtime.
#[derive(Clone, Message)]
pub struct RuntimeOptions {
    #[prost(bool, tag = "2")]
    pub no_new_keyring: bool,
    #[prost(string, tag = "6")]
    pub binary_name: String,
    #[prost(string, tag = "7")]
    pub root: String,
    #[prost(bool, tag = "9")]
    pub systemd_cgroup: bool,
}

impl RuntimeOptions {
    /// Encode these options into the `Any` stored on container metadata.
    pub fn to_any(&self) -> Any {
        Any {
            type_url: RUNC_OPTIONS_TYPE_URL.to_owned(),
            value: self.encode_to_vec(),
        }
    }
}

const BASE_ENVIRONMENT: [&str; 2] = [
    "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    "TERM=xterm",
];

/// CPU and memory values already normalized by the provider.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OciResourceSettings {
    pub cpu_shares: Option<u64>,
    /// Microseconds of CPU time per 100,000 microsecond period.
    pub cpu_quota: Option<i64>,
    pub memory_reservation: Option<i64>,
    pub memory_limit: Option<i64>,
}

/// Plan-specific values supplied by the calling provider.
///
/// The image process remains the source for entrypoint, command, environment
/// and working directory. Overrides are applied on top without mutating it.
#[derive(Debug, Default)]
pub struct OciProcessOverrides<'a> {
    /// A nonempty command replaces the image entrypoint and command.
    pub command: Option<&'a [String]>,
    /// Environment entries applied after the image environment.
    pub environment: &'a [String],
    /// An existing network namespace path. When absent, the mount, pid, ipc
    /// and uts namespaces are left unchanged.
    pub network_namespace: Option<&'a str>,
    pub cgroups_path: Option<&'a str>,
    pub cpuset_cpus: Option<&'a str>,
    pub resources: OciResourceSettings,
}

/// Build the OCI runtime specification for a resolved image process.
///
/// `user` must already be translated. `ImageProcess::user` is the declared
/// selector and is deliberately ignored here: an unresolved declared user is
/// an upstream error and must never fall back to UID 0.
fn compose_oci_spec(
    process: &ImageProcess,
    user: &ImageUser,
    overrides: OciProcessOverrides<'_>,
) -> Value {
    let working_dir = process
        .working_dir
        .as_deref()
        .filter(|directory| !directory.is_empty())
        .unwrap_or("/");
    let mut namespaces = vec![
        json!({"type": "mount"}),
        json!({"type": "pid"}),
        json!({"type": "ipc"}),
        json!({"type": "uts"}),
    ];
    if let Some(path) = overrides.network_namespace {
        namespaces.push(json!({"type": "network", "path": path}));
    }
    let mut linux = json!({
        "namespaces": namespaces,
        "maskedPaths": MASKED_PATHS,
        "readonlyPaths": READONLY_PATHS,
    });
    if let Some(path) = overrides.cgroups_path {
        linux["cgroupsPath"] = path.into();
    }
    if overrides.resources != OciResourceSettings::default() || overrides.cpuset_cpus.is_some() {
        linux["resources"] = resource_settings(overrides.resources, overrides.cpuset_cpus);
    }
    json!({
        "ociVersion": "1.0.0",
        "root": {"path": "rootfs"},
        "process": {
            "args": process_args(process, overrides.command),
            "env": process_environment(&process.environment, overrides.environment),
            "cwd": working_dir,
            "user": {
                "uid": user.uid,
                "gid": user.gid,
                "additionalGids": user.additional_gids,
            },
            "noNewPrivileges": true,
            "terminal": false,
        },
        "mounts": default_mounts(),
        "linux": linux,
    })
}

/// What every container engine mounts, like Java's `OciSpecBuilder`.
fn default_mounts() -> Value {
    json!([
        {"destination": "/proc", "type": "proc", "source": "proc",
            "options": ["nosuid", "noexec", "nodev"]},
        {"destination": "/dev", "type": "tmpfs", "source": "tmpfs",
            "options": ["nosuid", "strictatime", "mode=755", "size=65536k"]},
        {"destination": "/dev/pts", "type": "devpts", "source": "devpts",
            "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620", "gid=5"]},
        {"destination": "/dev/shm", "type": "tmpfs", "source": "shm",
            "options": ["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"]},
        {"destination": "/dev/mqueue", "type": "mqueue", "source": "mqueue",
            "options": ["nosuid", "noexec", "nodev"]},
        {"destination": "/sys", "type": "sysfs", "source": "sysfs",
            "options": ["nosuid", "noexec", "nodev", "ro"]},
        {"destination": "/sys/fs/cgroup", "type": "cgroup", "source": "cgroup",
            "options": ["nosuid", "noexec", "nodev", "relatime", "ro"]},
    ])
}

/// Files of the host's kernel that a function cannot read.
const MASKED_PATHS: [&str; 10] = [
    "/proc/acpi",
    "/proc/asound",
    "/proc/kcore",
    "/proc/keys",
    "/proc/latency_stats",
    "/proc/timer_list",
    "/proc/timer_stats",
    "/proc/sched_debug",
    "/sys/firmware",
    "/proc/scsi",
];

/// Settings of the host's kernel that a function cannot change.
const READONLY_PATHS: [&str; 5] = [
    "/proc/bus",
    "/proc/fs",
    "/proc/irq",
    "/proc/sys",
    "/proc/sysrq-trigger",
];

fn resource_settings(settings: OciResourceSettings, cpuset_cpus: Option<&str>) -> Value {
    let mut resources = serde_json::Map::new();
    let mut cpu = serde_json::Map::new();
    if let Some(shares) = settings.cpu_shares {
        cpu.insert("shares".into(), shares.into());
    }
    if let Some(quota) = settings.cpu_quota {
        cpu.insert("quota".into(), quota.into());
        cpu.insert("period".into(), 100_000.into());
    }
    if let Some(cpus) = cpuset_cpus {
        cpu.insert("cpus".into(), cpus.into());
    }
    if !cpu.is_empty() {
        resources.insert("cpu".into(), cpu.into());
    }
    let mut memory = serde_json::Map::new();
    if let Some(reservation) = settings.memory_reservation {
        memory.insert("reservation".into(), reservation.into());
    }
    if let Some(limit) = settings.memory_limit {
        memory.insert("limit".into(), limit.into());
    }
    if !memory.is_empty() {
        resources.insert("memory".into(), memory.into());
    }
    resources.into()
}

/// The CPU and memory values a stored specification gives the container; none
/// when it cannot be read.
pub fn stored_resources(spec: &Any) -> OciResourceSettings {
    let spec: Value = serde_json::from_slice(&spec.value).unwrap_or_default();
    let resources = &spec["linux"]["resources"];
    OciResourceSettings {
        cpu_shares: resources["cpu"]["shares"].as_u64(),
        cpu_quota: resources["cpu"]["quota"].as_i64(),
        memory_reservation: resources["memory"]["reservation"].as_i64(),
        memory_limit: resources["memory"]["limit"].as_i64(),
    }
}

/// A stored specification with the values of `settings`, and those same values
/// alone as the resources of a task update. What `settings` omits stays as it
/// was in both.
pub fn with_resources(spec: &Any, settings: OciResourceSettings) -> io::Result<(Any, Any)> {
    let change = resource_settings(settings, None);
    let mut stored: Value = serde_json::from_slice(&spec.value)?;
    for (kind, values) in change.as_object().into_iter().flatten() {
        for (name, value) in values.as_object().into_iter().flatten() {
            stored["linux"]["resources"][kind][name] = value.clone();
        }
    }
    let encode = |type_url: &str, value: &Value| {
        Ok::<_, io::Error>(Any {
            type_url: type_url.to_owned(),
            value: serde_json::to_vec(value)?,
        })
    };
    Ok((
        encode(&spec.type_url, &stored)?,
        encode(OCI_RESOURCES_TYPE_URL, &change)?,
    ))
}

/// Build the specification wrapped in containerd's runtime-spec `Any`.
pub fn compose_oci_spec_any(
    process: &ImageProcess,
    user: &ImageUser,
    overrides: OciProcessOverrides<'_>,
) -> io::Result<Any> {
    if overrides
        .network_namespace
        .is_some_and(|path| !Path::new(path).is_absolute())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "OCI network namespace must be an absolute path",
        ));
    }
    let value = serde_json::to_vec(&compose_oci_spec(process, user, overrides))?;
    Ok(Any {
        type_url: OCI_SPEC_TYPE_URL.to_owned(),
        value,
    })
}

fn process_args(process: &ImageProcess, command: Option<&[String]>) -> Vec<String> {
    let mut args = match command.filter(|command| !command.is_empty()) {
        Some(command) => command.to_vec(),
        None => {
            let mut args = process.entrypoint.clone();
            args.extend(process.command.iter().cloned());
            args
        }
    };
    if args.is_empty() {
        args.push("/bin/sh".to_owned());
    }
    args
}

fn process_environment(image: &[String], overrides: &[String]) -> Vec<String> {
    let mut merged: Vec<(&str, &str)> = Vec::new();
    for entry in BASE_ENVIRONMENT
        .iter()
        .copied()
        .chain(image.iter().map(String::as_str))
        .chain(overrides.iter().map(String::as_str))
    {
        let Some((key, value)) = entry.split_once('=') else {
            continue;
        };
        if key.is_empty() {
            continue;
        }
        if let Some(position) = merged.iter().position(|(existing, _)| *existing == key) {
            merged[position].1 = value;
        } else {
            merged.push((key, value));
        }
    }
    merged
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_image_values_use_the_documented_defaults() {
        let spec = compose_oci_spec(
            &ImageProcess::default(),
            &ImageUser::default(),
            OciProcessOverrides::default(),
        );
        assert_eq!(spec["ociVersion"], "1.0.0");
        assert_eq!(spec["root"]["path"], "rootfs");
        assert_eq!(spec["process"]["args"], json!(["/bin/sh"]));
        assert_eq!(spec["process"]["cwd"], "/");
        assert_eq!(
            spec["process"]["env"],
            json!([
                "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                "TERM=xterm"
            ])
        );
        assert_eq!(
            spec["process"]["user"],
            json!({"uid": 0, "gid": 0, "additionalGids": []})
        );
        assert_eq!(spec["process"]["noNewPrivileges"], true);
        assert_eq!(spec["process"]["terminal"], false);
        let mounts: Vec<_> = spec["mounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|mount| {
                (
                    mount["destination"].as_str().unwrap(),
                    mount["type"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            mounts,
            [
                ("/proc", "proc"),
                ("/dev", "tmpfs"),
                ("/dev/pts", "devpts"),
                ("/dev/shm", "tmpfs"),
                ("/dev/mqueue", "mqueue"),
                ("/sys", "sysfs"),
                ("/sys/fs/cgroup", "cgroup"),
            ]
        );
        assert_eq!(
            spec["linux"]["namespaces"],
            json!([
                {"type": "mount"},
                {"type": "pid"},
                {"type": "ipc"},
                {"type": "uts"}
            ])
        );

        let any = compose_oci_spec_any(
            &ImageProcess::default(),
            &ImageUser::default(),
            OciProcessOverrides::default(),
        )
        .unwrap();
        assert_eq!(any.type_url, OCI_SPEC_TYPE_URL);
        assert_eq!(serde_json::from_slice::<Value>(&any.value).unwrap(), spec);
    }

    #[test]
    fn functions_can_share_memory_but_not_see_or_change_the_host() {
        let spec = compose_oci_spec(
            &ImageProcess::default(),
            &ImageUser::default(),
            OciProcessOverrides::default(),
        );
        let options = |destination: &str| {
            spec["mounts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|mount| mount["destination"] == destination)
                .unwrap()["options"]
                .clone()
        };
        // Any user writes here: Python's multiprocessing keeps its semaphores in it.
        assert_eq!(
            options("/dev/shm"),
            json!(["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"])
        );
        for read_only in ["/sys", "/sys/fs/cgroup"] {
            assert!(
                options(read_only)
                    .as_array()
                    .unwrap()
                    .contains(&json!("ro")),
                "{read_only}"
            );
        }
        let hidden = spec["linux"]["maskedPaths"].as_array().unwrap();
        assert!(hidden.contains(&json!("/sys/firmware")) && hidden.contains(&json!("/proc/kcore")));
        let fixed = spec["linux"]["readonlyPaths"].as_array().unwrap();
        assert!(
            fixed.contains(&json!("/proc/sys")) && fixed.contains(&json!("/proc/sysrq-trigger"))
        );
    }

    #[test]
    fn a_change_keeps_the_rest_of_a_stored_specification() {
        let before = compose_oci_spec_any(
            &ImageProcess::default(),
            &ImageUser::default(),
            OciProcessOverrides {
                cpuset_cpus: Some("0-1"),
                resources: OciResourceSettings {
                    cpu_shares: Some(256),
                    cpu_quota: Some(100_000),
                    memory_limit: Some(1 << 20),
                    ..OciResourceSettings::default()
                },
                ..OciProcessOverrides::default()
            },
        )
        .unwrap();
        let quota = OciResourceSettings {
            cpu_quota: Some(150_000),
            ..OciResourceSettings::default()
        };
        assert_eq!(stored_resources(&before).cpu_quota, Some(100_000));
        assert_eq!(stored_resources(&before).memory_limit, Some(1 << 20));

        let (after, update) = with_resources(&before, quota).unwrap();
        assert_eq!(stored_resources(&after).cpu_quota, Some(150_000));
        assert_eq!(after.type_url, OCI_SPEC_TYPE_URL);
        let mut expected: Value = serde_json::from_slice(&before.value).unwrap();
        expected["linux"]["resources"]["cpu"]["quota"] = 150_000.into();
        assert_eq!(
            serde_json::from_slice::<Value>(&after.value).unwrap(),
            expected
        );
        assert_eq!(
            update.type_url,
            "types.containerd.io/opencontainers/runtime-spec/1/LinuxResources"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&update.value).unwrap(),
            json!({"cpu": {"quota": 150_000, "period": 100_000}})
        );

        let all = OciResourceSettings {
            cpu_shares: Some(1536),
            cpu_quota: Some(150_000),
            memory_reservation: Some(1 << 19),
            memory_limit: Some(1 << 21),
        };
        let (after, update) = with_resources(&before, all).unwrap();
        assert_eq!(stored_resources(&after), all);
        let after: Value = serde_json::from_slice(&after.value).unwrap();
        assert_eq!(
            after["linux"]["resources"],
            json!({
                "cpu": {"shares": 1536, "quota": 150_000, "period": 100_000, "cpus": "0-1"},
                "memory": {"reservation": 1 << 19, "limit": 1 << 21}
            })
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&update.value).unwrap(),
            json!({
                "cpu": {"shares": 1536, "quota": 150_000, "period": 100_000},
                "memory": {"reservation": 1 << 19, "limit": 1 << 21}
            })
        );

        let unreadable = Any {
            value: b"not JSON".to_vec(),
            ..before
        };
        assert!(with_resources(&unreadable, quota).is_err());
        assert_eq!(
            stored_resources(&unreadable),
            OciResourceSettings::default()
        );
    }

    #[test]
    fn environment_applies_base_image_and_override_precedence_without_duplicates() {
        let process = ImageProcess {
            environment: vec![
                "PATH=/image/bin".to_owned(),
                "TERM=image-term".to_owned(),
                "IMAGE_ONLY=image".to_owned(),
                "DUP=first".to_owned(),
                "DUP=second".to_owned(),
                "=missing-key".to_owned(),
                "NO_EQUALS".to_owned(),
            ],
            ..ImageProcess::default()
        };
        let caller = vec![
            "PATH=/caller/bin".to_owned(),
            "OVERRIDE_ONLY=override".to_owned(),
            "DUP=caller".to_owned(),
        ];
        let overrides = OciProcessOverrides {
            environment: &caller,
            ..OciProcessOverrides::default()
        };
        let spec = compose_oci_spec(&process, &ImageUser::default(), overrides);
        assert_eq!(
            spec["process"]["env"],
            json!([
                "PATH=/caller/bin",
                "TERM=image-term",
                "IMAGE_ONLY=image",
                "DUP=caller",
                "OVERRIDE_ONLY=override"
            ])
        );
    }

    #[test]
    fn command_override_replaces_image_arguments_only_when_nonempty() {
        let process = ImageProcess {
            entrypoint: vec!["/bin/app".to_owned()],
            command: vec!["--serve".to_owned()],
            ..ImageProcess::default()
        };
        let user = ImageUser::default();
        let image_args = compose_oci_spec(&process, &user, OciProcessOverrides::default());
        assert_eq!(
            image_args["process"]["args"],
            json!(["/bin/app", "--serve"])
        );

        let empty: [String; 0] = [];
        let spec = compose_oci_spec(
            &process,
            &user,
            OciProcessOverrides {
                command: Some(&empty),
                ..OciProcessOverrides::default()
            },
        );
        assert_eq!(spec["process"]["args"], json!(["/bin/app", "--serve"]));

        let replacement = vec!["/bin/override".to_owned()];
        let spec = compose_oci_spec(
            &process,
            &user,
            OciProcessOverrides {
                command: Some(&replacement),
                ..OciProcessOverrides::default()
            },
        );
        assert_eq!(spec["process"]["args"], json!(["/bin/override"]));

        let spec = compose_oci_spec(
            &ImageProcess::default(),
            &user,
            OciProcessOverrides::default(),
        );
        assert_eq!(spec["process"]["args"], json!(["/bin/sh"]));
    }

    #[test]
    fn numeric_identity_comes_from_the_resolved_image_user() {
        let process = ImageProcess {
            user: Some("missing".to_owned()),
            ..ImageProcess::default()
        };
        let user = ImageUser {
            uid: 1000,
            gid: 1001,
            additional_gids: vec![1002],
        };
        let spec = compose_oci_spec(&process, &user, OciProcessOverrides::default());
        assert_eq!(
            spec["process"]["user"],
            json!({"uid": 1000, "gid": 1001, "additionalGids": [1002]})
        );
    }

    #[test]
    fn working_directory_and_network_namespace_boundaries() {
        let user = ImageUser::default();
        let empty_directory = ImageProcess {
            working_dir: Some(String::new()),
            ..ImageProcess::default()
        };
        let spec = compose_oci_spec(&empty_directory, &user, OciProcessOverrides::default());
        assert_eq!(spec["process"]["cwd"], "/");

        let process = ImageProcess {
            working_dir: Some("/app".to_owned()),
            ..ImageProcess::default()
        };
        let spec = compose_oci_spec(&process, &user, OciProcessOverrides::default());
        assert_eq!(spec["process"]["cwd"], "/app");
        assert_eq!(spec["linux"]["namespaces"].as_array().unwrap().len(), 4);

        let spec = compose_oci_spec(
            &process,
            &user,
            OciProcessOverrides {
                network_namespace: Some("/run/netns/probe"),
                ..OciProcessOverrides::default()
            },
        );
        assert_eq!(
            spec["linux"]["namespaces"],
            json!([
                {"type": "mount"},
                {"type": "pid"},
                {"type": "ipc"},
                {"type": "uts"},
                {"type": "network", "path": "/run/netns/probe"}
            ])
        );

        let error = compose_oci_spec_any(
            &process,
            &user,
            OciProcessOverrides {
                network_namespace: Some(""),
                ..OciProcessOverrides::default()
            },
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn encodes_cgroup_placement_and_cpu_affinity() {
        let spec = compose_oci_spec(
            &ImageProcess::default(),
            &ImageUser::default(),
            OciProcessOverrides {
                cgroups_path: Some("user.slice:nanofaas:replica"),
                cpuset_cpus: Some("1,3-4"),
                ..OciProcessOverrides::default()
            },
        );
        assert_eq!(spec["linux"]["cgroupsPath"], "user.slice:nanofaas:replica");
        assert_eq!(
            spec["linux"]["resources"],
            json!({"cpu": {"cpus": "1,3-4"}})
        );
        assert_eq!(
            RuntimeOptions {
                systemd_cgroup: true,
                ..RuntimeOptions::default()
            }
            .to_any()
            .value,
            [0x48, 0x01]
        );
    }

    #[test]
    fn omitted_resource_settings_omit_the_resources_object() {
        let spec = compose_oci_spec(
            &ImageProcess::default(),
            &ImageUser::default(),
            OciProcessOverrides::default(),
        );
        let linux = spec["linux"].as_object().unwrap();
        assert!(!linux.contains_key("resources"));
        assert!(!linux.contains_key("cpu"));
        assert!(!linux.contains_key("memory"));
    }

    #[test]
    fn individual_resource_fields_serialize_without_empty_controllers() {
        let cases = [
            (
                OciResourceSettings {
                    cpu_shares: Some(1),
                    ..OciResourceSettings::default()
                },
                json!({"cpu": {"shares": 1}}),
            ),
            (
                OciResourceSettings {
                    cpu_quota: Some(150_000),
                    ..OciResourceSettings::default()
                },
                json!({"cpu": {"quota": 150_000, "period": 100_000}}),
            ),
            (
                OciResourceSettings {
                    memory_reservation: Some(268_435_456),
                    ..OciResourceSettings::default()
                },
                json!({"memory": {"reservation": 268_435_456}}),
            ),
            (
                OciResourceSettings {
                    memory_limit: Some(536_870_912),
                    ..OciResourceSettings::default()
                },
                json!({"memory": {"limit": 536_870_912}}),
            ),
        ];
        for (resources, expected) in cases {
            let spec = compose_oci_spec(
                &ImageProcess::default(),
                &ImageUser::default(),
                OciProcessOverrides {
                    resources,
                    ..OciProcessOverrides::default()
                },
            );
            assert_eq!(spec["linux"]["resources"], expected);
        }
    }

    #[test]
    fn combined_request_and_limit_resources_serialize_exact_integer_keys() {
        let overrides = OciProcessOverrides {
            resources: OciResourceSettings {
                cpu_shares: Some(2048),
                cpu_quota: Some(250_000),
                memory_reservation: Some(268_435_456),
                memory_limit: Some(536_870_912),
            },
            ..OciProcessOverrides::default()
        };
        let any = compose_oci_spec_any(&ImageProcess::default(), &ImageUser::default(), overrides)
            .unwrap();
        let spec: Value = serde_json::from_slice(&any.value).unwrap();
        assert_eq!(
            spec["linux"]["resources"],
            json!({
                "cpu": {"shares": 2048, "quota": 250_000, "period": 100_000},
                "memory": {"reservation": 268_435_456, "limit": 536_870_912}
            })
        );
    }
}
