//! Compose the OCI runtime document consumed by containerd.

use std::{io, path::Path};

use prost_types::Any;
use serde_json::{Value, json};

use crate::{ImageProcess, ImageUser};

/// containerd type URL for an OCI runtime specification document.
const OCI_SPEC_TYPE_URL: &str = "types.containerd.io/opencontainers/runtime-spec/1/Spec";

const BASE_ENVIRONMENT: [&str; 2] = [
    "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    "TERM=xterm",
];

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
        "mounts": [
            {"destination": "/proc", "type": "proc", "source": "proc"},
            {"destination": "/dev", "type": "tmpfs", "source": "tmpfs"},
        ],
        "linux": {"namespaces": namespaces},
    })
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
        assert_eq!(
            spec["mounts"],
            json!([
                {"destination": "/proc", "type": "proc", "source": "proc"},
                {"destination": "/dev", "type": "tmpfs", "source": "tmpfs"}
            ])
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
}
