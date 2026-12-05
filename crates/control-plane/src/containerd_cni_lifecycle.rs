//! Private network lifecycle for one catalog-owned containerd attempt.
//!
//! The caller owns the exact daemon namespace, container ID, random attempt
//! token, private state directory and the existing CNI settings. This module
//! derives the namespace path and receipt key from the attempt token alone, so
//! neither depends on the operator's CNI JSON. The 32 lowercase hex form is the
//! same representation the probe writes into the container metadata owner label.
//! CNI uses that token as its container ID so attempts in separate daemon
//! namespaces cannot share an IPAM allocation.
//!
//! `attach` persists the original conflist before creating the namespace or
//! running ADD, and persists the final ADD result before returning the task
//! address. A failed ADD keeps the last successful result when one exists and
//! leaves the receipt in place for caller-owned cleanup.
//!
//! `release` runs only after the caller has confirmed the task is absent. It
//! verifies the receipt identity, runs reverse-order DEL with the saved
//! conflist and result, releases the namespace, and only then removes the
//! receipt. A failed DEL or unmount leaves the receipt durable. Repeated
//! cleanup can succeed when the receipt and namespace path are both absent.
//!
//! Every receipt operation is blocking file work and runs on `spawn_blocking`.
//! The receipt store stays transport-independent; this module only supplies the
//! attempt identity derived from the caller's token.

use std::{
    fmt, io,
    net::IpAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use nanofaas_containerd_transport_probe::first_task_address;
use serde_json::Value;

use crate::containerd_cni::{CniError, CniNetwork, CniTarget};
use crate::containerd_cni_attachment::{
    CniAttachmentError, CniAttachmentRecord, CniAttachmentStore,
};

/// Caller-owned identity and settings for one attempt.
pub(crate) struct NetworkRequest<'a> {
    /// Exact containerd daemon namespace for the attempt.
    pub(crate) namespace: &'a str,
    pub(crate) container_id: &'a str,
    /// Random 16-byte attempt token shared with the container metadata label.
    pub(crate) token: [u8; 16],
    /// Private directory holding the attempt's namespace and scratch mount.
    pub(crate) state_directory: &'a Path,
    /// Private recovery storage selected by the CNI cache setting.
    pub(crate) receipt_directory: &'a Path,
    /// CNI plugin directory (`CNI_PATH`).
    pub(crate) plugin_directory: &'a Path,
    /// Operator configuration directory used to select the original conflist.
    pub(crate) config_directory: &'a Path,
    pub(crate) network_name: &'a str,
    pub(crate) interface: &'a str,
    pub(crate) timeout: Duration,
    pub(crate) max_conflist_bytes: usize,
    pub(crate) max_receipt_bytes: usize,
}

/// The owned network state returned after a successful ADD.
#[derive(Debug)]
pub(crate) struct AttachedNetwork {
    pub(crate) address: IpAddr,
    pub(crate) namespace_path: PathBuf,
}

#[derive(Debug)]
pub(crate) enum NetworkError {
    InvalidRequest(&'static str),
    Target(CniError),
    Configuration(CniError),
    Receipt(CniAttachmentError),
    Namespace(CniError),
    Add(CniError),
    /// ADD failed and the last successful plugin result could not be persisted.
    AddNotRecorded {
        add: CniError,
        receipt: CniAttachmentError,
    },
    Address(io::Error),
    NoAddress,
    NamespaceNotMounted,
    NamespaceWithoutReceipt,
    Del(CniError),
    Blocking(io::Error),
}

impl<'a> NetworkRequest<'a> {
    /// The receipt key and metadata owner label for this attempt.
    pub(crate) fn attempt_key(&self) -> String {
        format!("{:032x}", u128::from_be_bytes(self.token))
    }

    /// The attempt's private namespace path, derived from the same key.
    pub(crate) fn namespace_path(&self) -> PathBuf {
        self.state_directory
            .join(format!("{}.netns", self.attempt_key()))
    }

    fn target(&self, namespace_path: Option<PathBuf>) -> Result<CniTarget, NetworkError> {
        CniTarget::new(
            self.plugin_directory.to_path_buf(),
            namespace_path,
            self.attempt_key(),
            self.interface.to_owned(),
            self.timeout,
        )
        .map_err(NetworkError::Target)
    }

    fn validate(&self) -> Result<(), NetworkError> {
        if self.namespace.trim().is_empty() {
            return Err(NetworkError::InvalidRequest("daemon namespace is required"));
        }
        if self.container_id.trim().is_empty() {
            return Err(NetworkError::InvalidRequest("container ID is required"));
        }
        if !self.state_directory.is_absolute() {
            return Err(NetworkError::InvalidRequest(
                "state directory must be an absolute path",
            ));
        }
        if !self.receipt_directory.is_absolute() {
            return Err(NetworkError::InvalidRequest(
                "receipt directory must be an absolute path",
            ));
        }
        Ok(())
    }
}

/// Creates the namespace, attaches the network and returns the task address.
///
/// The caller must not expose the task for dispatch until this returns and the
/// final catalog commit succeeds.
pub(crate) async fn attach(request: &NetworkRequest<'_>) -> Result<AttachedNetwork, NetworkError> {
    request.validate()?;
    if request.network_name.trim().is_empty() {
        return Err(NetworkError::InvalidRequest("network name is required"));
    }
    if !request.config_directory.is_absolute() {
        return Err(NetworkError::InvalidRequest(
            "configuration directory must be an absolute path",
        ));
    }
    let namespace_path = request.namespace_path();
    // Validate the target before the first durable side effect.
    let target = request.target(Some(namespace_path.clone()))?;

    let network = load_configuration(request).await?;
    create_receipt(request, network.effective_conflist()).await?;

    target
        .create_namespace()
        .await
        .map_err(NetworkError::Namespace)?;

    match network.add(&target).await {
        Ok(result) => {
            let address = first_task_address(&result, &namespace_path, request.interface);
            record_result(request, result)
                .await
                .map_err(NetworkError::Receipt)?;
            let address = address
                .map_err(NetworkError::Address)?
                .ok_or(NetworkError::NoAddress)?;
            Ok(AttachedNetwork {
                address,
                namespace_path,
            })
        }
        Err(add) => {
            if let Some(last_result) = add.last_result().cloned()
                && let Err(receipt) = record_result(request, last_result).await
            {
                return Err(NetworkError::AddNotRecorded { add, receipt });
            }
            Err(NetworkError::Add(add))
        }
    }
}

/// Read the address of an owned, existing attachment from its durable receipt.
/// The operator's current network configuration is only needed for ADD.
pub(crate) async fn recover_address(request: &NetworkRequest<'_>) -> Result<IpAddr, NetworkError> {
    request.validate()?;
    let (record, _) = load_receipt(request).await?;
    let path = request.namespace_path();
    if !request
        .target(Some(path.clone()))?
        .namespace_mounted()
        .await
        .map_err(NetworkError::Namespace)?
    {
        return Err(NetworkError::NamespaceNotMounted);
    }
    let result = record.add_result.as_ref().ok_or(NetworkError::NoAddress)?;
    first_task_address(result, &path, request.interface)
        .map_err(NetworkError::Address)?
        .ok_or(NetworkError::NoAddress)
}

/// Releases one attempt's network after the caller has confirmed its task is
/// absent. The saved receipt is the only source for the DEL configuration.
pub(crate) async fn release(request: &NetworkRequest<'_>) -> Result<(), NetworkError> {
    request.validate()?;
    let namespace_path = request.namespace_path();

    let (record, network) = match load_receipt(request).await {
        Ok(receipt) => receipt,
        Err(NetworkError::Receipt(CniAttachmentError::Missing)) => {
            return match tokio::task::spawn_blocking(move || {
                std::fs::symlink_metadata(namespace_path)
            })
            .await
            .map_err(blocking)?
            {
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(NetworkError::Namespace(CniError::NamespaceIo(error))),
                Ok(_) => Err(NetworkError::NamespaceWithoutReceipt),
            };
        }
        Err(error) => return Err(error),
    };

    let target = request.target(Some(namespace_path))?;
    let without_namespace;
    let delete_target = if target
        .namespace_mounted()
        .await
        .map_err(NetworkError::Namespace)?
    {
        &target
    } else {
        without_namespace = request.target(None)?;
        &without_namespace
    };
    network
        .del(delete_target, record.add_result.as_ref())
        .await
        .map_err(NetworkError::Del)?;
    target
        .remove_namespace()
        .await
        .map_err(NetworkError::Namespace)?;
    remove_receipt(request).await
}

impl fmt::Display for NetworkError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest(reason) => {
                write!(out, "invalid containerd network request: {reason}")
            }
            Self::Target(error) => write!(out, "invalid CNI target ({error})"),
            Self::Configuration(error) => {
                write!(out, "cannot load the CNI configuration ({error})")
            }
            Self::Receipt(error) => write!(out, "CNI receipt operation failed ({error})"),
            Self::Namespace(error) => write!(out, "network namespace operation failed ({error})"),
            Self::Add(error) => write!(out, "CNI ADD failed ({error})"),
            Self::AddNotRecorded { add, receipt } => write!(
                out,
                "CNI ADD failed ({add}) and its last result could not be recorded ({receipt})"
            ),
            Self::Address(error) => write!(out, "invalid CNI address result ({error})"),
            Self::NoAddress => out.write_str("CNI ADD returned no task address"),
            Self::NamespaceNotMounted => out.write_str("the owned CNI namespace is not mounted"),
            Self::NamespaceWithoutReceipt => {
                out.write_str("CNI namespace path exists without an attachment receipt")
            }
            Self::Del(error) => write!(out, "CNI DEL failed ({error})"),
            Self::Blocking(error) => write!(out, "blocking CNI work failed ({error})"),
        }
    }
}

impl std::error::Error for NetworkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Target(error)
            | Self::Configuration(error)
            | Self::Namespace(error)
            | Self::Add(error)
            | Self::Del(error) => Some(error),
            Self::Receipt(error) => Some(error),
            Self::AddNotRecorded { receipt, .. } => Some(receipt),
            Self::Address(error) | Self::Blocking(error) => Some(error),
            Self::InvalidRequest(_)
            | Self::NoAddress
            | Self::NamespaceNotMounted
            | Self::NamespaceWithoutReceipt => None,
        }
    }
}

async fn load_configuration(request: &NetworkRequest<'_>) -> Result<CniNetwork, NetworkError> {
    let directory = request.config_directory.to_path_buf();
    let name = request.network_name.to_owned();
    let max_bytes = request.max_conflist_bytes;
    tokio::task::spawn_blocking(move || CniNetwork::from_directory(&directory, &name, max_bytes))
        .await
        .map_err(blocking)?
        .map_err(NetworkError::Configuration)
}

async fn create_receipt(request: &NetworkRequest<'_>, conflist: Value) -> Result<(), NetworkError> {
    let store = store(request);
    let state_directory = request.state_directory.to_path_buf();
    let key = request.attempt_key();
    let namespace = request.namespace.to_owned();
    let container_id = request.container_id.to_owned();
    tokio::task::spawn_blocking(move || {
        crate::atomic_file::create_private_dirs(&state_directory)
            .map_err(CniAttachmentError::NotCommitted)?;
        store.create(&key, &namespace, &container_id, conflist)
    })
    .await
    .map_err(|error| NetworkError::Receipt(uncertain_write(error)))?
    .map_err(NetworkError::Receipt)
}

async fn record_result(
    request: &NetworkRequest<'_>,
    result: Value,
) -> Result<(), CniAttachmentError> {
    let store = store(request);
    let key = request.attempt_key();
    let namespace = request.namespace.to_owned();
    let container_id = request.container_id.to_owned();
    tokio::task::spawn_blocking(move || {
        store.update_result(&key, &namespace, &container_id, result)
    })
    .await
    .map_err(uncertain_write)?
}

async fn load_receipt(
    request: &NetworkRequest<'_>,
) -> Result<(CniAttachmentRecord, CniNetwork), NetworkError> {
    let store = store(request);
    let key = request.attempt_key();
    let namespace = request.namespace.to_owned();
    let container_id = request.container_id.to_owned();
    tokio::task::spawn_blocking(move || {
        let record = store
            .read_owned(&key, &namespace, &container_id)
            .map_err(NetworkError::Receipt)?;
        let network = CniNetwork::from_json(
            &serde_json::to_vec(&record.conflist).expect("a JSON value serializes"),
        )
        .map_err(NetworkError::Configuration)?;
        Ok((record, network))
    })
    .await
    .map_err(blocking)?
}

async fn remove_receipt(request: &NetworkRequest<'_>) -> Result<(), NetworkError> {
    let store = store(request);
    let key = request.attempt_key();
    let namespace = request.namespace.to_owned();
    let container_id = request.container_id.to_owned();
    tokio::task::spawn_blocking(move || store.remove(&key, &namespace, &container_id))
        .await
        .map_err(|error| NetworkError::Receipt(uncertain_write(error)))?
        .map_err(NetworkError::Receipt)
}

fn store(request: &NetworkRequest<'_>) -> CniAttachmentStore {
    CniAttachmentStore::new(request.receipt_directory, request.max_receipt_bytes)
}

fn blocking(error: tokio::task::JoinError) -> NetworkError {
    NetworkError::Blocking(io::Error::other(error))
}

fn uncertain_write(error: tokio::task::JoinError) -> CniAttachmentError {
    CniAttachmentError::CommitUncertain(io::Error::other(error))
}
