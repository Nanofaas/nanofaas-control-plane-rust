//! Kubernetes bootstrap source selection for tests and the optional provider.
//!
//! Builds an explicit native kube `Config` from caller-supplied paths. Each
//! selected kubeconfig is read once into an owned byte snapshot, decoded and
//! parsed with native `Kubeconfig::from_yaml` (multi-document first-wins), then
//! rebased with the same relative-path rules as `Kubeconfig::read_from`.
//! `Kubeconfig::merge` and `Config::from_custom_kubeconfig` remain native. It
//! does not run environment discovery, own a client, or implement credential
//! refresh. The selected context name is returned from the same merge so a
//! later refresh task can preserve Java's original-context behavior.
//!
//! D28 (approved 2026-12-04): a supplied CA bundle is the only trust source;
//! empty or malformed bundles fail during load. With no supplied bundle, native
//! platform verification remains. Trust roots are static snapshots: the CA is
//! loaded once into `Config.root_cert`, and `root_cert_file` is never set
//! because native kube's `ReloadingVerifier` would reread it periodically.
//! Strict PEM and DER validation reuses existing rustls facilities; there is no
//! custom parser or system-root merging.

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use kube::Config;
use kube::config::{AuthInfo, Cluster, KubeConfigOptions, Kubeconfig, KubeconfigError};
use secrecy::{ExposeSecret, SecretString};
use tokio_rustls::rustls::RootCertStore;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::pem::PemObject;

use crate::java_text::java_is_blank;
use crate::kubernetes_exec::{ExecError, ExecUpdate, execute};

/// Explicit source inputs. No environment or home-directory discovery.
pub(crate) struct BootstrapSources {
    /// Candidate kubeconfig paths in selection order.
    pub(crate) kubeconfig_paths: Vec<PathBuf>,
    /// Service-account token file, used only when no kubeconfig is selected.
    pub(crate) service_account_token_path: PathBuf,
    /// Service-account CA file, used only when no kubeconfig is selected.
    pub(crate) service_account_ca_path: PathBuf,
    /// Optional service-account namespace file for the fallback client namespace.
    pub(crate) service_account_namespace_path: Option<PathBuf>,
    /// Explicit context selection. Initial bootstrap passes `None` (D26);
    /// a later refresh passes the retained original selected context name.
    pub(crate) context: Option<String>,
    /// Service host/port override for the fallback endpoint. Both are required
    /// to replace `https://kubernetes.default.svc/`.
    pub(crate) host: Option<String>,
    pub(crate) port: Option<u16>,
}

/// A loaded native config plus the context identity that produced it.
#[derive(Debug)]
pub(crate) struct LoadedConfig {
    pub(crate) config: Config,
    /// Context selected by the same merge as `config`. `None` only on the
    /// service-account fallback. A later refresh must not overwrite the
    /// originally retained context identity with this reload result.
    pub(crate) selected_context: Option<String>,
}

/// Credential-only extraction outcome. Token bytes are kept as bytes so
/// callers can apply them without a string/JSON round trip.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum SourceCredential {
    Token(Vec<u8>),
    Empty,
    Unsupported(UnsupportedCredential),
}

/// Plugin/provider paths observed as unsupported for the private extractor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnsupportedCredential {
    AuthProvider,
    Exec,
}

impl fmt::Debug for SourceCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Token(_) => formatter.write_str("Token(<redacted>)"),
            Self::Empty => formatter.write_str("Empty"),
            Self::Unsupported(reason) => {
                formatter.debug_tuple("Unsupported").field(reason).finish()
            }
        }
    }
}

/// Loading errors. Client construction remains `kube::Error` at the existing
/// `SharedTokenClient` boundary; this type does not wrap a second client owner.
#[derive(Debug)]
pub(crate) enum BootstrapError {
    /// Selected nonempty kubeconfig failed native parse/merge/context/CA
    /// validation.
    Kubeconfig(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] KubeconfigError,
    ),
    /// Selected nonempty kubeconfig is whitespace-only. Native parsing would
    /// otherwise yield an empty Kubeconfig; Java fails on this input.
    WhitespaceOnlyKubeconfig(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] PathBuf,
    ),
    /// Supplied service host/port cannot form the fallback endpoint URI.
    ServiceAccountEndpoint(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        hyper::http::uri::InvalidUri,
    ),
    /// Selected service-account CA file is unreadable, empty or malformed.
    ServiceAccountCa {
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        path: PathBuf,
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        source: ServiceAccountCaError,
    },
    /// A supplied root bundle is empty or contains a certificate that is not a
    /// valid trust anchor.
    InvalidCaBundle(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] CaBundleError,
    ),
    /// The private exec executor failed with a redacted I/O category.
    Exec(ExecError),
}

impl fmt::Display for BootstrapError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for BootstrapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Exec(error) => Some(error),
            _ => None,
        }
    }
}

/// D28 root-bundle validation failure. No credential bytes are retained.
#[derive(Debug)]
pub(crate) enum CaBundleError {
    Empty,
    Pem(tokio_rustls::rustls::pki_types::pem::Error),
    Certificate(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        tokio_rustls::rustls::Error,
    ),
    Io(#[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] io::Error),
    Base64(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        base64::DecodeError,
    ),
}

/// Distinguishes an I/O failure from a PEM decoding failure in the selected
/// service-account CA.
#[derive(Debug)]
pub(crate) enum ServiceAccountCaError {
    Read(#[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] io::Error),
    Pem(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        tokio_rustls::rustls::pki_types::pem::Error,
    ),
}

fn explicit_context(sources: &BootstrapSources) -> Option<String> {
    // Java `Utils.isNotNullOrEmpty`: an empty override is absent.
    sources
        .context
        .as_ref()
        .filter(|name| !name.is_empty())
        .cloned()
}

fn resolve_selected_context(explicit: Option<String>, merged: &Kubeconfig) -> Option<String> {
    explicit.or_else(|| merged.current_context.clone())
}

fn select_and_merge(sources: &BootstrapSources) -> Result<Option<Kubeconfig>, BootstrapError> {
    let mut merged: Option<Kubeconfig> = None;
    for path in &sources.kubeconfig_paths {
        let Some(config) = select_kubeconfig_file(path)? else {
            continue;
        };
        merged = Some(match merged {
            Some(current) => current.merge(config).map_err(BootstrapError::Kubeconfig)?,
            None => config,
        });
    }
    Ok(merged)
}

pub(crate) async fn load(sources: &BootstrapSources) -> Result<LoadedConfig, BootstrapError> {
    let Some(merged) = select_and_merge(sources)? else {
        let mut config = Config::new(service_account_endpoint(
            sources.host.as_deref(),
            sources.port,
        )?);
        if let Some(namespace) =
            service_account_namespace(sources.service_account_namespace_path.as_deref())
        {
            config.default_namespace = namespace;
        }
        if let Some(token_file) = service_account_token(&sources.service_account_token_path) {
            config.auth_info.token_file = Some(token_file);
        }
        config.root_cert =
            validate_root_bundle(service_account_ca(&sources.service_account_ca_path)?)?;
        // Preserve Fabric8's static trust store: no periodic file reload.
        config.root_cert_file = None;
        return Ok(LoadedConfig {
            config,
            selected_context: None,
        });
    };

    let explicit = explicit_context(sources);
    let selected_context = resolve_selected_context(explicit.clone(), &merged);
    let options = KubeConfigOptions {
        context: explicit,
        cluster: None,
        user: None,
    };
    // Strictly parse the selected raw CA source before moving the merged
    // config. This avoids cloning the full kubeconfig and catches a truncated
    // or invalid-base64 trailing PEM block that the lenient native
    // `pem::parse_many` path may silently drop.
    let strict_bundle = kubeconfig_ca_bundle(&merged, selected_context.as_deref())?;
    let mut config = Config::from_custom_kubeconfig(merged, &options)
        .await
        .map_err(BootstrapError::Kubeconfig)?;
    config.root_cert = validate_root_bundle(strict_bundle)?;
    Ok(LoadedConfig {
        config,
        selected_context,
    })
}

/// Pure initial-auth helper for a service-account token snapshot that was
/// already read during bootstrap. It does not touch the filesystem.
pub(crate) fn credential_from_token_bytes(bytes: Vec<u8>) -> SourceCredential {
    if bytes.is_empty() {
        SourceCredential::Empty
    } else {
        SourceCredential::Token(bytes)
    }
}

/// Java Basic eligibility: both username and password must be nonempty.
/// This is distinct from reloaded effective-token extraction, which ignores
/// username/password.
pub(crate) fn java_basic_auth(auth_info: &AuthInfo) -> bool {
    auth_info
        .username
        .as_deref()
        .is_some_and(|username| !username.is_empty())
        && auth_info
            .password
            .as_ref()
            .is_some_and(|password| !password.expose_secret().is_empty())
}

/// Selects the user of the already-parsed selected context. The referenced
/// cluster is deliberately not looked up: Java merges auth without requiring a
/// live/reusable cluster, and the retained transport owns endpoint/TLS.
fn selected_auth_info<'a>(
    merged: &'a Kubeconfig,
    selected_context: &str,
) -> Result<Option<&'a AuthInfo>, BootstrapError> {
    let context = merged
        .contexts
        .iter()
        .find(|named| named.name == selected_context)
        .and_then(|named| named.context.as_ref())
        .ok_or_else(|| {
            BootstrapError::Kubeconfig(KubeconfigError::LoadContext(selected_context.to_string()))
        })?;
    let Some(user_name) = context.user.as_ref() else {
        return Ok(None);
    };
    Ok(merged
        .auth_infos
        .iter()
        .find(|named| &named.name == user_name)
        .and_then(|named| named.auth_info.as_ref()))
}

/// Fabric8-observed extraction. Kubeconfig `tokenFile` is ignored; Basic
/// fields are ignored here. After `resolve_selected_exec` has run, exec is
/// removed and the local AuthInfo carries the selected token/certificate.
/// An unresolved exec remains an explicit unsupported outcome rather than
/// silently choosing another credential.
pub(crate) fn credential_from_auth_info(auth_info: &AuthInfo) -> SourceCredential {
    let inline_token = auth_info
        .token
        .as_ref()
        .map(|token| token.expose_secret())
        .filter(|token| !token.is_empty());
    if let Some(token) = inline_token {
        if auth_info.exec.is_some() {
            return SourceCredential::Unsupported(UnsupportedCredential::Exec);
        }
        return SourceCredential::Token(token.as_bytes().to_vec());
    }
    if auth_info.auth_provider.is_some() {
        return SourceCredential::Unsupported(UnsupportedCredential::AuthProvider);
    }
    if auth_info.exec.is_some() {
        return SourceCredential::Unsupported(UnsupportedCredential::Exec);
    }
    SourceCredential::Empty
}

/// Resolve the selected exec command directly into a local AuthInfo snapshot.
/// The original inline-empty/provider condition is inspected once. In the
/// provider branch, exec is cleared but not run and the provider remains for
/// explicit unsupported classification (Basic callers may clear it). Otherwise
/// the ignored provider is cleared before the exec result is applied. Token
/// output replaces the inline token (including an empty token, which clears the
/// fallback); certificate output is base64-encoded into AuthInfo data and leaves
/// the inline fallback untouched; Unchanged leaves fallback untouched. Exec is
/// always removed so native kube cannot execute it a second time.
pub(crate) async fn resolve_selected_exec(auth_info: &mut AuthInfo) -> Result<(), BootstrapError> {
    let inline_empty = auth_info
        .token
        .as_ref()
        .is_none_or(|token| token.expose_secret().is_empty());
    let provider_branch = inline_empty && auth_info.auth_provider.is_some();
    let exec = auth_info.exec.take();
    if provider_branch {
        return Ok(());
    }
    auth_info.auth_provider = None;
    let Some(exec) = exec else {
        return Ok(());
    };
    match execute(&exec).await.map_err(BootstrapError::Exec)? {
        ExecUpdate::Unchanged => {}
        ExecUpdate::Token(token) => {
            auth_info.token = Some(SecretString::from(token));
        }
        ExecUpdate::Certificate {
            client_certificate_data,
            client_key_data,
        } => {
            auth_info.client_certificate_data = Some(
                base64::engine::general_purpose::STANDARD
                    .encode(client_certificate_data.as_bytes()),
            );
            auth_info.client_key_data = Some(SecretString::from(
                base64::engine::general_purpose::STANDARD.encode(client_key_data.as_bytes()),
            ));
        }
    }
    Ok(())
}

/// Pure extraction over an already-parsed kubeconfig snapshot. It never reads
/// CA/client-key/token files and never validates the cluster. Exec must already
/// have been resolved by `resolve_selected_exec` when this is used for a
/// selected source; otherwise it remains a typed unsupported path.
#[cfg(test)]
pub(crate) fn extract_kubeconfig_credential(
    merged: &Kubeconfig,
    selected_context: &str,
) -> Result<SourceCredential, BootstrapError> {
    let Some(auth_info) = selected_auth_info(merged, selected_context)? else {
        return Ok(SourceCredential::Empty);
    };
    Ok(credential_from_auth_info(auth_info))
}

fn read_service_account_token(path: &Path) -> Option<Vec<u8>> {
    let metadata = fs::metadata(path).ok()?;
    if !metadata.is_file() {
        return None;
    }
    fs::read(path).ok()
}

pub(crate) fn service_account_credential(path: &Path) -> SourceCredential {
    read_service_account_token(path).map_or(SourceCredential::Empty, credential_from_token_bytes)
}

/// Credential-only reload: shares file selection/merge/context resolution with
/// `load`, but never constructs a `Config`, reads CA/client-key material, or
/// validates the cluster. It reads only the selected kubeconfig snapshot(s) and
/// the service-account token source. The selected AuthInfo is cloned and the
/// merged snapshot dropped before awaiting exec.
pub(crate) async fn load_credential(
    sources: &BootstrapSources,
) -> Result<SourceCredential, BootstrapError> {
    let Some(merged) = select_and_merge(sources)? else {
        return Ok(service_account_credential(
            &sources.service_account_token_path,
        ));
    };
    let selected_context = resolve_selected_context(explicit_context(sources), &merged)
        .ok_or_else(|| BootstrapError::Kubeconfig(KubeconfigError::CurrentContextNotSet))?;
    let auth_info = selected_auth_info(&merged, &selected_context)?.cloned();
    drop(merged);
    let Some(mut auth_info) = auth_info else {
        return Ok(SourceCredential::Empty);
    };
    resolve_selected_exec(&mut auth_info).await?;
    Ok(credential_from_auth_info(&auth_info))
}

/// Provider resource namespace, independent of the client config namespace.
///
/// Mirrors Java `KubernetesResourceManager.resolveNamespace`: the first
/// non-Java-blank configured value wins, then `POD_NAMESPACE`, then `default`.
/// The supplied value is returned raw, without trimming.
pub(crate) fn resolve_provider_namespace(
    configured: Option<&str>,
    pod_namespace: Option<&str>,
) -> String {
    match configured {
        Some(value) if !java_is_blank(value) => value.to_string(),
        _ => match pod_namespace {
            Some(value) if !java_is_blank(value) => value.to_string(),
            _ => "default".to_string(),
        },
    }
}

/// Shared D28 validation: `None` keeps native platform verification; a supplied
/// bundle must be nonempty and every certificate must be a valid trust anchor.
fn validate_root_bundle(
    bundle: Option<Vec<Vec<u8>>>,
) -> Result<Option<Vec<Vec<u8>>>, BootstrapError> {
    let Some(certificates) = bundle else {
        return Ok(None);
    };
    validate_certificates(&certificates)?;
    Ok(Some(certificates))
}

fn validate_certificates(certificates: &[Vec<u8>]) -> Result<(), BootstrapError> {
    if certificates.is_empty() {
        return Err(BootstrapError::InvalidCaBundle(CaBundleError::Empty));
    }
    let mut store = RootCertStore::empty();
    for certificate in certificates {
        store
            .add(CertificateDer::from(certificate.as_slice()))
            .map_err(|error| BootstrapError::InvalidCaBundle(CaBundleError::Certificate(error)))?;
    }
    Ok(())
}

/// Strictly re-parses the selected kubeconfig CA source. Data overrides the
/// file path, matching native kubeconfig precedence. Context and cluster
/// selection use the same names later passed to native conversion.
fn kubeconfig_ca_bundle(
    merged: &Kubeconfig,
    selected_context: Option<&str>,
) -> Result<Option<Vec<Vec<u8>>>, BootstrapError> {
    let Some(selected_context) = selected_context else {
        return Ok(None);
    };
    let cluster = selected_cluster(merged, selected_context)?;
    let bytes = if let Some(data) = &cluster.certificate_authority_data {
        base64::engine::general_purpose::STANDARD
            .decode(data)
            .map_err(|error| BootstrapError::InvalidCaBundle(CaBundleError::Base64(error)))?
    } else if let Some(path) = &cluster.certificate_authority {
        fs::read(path).map_err(|error| BootstrapError::InvalidCaBundle(CaBundleError::Io(error)))?
    } else {
        return Ok(None);
    };
    strict_certificates(&bytes)
        .map(Some)
        .map_err(BootstrapError::InvalidCaBundle)
}

/// Uses the existing rustls `PemObject` parser. Unlike the lenient native
/// `pem::parse_many` path, it reports a missing END marker and invalid base64
/// instead of silently dropping an incomplete trailing block.
fn strict_certificates(bytes: &[u8]) -> Result<Vec<Vec<u8>>, CaBundleError> {
    let mut certificates = Vec::new();
    for certificate in CertificateDer::pem_slice_iter(bytes) {
        let certificate = certificate.map_err(CaBundleError::Pem)?;
        certificates.push(certificate.as_ref().to_vec());
    }
    if certificates.is_empty() {
        return Err(CaBundleError::Empty);
    }
    Ok(certificates)
}

fn selected_cluster<'a>(
    merged: &'a Kubeconfig,
    selected_context: &str,
) -> Result<&'a Cluster, BootstrapError> {
    let context = merged
        .contexts
        .iter()
        .find(|named| named.name == selected_context)
        .and_then(|named| named.context.as_ref())
        .ok_or_else(|| {
            BootstrapError::Kubeconfig(KubeconfigError::LoadContext(selected_context.to_string()))
        })?;
    merged
        .clusters
        .iter()
        .find(|named| named.name == context.cluster)
        .and_then(|named| named.cluster.as_ref())
        .ok_or_else(|| {
            BootstrapError::Kubeconfig(KubeconfigError::LoadClusterOfContext(
                context.cluster.clone(),
            ))
        })
}

fn select_kubeconfig_file(path: &Path) -> Result<Option<Kubeconfig>, BootstrapError> {
    let Ok(metadata) = fs::metadata(path) else {
        return Ok(None);
    };
    if !metadata.is_file() {
        return Ok(None);
    }
    let Ok(bytes) = fs::read(path) else {
        return Ok(None);
    };
    if bytes.is_empty() {
        return Ok(None);
    }
    parse_kubeconfig_snapshot(&bytes, path).map(Some)
}

/// Parses one already-captured kubeconfig byte snapshot. No path is reopened,
/// so a concurrent replacement cannot change the parsed bytes. Relative file
/// references are rebased against `source_path` exactly like native
/// `Kubeconfig::read_from`; YAML parsing and multi-document first-wins merging
/// remain native `Kubeconfig::from_yaml`.
pub(crate) fn parse_kubeconfig_snapshot(
    bytes: &[u8],
    source_path: &Path,
) -> Result<Kubeconfig, BootstrapError> {
    let text = decode_kubeconfig_bytes(bytes, source_path)?;
    // Preserve the existing selection rule: only plain UTF-8 whitespace is
    // classified as an invalid selected file. BOM-prefixed empty input follows
    // native `read_from` and yields an empty kubeconfig.
    if !has_unicode_bom(bytes) && java_is_blank(&text) {
        return Err(BootstrapError::WhitespaceOnlyKubeconfig(
            source_path.to_path_buf(),
        ));
    }
    let mut config = Kubeconfig::from_yaml(&text).map_err(BootstrapError::Kubeconfig)?;
    rebase_relative_paths(&mut config, source_path);
    Ok(config)
}

/// Decodes the same UTF-8/UTF-16 forms native `read_path` accepts, but rejects
/// odd UTF-16 lengths and invalid code units as path-bearing errors instead of
/// panicking.
fn decode_kubeconfig_bytes(bytes: &[u8], path: &Path) -> Result<String, BootstrapError> {
    match bytes {
        [0xFF, 0xFE, rest @ ..] => decode_utf16(rest, true, path),
        [0xFE, 0xFF, rest @ ..] => decode_utf16(rest, false, path),
        [0xEF, 0xBB, 0xBF, rest @ ..] => String::from_utf8(rest.to_vec())
            .map_err(|_| read_config_error(path, "Invalid UTF-8 BOM")),
        _ => {
            String::from_utf8(bytes.to_vec()).map_err(|_| read_config_error(path, "Invalid UTF-8"))
        }
    }
}

fn decode_utf16(rest: &[u8], little_endian: bool, path: &Path) -> Result<String, BootstrapError> {
    if !rest.len().is_multiple_of(2) {
        return Err(read_config_error(path, "odd-length UTF-16 BOM data"));
    }
    let units = rest
        .as_chunks::<2>()
        .0
        .iter()
        .map(|chunk| {
            if little_endian {
                u16::from_le_bytes(*chunk)
            } else {
                u16::from_be_bytes(*chunk)
            }
        })
        .collect::<Vec<_>>();
    String::from_utf16(&units).map_err(|_| {
        read_config_error(
            path,
            if little_endian {
                "Invalid UTF-16 LE"
            } else {
                "Invalid UTF-16 BE"
            },
        )
    })
}

fn read_config_error(path: &Path, message: &str) -> BootstrapError {
    BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(
        io::Error::new(io::ErrorKind::InvalidData, message),
        path.to_path_buf(),
    ))
}

fn has_unicode_bom(bytes: &[u8]) -> bool {
    matches!(
        bytes,
        [0xFF, 0xFE, ..] | [0xFE, 0xFF, ..] | [0xEF, 0xBB, 0xBF, ..]
    )
}

/// Mirrors native `Kubeconfig::read_from` path rebasing after parsing the
/// captured bytes. Bare exec commands (no separator) and absolute paths remain
/// untouched.
fn rebase_relative_paths(config: &mut Kubeconfig, source_path: &Path) {
    let Some(dir) = source_path.parent() else {
        return;
    };
    for named in &mut config.clusters {
        if let Some(cluster) = &mut named.cluster {
            rebase_field(&mut cluster.certificate_authority, dir);
        }
    }
    for named in &mut config.auth_infos {
        if let Some(auth_info) = &mut named.auth_info {
            rebase_field(&mut auth_info.client_certificate, dir);
            rebase_field(&mut auth_info.client_key, dir);
            rebase_field(&mut auth_info.token_file, dir);
            if let Some(exec) = &mut auth_info.exec {
                let replacement = exec
                    .command
                    .as_deref()
                    .filter(|command| command.contains(std::path::MAIN_SEPARATOR))
                    .and_then(|command| to_absolute(dir, command));
                if let Some(absolute) = replacement {
                    exec.command = Some(absolute);
                }
            }
        }
    }
}

fn rebase_field(field: &mut Option<String>, dir: &Path) {
    let replacement = field.as_deref().and_then(|path| to_absolute(dir, path));
    if let Some(absolute) = replacement {
        *field = Some(absolute);
    }
}

fn to_absolute(dir: &Path, file: &str) -> Option<String> {
    let path = Path::new(file);
    if path.is_relative() {
        dir.join(path).to_str().map(str::to_owned)
    } else {
        None
    }
}

fn service_account_endpoint(
    host: Option<&str>,
    port: Option<u16>,
) -> Result<hyper::Uri, BootstrapError> {
    let (Some(host), Some(port)) = (host, port) else {
        return Ok(hyper::Uri::from_static("https://kubernetes.default.svc/"));
    };
    // Bracket IPv6 hosts; leave already-bracketed inputs unchanged.
    let authority = if host.contains(':') && !(host.starts_with('[') && host.ends_with(']')) {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    format!("https://{authority}/")
        .parse()
        .map_err(BootstrapError::ServiceAccountEndpoint)
}

fn service_account_namespace(path: Option<&Path>) -> Option<String> {
    let path = path?;
    let metadata = fs::metadata(path).ok()?;
    if !metadata.is_file() {
        return None;
    }
    let bytes = fs::read(path).ok()?;
    let text = String::from_utf8(bytes).ok()?;
    // Java removes the platform line separator; on this platform that is `\n`.
    Some(text.replace('\n', ""))
}

fn service_account_token(path: &Path) -> Option<String> {
    let bytes = read_service_account_token(path)?;
    // Java sends Authorization only for a nonempty token. An empty readable
    // file leaves initial auth absent; the future source-refresh owner still
    // has the original path from `BootstrapSources`.
    if bytes.is_empty() {
        return None;
    }
    // A nonempty readable token file is exposed as a reloadable file source.
    // The existing SharedTokenClient owns any 401 reread and reads the bytes
    // unchanged.
    Some(path.to_string_lossy().into_owned())
}

/// Documented product inputs for the optional provider. This adapter owns only
/// the environment/home/service-account selection that Java's
/// `KubernetesClientConfig` performs through Fabric8 autoconfiguration:
///
/// - `KUBECONFIG` is a path list (colon on Unix, semicolon on Windows). When it
///   is absent or empty, `$HOME/.kube/config` is the candidate. Missing,
///   non-regular, unreadable and byte-empty candidates fall through exactly as
///   the bootstrap loader already specifies.
/// - In-cluster fallback uses the fixed ServiceAccount token/CA/namespace
///   files; `KUBERNETES_SERVICE_HOST`/`KUBERNETES_SERVICE_PORT` override the
///   default `https://kubernetes.default.svc/` endpoint only as a pair.
/// - `POD_NAMESPACE` supplies the provider resource namespace only when the
///   configured `nanofaas.k8s.namespace` is absent or blank.
///
/// It does not read arbitrary properties or implement OIDC/auth-provider
/// discovery; unsupported kubeconfig credential modes still fail explicitly in
/// the accepted bootstrap/client path.
pub(crate) struct ProviderEnvironment {
    pub(crate) kubeconfig_paths: Vec<PathBuf>,
    pub(crate) service_account_token_path: PathBuf,
    pub(crate) service_account_ca_path: PathBuf,
    pub(crate) service_account_namespace_path: Option<PathBuf>,
    pub(crate) host: Option<String>,
    pub(crate) port: Option<u16>,
    pub(crate) pod_namespace: Option<String>,
}

/// Environment capture failure. Only a malformed in-cluster port is rejected;
/// absent files remain the documented service-account fallback.
#[derive(Debug)]
pub(crate) enum ProviderEnvironmentError {
    InvalidServicePort(String),
}

impl fmt::Display for ProviderEnvironmentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidServicePort(value) => write!(
                formatter,
                "KUBERNETES_SERVICE_PORT is not a valid u16 port: {value}"
            ),
        }
    }
}

impl std::error::Error for ProviderEnvironmentError {}

const SERVICE_ACCOUNT_DIR: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

impl ProviderEnvironment {
    /// Captures only the five documented process inputs. No other environment
    /// or home-directory value is copied or consulted. Path lists keep their
    /// native OS representation via `var_os`/`split_paths`.
    #[cfg(all(feature = "k8s-deployment-provider", not(test)))]
    pub(crate) fn current() -> Result<Self, ProviderEnvironmentError> {
        Self::from_lookup(|key| std::env::var_os(key))
    }

    #[cfg(test)]
    pub(crate) fn from_pairs(pairs: &[(&str, &str)]) -> Result<Self, ProviderEnvironmentError> {
        Self::from_lookup(|key| {
            pairs
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| std::ffi::OsString::from(*value))
        })
    }

    /// One selection algorithm for the real process environment and the
    /// synthetic test lookup. Values are OS strings so path-list splitting is
    /// identical on every platform.
    fn from_lookup<F>(lookup: F) -> Result<Self, ProviderEnvironmentError>
    where
        F: Fn(&str) -> Option<std::ffi::OsString>,
    {
        let kubeconfig_paths = match lookup("KUBECONFIG").filter(|value| !value.is_empty()) {
            Some(list) => std::env::split_paths(&list).collect(),
            None => lookup("HOME")
                .filter(|home| !home.is_empty())
                .map(|home| vec![PathBuf::from(home).join(".kube/config")])
                .unwrap_or_default(),
        };
        let host = lookup("KUBERNETES_SERVICE_HOST")
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string_lossy().into_owned());
        let port = lookup("KUBERNETES_SERVICE_PORT")
            .filter(|value| !value.is_empty())
            .map(|value| {
                let value = value.to_string_lossy();
                value
                    .parse::<u16>()
                    .map_err(|_| ProviderEnvironmentError::InvalidServicePort(value.into_owned()))
            })
            .transpose()?;
        let pod_namespace = lookup("POD_NAMESPACE")
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string_lossy().into_owned());
        let service_account_dir = Path::new(SERVICE_ACCOUNT_DIR);
        Ok(Self {
            kubeconfig_paths,
            service_account_token_path: service_account_dir.join("token"),
            service_account_ca_path: service_account_dir.join("ca.crt"),
            service_account_namespace_path: Some(service_account_dir.join("namespace")),
            host,
            port,
            pod_namespace,
        })
    }

    /// Builds the explicit loader input; initial bootstrap selects no explicit
    /// context (D26).
    pub(crate) fn bootstrap_sources(&self) -> BootstrapSources {
        BootstrapSources {
            kubeconfig_paths: self.kubeconfig_paths.clone(),
            service_account_token_path: self.service_account_token_path.clone(),
            service_account_ca_path: self.service_account_ca_path.clone(),
            service_account_namespace_path: self.service_account_namespace_path.clone(),
            context: None,
            host: self.host.clone(),
            port: self.port,
        }
    }

    /// Provider resource namespace, distinct from the kube client context
    /// namespace. The configured value wins when non-blank; the raw value is
    /// preserved without trimming.
    pub(crate) fn provider_namespace(&self, configured: Option<&str>) -> String {
        resolve_provider_namespace(configured, self.pod_namespace.as_deref())
    }
}

fn service_account_ca(path: &Path) -> Result<Option<Vec<Vec<u8>>>, BootstrapError> {
    let Ok(metadata) = fs::metadata(path) else {
        return Ok(None);
    };
    if !metadata.is_file() {
        return Ok(None);
    }
    let bytes = fs::read(path).map_err(|source| BootstrapError::ServiceAccountCa {
        path: path.to_path_buf(),
        source: ServiceAccountCaError::Read(source),
    })?;
    // Reuse the same strict PEM parser as the kubeconfig path; keep the
    // path-bearing SA error for unreadable and malformed SA files.
    let certificates = strict_certificates(&bytes).map_err(|error| match error {
        CaBundleError::Pem(source) => BootstrapError::ServiceAccountCa {
            path: path.to_path_buf(),
            source: ServiceAccountCaError::Pem(source),
        },
        CaBundleError::Empty => BootstrapError::ServiceAccountCa {
            path: path.to_path_buf(),
            source: ServiceAccountCaError::Pem(
                tokio_rustls::rustls::pki_types::pem::Error::NoItemsFound,
            ),
        },
        other => BootstrapError::InvalidCaBundle(other),
    })?;
    Ok(Some(certificates))
}

#[cfg(test)]
mod environment_tests {
    use super::*;

    #[test]
    fn kubeconfig_selection_follows_kubeconfig_then_home_then_empty() {
        // Build the platform-native path list so the same split_paths algorithm
        // is exercised on Unix and Windows.
        let kubeconfig = std::env::join_paths([Path::new("/tmp/a"), Path::new("/tmp/b")])
            .expect("join kubeconfig paths");
        let kubeconfig = kubeconfig.to_string_lossy();
        let from_env = ProviderEnvironment::from_pairs(&[
            ("KUBECONFIG", kubeconfig.as_ref()),
            ("HOME", "/home/ignored"),
        ])
        .unwrap();
        assert_eq!(
            from_env.kubeconfig_paths,
            [PathBuf::from("/tmp/a"), PathBuf::from("/tmp/b")]
        );

        let from_home = ProviderEnvironment::from_pairs(&[("HOME", "/home/example")]).unwrap();
        assert_eq!(
            from_home.kubeconfig_paths,
            [PathBuf::from("/home/example/.kube/config")]
        );

        let empty_kubeconfig =
            ProviderEnvironment::from_pairs(&[("KUBECONFIG", ""), ("HOME", "/home/example")])
                .unwrap();
        assert_eq!(
            empty_kubeconfig.kubeconfig_paths,
            [PathBuf::from("/home/example/.kube/config")]
        );

        let absent = ProviderEnvironment::from_pairs(&[]).unwrap();
        assert!(absent.kubeconfig_paths.is_empty());
    }

    #[test]
    fn provider_namespace_preserves_raw_configured_then_pod_then_default() {
        let environment = ProviderEnvironment::from_pairs(&[("POD_NAMESPACE", "pod-ns")]).unwrap();
        assert_eq!(
            environment.provider_namespace(Some(" configured ")),
            " configured "
        );
        assert_eq!(environment.provider_namespace(Some("  ")), "pod-ns");
        assert_eq!(environment.provider_namespace(None), "pod-ns");
        let no_pod = ProviderEnvironment::from_pairs(&[]).unwrap();
        assert_eq!(no_pod.provider_namespace(None), "default");
        assert_eq!(no_pod.provider_namespace(Some("")), "default");
    }

    #[test]
    fn service_account_paths_and_in_cluster_endpoint_are_documented_inputs() {
        let environment = ProviderEnvironment::from_pairs(&[
            ("KUBERNETES_SERVICE_HOST", "10.0.0.1"),
            ("KUBERNETES_SERVICE_PORT", "443"),
        ])
        .unwrap();
        assert_eq!(
            environment.service_account_token_path,
            Path::new(SERVICE_ACCOUNT_DIR).join("token")
        );
        assert_eq!(
            environment.service_account_ca_path,
            Path::new(SERVICE_ACCOUNT_DIR).join("ca.crt")
        );
        assert_eq!(environment.host.as_deref(), Some("10.0.0.1"));
        assert_eq!(environment.port, Some(443));
        let sources = environment.bootstrap_sources();
        assert_eq!(sources.host.as_deref(), Some("10.0.0.1"));
        assert_eq!(sources.port, Some(443));
        assert!(sources.context.is_none());

        let invalid = ProviderEnvironment::from_pairs(&[("KUBERNETES_SERVICE_PORT", "not-a-port")]);
        assert!(matches!(
            invalid,
            Err(ProviderEnvironmentError::InvalidServicePort(value))
                if value == "not-a-port"
        ));
    }
}
