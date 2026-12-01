use std::fmt;
use std::net::SocketAddr;

pub const DEFAULT_API_LISTEN: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8080);
pub const DEFAULT_MANAGEMENT_LISTEN: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8081);
pub const DEFAULT_MAX_FUNCTIONS: usize = 1024;
pub const DEFAULT_MAX_REGISTRY_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_MAX_REGISTRATION_BODY_BYTES: usize = 1024 * 1024;

/// Experimental control-plane configuration.
///
/// The limits are internal provisional bounds for the M1 slice, not Java
/// parity values. They are explicit so capacity behaviour is testable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub api_listen: SocketAddr,
    pub management_listen: SocketAddr,
    pub max_functions: usize,
    pub max_registry_bytes: usize,
    pub max_registration_body_bytes: usize,
    pub experimental_in_memory: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            api_listen: DEFAULT_API_LISTEN,
            management_listen: DEFAULT_MANAGEMENT_LISTEN,
            max_functions: DEFAULT_MAX_FUNCTIONS,
            max_registry_bytes: DEFAULT_MAX_REGISTRY_BYTES,
            max_registration_body_bytes: DEFAULT_MAX_REGISTRATION_BODY_BYTES,
            experimental_in_memory: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    MissingExperimentalFlag,
    InvalidLimit(&'static str),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingExperimentalFlag => {
                write!(formatter, "missing required flag --experimental-in-memory")
            }
            Self::InvalidLimit(name) => {
                write!(formatter, "invalid limit {name}: must be greater than zero")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !self.experimental_in_memory {
            return Err(ConfigError::MissingExperimentalFlag);
        }
        if self.max_functions == 0 {
            return Err(ConfigError::InvalidLimit("max_functions"));
        }
        if self.max_registry_bytes == 0 {
            return Err(ConfigError::InvalidLimit("max_registry_bytes"));
        }
        if self.max_registration_body_bytes == 0 {
            return Err(ConfigError::InvalidLimit("max_registration_body_bytes"));
        }
        Ok(())
    }
}
