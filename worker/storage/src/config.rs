use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZero;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

pub const QUEUES: u16 = 4;
pub const CONNECTIONS: usize = 4;
pub const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read the storage server's configuration {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("the storage server's configuration {path} is not valid")]
    Parse {
        path: PathBuf,
        #[source]
        source: virtax_program::telemetry::config::Unparsed,
    },
    #[error("an NGUID or host id is 32 hexadecimal digits, with or without dashes: {0:?}")]
    Identifier(String),
    #[error("the pool volume {0} is an NVMe namespace, so the configuration needs a [target]")]
    NoTarget(String),
    #[error("a chunk is a multiple of 4096 bytes: {0}")]
    Chunk(u64),
    #[error("invalid telemetry configuration: {0}")]
    Telemetry(#[from] virtax_program::telemetry::ConfigError),
    #[error(
        "push_before_stop_seconds is at most {most}, so that the push and the engine's own stop end within the {unit} seconds its unit gives it to stop: {0}",
        most = PUSH_BEFORE_STOP_MOST.as_secs(),
        unit = UNIT_STOPS_AT_MOST.as_secs()
    )]
    PushBeforeStop(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identifier(pub [u8; 16]);

impl TryFrom<&str> for Identifier {
    type Error = ConfigError;

    fn try_from(text: &str) -> Result<Self, ConfigError> {
        let digits: Vec<u8> = text.bytes().filter(|byte| *byte != b'-').collect();
        let bad = || ConfigError::Identifier(text.to_owned());
        let mut parsed = [0; 16];
        if digits.len() != 32 {
            return Err(bad());
        }
        for (byte, pair) in parsed.iter_mut().zip(digits.as_chunks::<2>().0) {
            let pair = std::str::from_utf8(pair).map_err(|_| bad())?;
            *byte = u8::from_str_radix(pair, 16).map_err(|_| bad())?;
        }
        Ok(Self(parsed))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub paths: Vec<SocketAddr>,
    pub subsystem: String,
    pub host_nqn: String,
    pub host_id: Identifier,
    pub connections: usize,
    pub timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolSource {
    Namespace { target: Target, nguid: Identifier },
    File { path: PathBuf, size: u64 },
}

/// How long a storage server told to stop pushes before it stops, unless
/// its configuration says otherwise.
const PUSH_BEFORE_STOP_SECONDS: u64 = 100;
/// The most a storage server may be set to push before it stops.
pub const PUSH_BEFORE_STOP_MOST: Duration = Duration::from_secs(100);
/// How long the storage server's unit gives it to stop
/// (`TimeoutStopSec` of virtax-storage.service).
pub const UNIT_STOPS_AT_MOST: Duration = Duration::from_secs(120);
/// What a stop takes past its push and its engine's stop: the server's own
/// ending.
const ENDING_MARGIN: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub node: String,
    pub local: PathBuf,
    pub chunk: u64,
    pub queues: NonZero<u16>,
    pub pools: BTreeMap<String, PoolSource>,
    pub telemetry: Option<virtax_program::telemetry::TelemetryConfig>,
    /// How long the storage server, told to stop, goes on pushing what was
    /// written into the pool before it stops; under the time its unit is
    /// given to stop.
    pub push_before_stop: Duration,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Written {
    node: String,
    local: PathBuf,
    chunk: Option<u64>,
    queues: Option<NonZero<u16>>,
    target: Option<WrittenTarget>,
    #[serde(default)]
    pools: BTreeMap<String, WrittenPool>,
    telemetry: Option<virtax_program::telemetry::TelemetryConfig>,
    push_before_stop_seconds: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WrittenTarget {
    paths: Vec<SocketAddr>,
    subsystem: String,
    host_nqn: String,
    host_id: String,
    connections: Option<NonZero<usize>>,
    timeout_seconds: Option<NonZero<u64>>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum WrittenPool {
    Namespace { nguid: String },
    File { file: PathBuf, size: u64 },
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse(&text).map_err(|error| match error {
            Parsed::Toml(source) => ConfigError::Parse {
                path: path.to_owned(),
                source,
            },
            Parsed::Config(error) => error,
        })
    }

    fn parse(text: &str) -> Result<Self, Parsed> {
        let written: Written = toml::from_str(text).map_err(|error| {
            Parsed::Toml(virtax_program::telemetry::config::Unparsed::new(
                error.message(),
                error.span(),
                text,
            ))
        })?;
        let target = written
            .target
            .map(|target| {
                Ok::<_, ConfigError>(Target {
                    paths: target.paths,
                    subsystem: target.subsystem,
                    host_nqn: target.host_nqn,
                    host_id: Identifier::try_from(target.host_id.as_str())?,
                    connections: target.connections.map_or(CONNECTIONS, NonZero::get),
                    timeout: target
                        .timeout_seconds
                        .map_or(TIMEOUT, |seconds| Duration::from_secs(seconds.get())),
                })
            })
            .transpose()?;
        let pools = written
            .pools
            .into_iter()
            .map(|(name, pool)| {
                let source = match pool {
                    WrittenPool::File { file, size } => PoolSource::File { path: file, size },
                    WrittenPool::Namespace { nguid } => PoolSource::Namespace {
                        target: target
                            .clone()
                            .ok_or_else(|| ConfigError::NoTarget(name.clone()))?,
                        nguid: Identifier::try_from(nguid.as_str())?,
                    },
                };
                Ok((name, source))
            })
            .collect::<Result<_, ConfigError>>()?;
        let chunk = written.chunk.unwrap_or(crate::engine::CHUNK);
        if chunk == 0 || !chunk.is_multiple_of(4096) {
            return Err(ConfigError::Chunk(chunk).into());
        }
        if let Some(telemetry) = &written.telemetry {
            virtax_program::telemetry::config::validate_config(telemetry)
                .map_err(ConfigError::Telemetry)?;
        }
        let push_before_stop = Duration::from_secs(
            written
                .push_before_stop_seconds
                .unwrap_or(PUSH_BEFORE_STOP_SECONDS),
        );
        if push_before_stop > PUSH_BEFORE_STOP_MOST {
            return Err(ConfigError::PushBeforeStop(push_before_stop.as_secs()).into());
        }
        Ok(Self {
            node: written.node,
            local: written.local,
            chunk,
            queues: written
                .queues
                .unwrap_or(NonZero::new(QUEUES).expect("the default is not zero")),
            pools,
            telemetry: written.telemetry,
            push_before_stop,
        })
    }

    /// How long the storage server, told to stop, may take before it ends
    /// itself: its push, its engine's stop, and its own ending. Within its
    /// unit's own time to stop, as the most push allowed makes sure.
    pub fn stopping_at_most(&self) -> Duration {
        self.push_before_stop.max(crate::blocks::SERVED)
            + crate::engine::STOP_WAITS_MOST
            + ENDING_MARGIN
    }

    /// The most a stop's own bounds add up to: the push, less the blocks'
    /// time it leaves for them, the blocks' stop, and the engine's stop. It
    /// is [`ENDING_MARGIN`] under [`Self::stopping_at_most`], whatever the push.
    pub fn stop_bounds(&self) -> Duration {
        self.push_before_stop.saturating_sub(crate::blocks::SERVED)
            + crate::blocks::SERVED
            + crate::engine::STOP_WAITS_MOST
    }
}

enum Parsed {
    Toml(virtax_program::telemetry::config::Unparsed),
    Config(ConfigError),
}

impl From<ConfigError> for Parsed {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_configuration_names_the_target_once_and_each_pool_volume() {
        let config = Config::parse(
            r#"
            node = "worker-0"
            local = "/var/lib/virtax/storage"
            chunk = 8388608

            [target]
            paths = ["10.0.0.1:4420", "10.0.0.2:4420"]
            subsystem = "nqn.2024-01.example:pool"
            host_nqn = "nqn.2014-08.example:host"
            host_id = "00000000-0000-4000-8000-000000000001"

            [pools.storage-2]
            nguid = "00000000-0000-4000-8000-0000000000bb"

            [pools.scratch]
            file = "/var/tmp/pool"
            size = 1073741824
            "#,
        )
        .unwrap_or_else(|_| panic!("the configuration is valid"));
        assert_eq!(config.chunk, 8 << 20);
        assert_eq!(config.queues.get(), QUEUES);
        let Some(PoolSource::Namespace { target, nguid }) = config.pools.get("storage-2") else {
            panic!("storage-2 is a namespace");
        };
        assert_eq!(target.paths.len(), 2);
        assert_eq!(target.connections, CONNECTIONS);
        assert_eq!(nguid.0[15], 0xbb);
        assert_eq!(target.host_id.0[15], 0x01);
        assert_eq!(
            config.pools.get("scratch"),
            Some(&PoolSource::File {
                path: PathBuf::from("/var/tmp/pool"),
                size: 1 << 30
            })
        );
    }

    #[test]
    fn a_namespace_without_a_target_is_refused() {
        let refused = Config::parse(
            r#"
            node = "worker-0"
            local = "/tmp/x"
            [pools.storage-2]
            nguid = "00000000-0000-4000-8000-0000000000bb"
            "#,
        );
        assert!(matches!(
            refused,
            Err(Parsed::Config(ConfigError::NoTarget(_)))
        ));
    }

    fn with_push(seconds: Option<u64>) -> Result<Config, Parsed> {
        let push = seconds.map_or(String::new(), |seconds| {
            format!("push_before_stop_seconds = {seconds}\n")
        });
        Config::parse(&format!("node = \"worker-0\"\nlocal = \"/tmp/x\"\n{push}"))
    }

    /// A stop's push, its engine's stop and its ending fit within the time
    /// the unit gives the storage server to stop, at the default and at the
    /// most allowed; more is refused, as the unit would cut it.
    #[test]
    fn a_stop_ends_within_its_units_time_and_a_longer_push_is_refused() {
        let default = with_push(None).unwrap_or_else(|_| panic!("valid"));
        assert_eq!(default.push_before_stop, Duration::from_secs(100));
        let most = with_push(Some(100)).unwrap_or_else(|_| panic!("valid"));
        for config in [&default, &most] {
            assert!(
                config.stopping_at_most() <= UNIT_STOPS_AT_MOST,
                "{:?}",
                config.stopping_at_most()
            );
        }
        for push in [None, Some(0), Some(1), Some(5), Some(30), Some(100)] {
            let config = with_push(push).unwrap_or_else(|_| panic!("valid"));
            assert!(
                config.stop_bounds() + ENDING_MARGIN <= config.stopping_at_most(),
                "push {push:?}: the stop's bounds {:?} leave its ending no margin under {:?}",
                config.stop_bounds(),
                config.stopping_at_most()
            );
        }
        assert!(with_push(Some(1)).is_ok());
        assert!(matches!(
            with_push(Some(101)),
            Err(Parsed::Config(ConfigError::PushBeforeStop(101)))
        ));
    }
}
