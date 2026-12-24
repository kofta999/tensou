use crate::{
    CHUNK_SIZE, CONNECTION_CLOSED_CHECK_TIMEOUT_MS, MAX_CONCURRENT_STREAMS, MAX_REQUEST_SIZE,
    QUIC_ESTABLISH_CONN_TIMEOUT_SECS, QUIC_IDLE_TIMEOUT_SECS, QUIC_KEEP_ALIVE_INTERVAL_SECS,
    QUIC_RECEIVE_WINDOW, QUIC_STREAM_RECEIVE_WINDOW, REQUEST_READ_TIMEOUT_SECS, SERVER_PORT,
    SMALL_FILE_THRESHOLD, SMALL_FILES_CHANNEL_CAPACITY, SMALL_FILES_MAX_CONCURRENT_READS,
    SMALL_FILES_NETWORK_BUFFER_SIZE, protocol::TransferMode,
};
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(default)]
pub struct TransportConfig {
    /// Size of each large-file chunk in bytes (default: 4 MiB).
    /// Larger chunks reduce per-stream overhead; smaller chunks improve resume granularity.
    pub chunk_size: usize,

    /// Maximum allowed serialized handshake/manifest payload size in bytes (default: 64 MiB).
    pub max_request_size: usize,

    /// Maximum concurrent unidirectional QUIC streams per connection (default: 34:
    /// 1 small-file stream + 1 chunk-count header + up to 32 parallel chunk streams).
    pub max_concurrent_streams: u16,

    /// Timeout in seconds for establishing the initial QUIC handshake (default: 5s).
    pub quic_establish_conn_timeout_secs: u64,

    /// Timeout in seconds for reading the sender's initial TransferRequest (default: 10s).
    pub quic_request_read_timeout_secs: u64,

    /// Connection-wide QUIC receive flow-control window in bytes (default: 32 MiB).
    /// Shared across concurrent small-file and large-chunk streams.
    pub quic_receive_window: u32,

    /// Per-stream QUIC receive flow-control window in bytes (default: 5 MiB:
    /// 4 MiB chunk + headroom for headers).
    pub quic_stream_receive_window: u32,

    /// Files at or below this size in bytes are batched over the small-files stream
    /// instead of individual chunked streams (default: 64 KiB).
    pub small_file_threshold: u64,

    /// QUIC max idle timeout in seconds before dropping a stalled connection (default: 120s).
    /// Set high enough to tolerate receiver disk/AV scanning pauses.
    pub quic_idle_timeout_secs: u64,

    /// Interval in seconds for QUIC keep-alive packets while a peer is busy (default: 10s).
    pub quic_keep_alive_interval_secs: u64,

    /// Bounded channel capacity between small-file reader/network and writer tasks (default: 64).
    pub small_file_channel_capacity: usize,

    /// `BufReader` capacity in bytes when reading the incoming small-files stream (default: 1 MiB).
    pub small_files_network_buffer_size: usize,

    /// Maximum concurrent blocking `fs::read` tasks on the sender for small files (default: 16).
    pub small_files_max_concurrent_reads: usize,

    /// Grace window in milliseconds to wait for `connection.closed()` when classifying
    /// whether a receiver failure was caused by connection loss or an application error (default: 200ms).
    pub connection_closed_check_timeout_ms: u64,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            chunk_size: CHUNK_SIZE,
            max_request_size: MAX_REQUEST_SIZE,
            max_concurrent_streams: MAX_CONCURRENT_STREAMS,
            quic_establish_conn_timeout_secs: QUIC_ESTABLISH_CONN_TIMEOUT_SECS,
            quic_request_read_timeout_secs: REQUEST_READ_TIMEOUT_SECS,
            quic_receive_window: QUIC_RECEIVE_WINDOW,
            quic_stream_receive_window: QUIC_STREAM_RECEIVE_WINDOW,
            small_file_threshold: SMALL_FILE_THRESHOLD,
            quic_idle_timeout_secs: QUIC_IDLE_TIMEOUT_SECS,
            quic_keep_alive_interval_secs: QUIC_KEEP_ALIVE_INTERVAL_SECS,
            small_file_channel_capacity: SMALL_FILES_CHANNEL_CAPACITY,
            small_files_network_buffer_size: SMALL_FILES_NETWORK_BUFFER_SIZE,
            small_files_max_concurrent_reads: SMALL_FILES_MAX_CONCURRENT_READS,
            connection_closed_check_timeout_ms: CONNECTION_CLOSED_CHECK_TIMEOUT_MS,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Unique identifier for this device (generated on first run).
    /// Used in mDNS TXT records to prevent self-scanning / infinite loops.
    pub device_uuid: String,

    /// User-defined device alias (defaults to system hostname).
    pub display_name: String,

    /// The operating system of this device (e.g., "linux", "macos", "windows").
    /// Sent via discovery to allow the UI to display native OS icons next to receivers.
    pub os_type: String,

    /// Base target directory for receiving files.
    pub target_dir: PathBuf,

    /// How to handle file conflicts on the receiver side.
    pub transfer_mode: TransferMode,

    /// The port to bind for incoming QUIC connections (default: 6967).
    pub listen_port: u16,

    /// Whether to auto-accept incoming requests without consent
    pub auto_accept: bool,

    #[serde(default)]
    pub transport_config: TransportConfig,
}

impl Default for Config {
    fn default() -> Self {
        let os_type = std::env::consts::OS.to_string();
        let hostname = gethostname::gethostname()
            .into_string()
            .unwrap_or_else(|_| "Unknown Device".to_string());

        let target_dir = dirs::download_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("Tensou");

        Self {
            device_uuid: uuid::Uuid::new_v4().to_string(),
            display_name: hostname,
            os_type,
            target_dir,
            transfer_mode: TransferMode::Unique,
            listen_port: SERVER_PORT,
            auto_accept: false,
            transport_config: TransportConfig::default(),
        }
    }
}

impl Config {
    /// Returns the standard system path for Tensou's config (e.g., ~/.config/tensou/config.toml)
    pub fn config_path() -> Option<PathBuf> {
        if let Some(path) = std::env::var_os("TENSOU_CONFIG_PATH") {
            return Some(PathBuf::from(path));
        }
        dirs::config_dir().map(|path| path.join("tensou").join("config.toml"))
    }

    /// Load config from disk, or create and save defaults if it doesn't exist
    pub fn load_or_create() -> anyhow::Result<Self> {
        let Some(path) = Self::config_path() else {
            return Ok(Self::default());
        };

        match std::fs::read_to_string(&path) {
            Ok(content) => toml::from_str::<Config>(&content)
                .with_context(|| format!("Failed to parse config at {}", path.display())),

            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let default_config = Config::default();
                if let Err(e) = default_config.save() {
                    tracing::warn!("Failed to save default config to {}: {e}", path.display());
                }
                Ok(default_config)
            }

            Err(e) => {
                Err(e).with_context(|| format!("Failed to read config at {}", path.display()))
            }
        }
    }

    /// Serialize and write config back to disk
    pub fn save(&self) -> Result<(), std::io::Error> {
        if let Some(path) = Self::config_path() {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let toml_str = toml::to_string_pretty(self).map_err(std::io::Error::other)?;
            std::fs::write(path, toml_str)?;
        }
        Ok(())
    }
}
