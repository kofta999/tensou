pub const SERVER_PORT: u16 = 6967;
pub const CHUNK_SIZE: usize = 4 * 1024 * 1024;
pub const MAX_REQUEST_SIZE: usize = 64 * 1024 * 1024;
pub const MAX_CONCURRENT_STREAMS: u16 = 34;
pub const SERVICE_TYPE: &str = "_tensou._udp.local.";
pub const STAGING_DIR_NAME: &str = ".tensou";
pub const QUIC_ESTABLISH_CONN_TIMEOUT_SECS: u64 = 5;
pub const REQUEST_READ_TIMEOUT_SECS: u64 = 10;
pub const SMALL_FILE_THRESHOLD: u64 = 64 * 1024;
pub const SMALL_FILES_CHANNEL_CAPACITY: usize = 64;
pub const SMALL_FILES_NETWORK_BUFFER_SIZE: usize = 1024 * 1024; // 1 MB
pub const SMALL_FILES_MAX_CONCURRENT_READS: usize = 16;
pub const CONNECTION_CLOSED_CHECK_TIMEOUT_MS: u64 = 200;
/// Size + Modified
pub const STATE_HEADER_LEN: usize = 16;

// Connection-wide flow-control window (32 MiB) shared across concurrent small-file
// and large-chunk streams so a backed-up small-file writer doesn't starve large chunks.
pub const QUIC_RECEIVE_WINDOW: u32 = 32 * 1024 * 1024;

// 5 MB (CHUNK_SIZE + extra 1 MB for headers etc)
pub const QUIC_STREAM_RECEIVE_WINDOW: u32 = 5 * 1024 * 1024;

// Tolerate receiver-side pauses (e.g. antivirus scanning bursts on Windows)
// instead of dying on Quinn's short default idle timeout and forcing a full
// resync. Keep-alive packets also reset the idle timer while a peer is alive
// but momentarily not reading (disk stalls, GC, AV scans, ...).
pub const QUIC_IDLE_TIMEOUT_SECS: u64 = 120;
pub const QUIC_KEEP_ALIVE_INTERVAL_SECS: u64 = 10;

pub type FileId = usize;
pub type TransferId = u32;
pub type ChunkIndex = u64;

static TRANSPORT: std::sync::OnceLock<config::TransportConfig> = std::sync::OnceLock::new();

/// Initialize the process-wide transport configuration (first call wins).
pub fn init_transport(cfg: config::TransportConfig) {
    if TRANSPORT.set(cfg).is_err() {
        tracing::warn!("transport config already initialized; ignoring later config");
    }
}

/// Returns the active transport configuration, falling back to `TransportConfig::default()`.
pub fn transport() -> &'static config::TransportConfig {
    TRANSPORT.get_or_init(config::TransportConfig::default)
}

pub mod config;
pub mod crypto;
pub mod discovery;
pub mod disk;
pub mod net;
pub mod protocol;
pub mod util;
