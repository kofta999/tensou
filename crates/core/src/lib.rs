pub const SERVER_PORT: u16 = 6967;
pub const CHUNK_SIZE: u32 = 4 * 1024 * 1024;
pub const MAX_REQUEST_SIZE: u64 = 64 * 1024 * 1024;
pub const MAX_CONCURRENT_STREAMS: u16 = 32;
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

// According to the robot:
// This tells the sender "you can have up to 8 MB of unacknowledged data in flight." On a LAN with ~0.1ms RTT, you only need:
// bandwidth × RTT = 125 MB/s × 0.0001s = 12.5 KB
// Even with some headroom, 8-16 MB is more than enough for any LAN.
pub const QUIC_RECEIVE_WINDOW: u32 = 8 * 1024 * 1024;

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

/// Cumulative per-stage timing for small-file transfers, enabled via `TENSOU_PERF=1`.
#[derive(Default)]
pub struct PerfStage {
    pub nanos: std::sync::atomic::AtomicU64,
    pub files: std::sync::atomic::AtomicU64,
}

impl PerfStage {
    pub fn new() -> Self {
        Self {
            nanos: std::sync::atomic::AtomicU64::new(0),
            files: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn add(&self, start: std::time::Instant) {
        use std::sync::atomic::Ordering::Relaxed;
        self.nanos
            .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
        self.files.fetch_add(1, Relaxed);
    }

    pub fn report(&self, label: &str) {
        use std::sync::atomic::Ordering::Relaxed;
        let files = self.files.load(Relaxed);
        let secs = self.nanos.load(Relaxed) as f64 / 1e9;
        if files > 0 {
            eprintln!(
                "[perf] {label}: {files} files, cumulative {secs:.3}s ({:.0} files/s cumulative)",
                files as f64 / secs
            );
        }
    }
}

pub fn perf_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("TENSOU_PERF").is_ok_and(|v| v == "1"))
}

pub mod config;
pub mod crypto;
pub mod discovery;
pub mod disk;
pub mod net;
pub mod protocol;
pub mod util;
