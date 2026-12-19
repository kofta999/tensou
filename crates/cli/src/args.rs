use clap::{Args, Subcommand, ValueEnum};
use std::{net::IpAddr, path::PathBuf};
use tensou_core::{SERVER_PORT, protocol::TransferMode};

#[derive(ValueEnum, Clone, Debug)]
pub enum Mode {
    /// Create uniquely-named copies (e.g. "file (1).txt"). Never overwrites.
    Unique,
    /// Overwrite existing files with the same name. Always re-transfers everything.
    Overwrite,
    /// Skip files whose size and mtime match. Overwrite files that differ.
    Sync,
}

impl From<Mode> for TransferMode {
    fn from(value: Mode) -> Self {
        match value {
            Mode::Unique => TransferMode::Unique,
            Mode::Overwrite => TransferMode::Overwrite,
            Mode::Sync => TransferMode::Sync,
        }
    }
}

#[derive(Args, Debug)]
pub struct TransferArgs {
    /// Override display name for this session
    #[arg(short, long)]
    pub name: Option<String>,

    /// Override chunk size in bytes. Power-user/benchmarking only.
    /// Defaults to the value in config.toml (built-in default: 4 MiB).
    #[arg(long, value_name = "BYTES")]
    pub chunk_size: Option<usize>,

    /// Max concurrent QUIC streams. Power-user/benchmarking only.
    /// Defaults to the value in config.toml (built-in default: 34).
    #[arg(long, value_name = "N")]
    pub streams: Option<u16>,

    /// QUIC connection receive window in bytes.
    /// Defaults to the value in config.toml (built-in default: 32 MiB).
    #[arg(long, value_name = "BYTES")]
    pub receive_window: Option<u32>,

    /// QUIC per-stream receive window in bytes.
    /// Defaults to the value in config.toml (built-in default: 5 MiB).
    #[arg(long, value_name = "BYTES")]
    pub stream_window: Option<u32>,
}

pub(crate) fn apply_transport_overrides(
    config: &mut tensou_core::config::Config,
    args: &TransferArgs,
) {
    if let Some(chunk_size) = args.chunk_size {
        config.transport_config.chunk_size = chunk_size;
    }
    if let Some(streams) = args.streams {
        config.transport_config.max_concurrent_streams = streams;
    }
    if let Some(receive_window) = args.receive_window {
        config.transport_config.quic_receive_window = receive_window;
    }
    if let Some(stream_window) = args.stream_window {
        config.transport_config.quic_stream_receive_window = stream_window;
    }
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Send a file or folder over the local network
    Send {
        /// The absolute or relative path to files/folders you want to send
        #[arg(required = true, num_args= 1..)]
        paths: Vec<PathBuf>,

        /// Custom IP address to send to directly
        #[arg(long)]
        ip: Option<IpAddr>,

        /// Custom port to associate with the IP
        #[arg(short, long, default_value_t = SERVER_PORT, requires = "ip")]
        port: u16,

        #[command(flatten)]
        transfer_args: TransferArgs,

        /// Increase logging verbosity (repeat for more: -v, -vv, -vvv)
        #[arg(short = 'v', long = "verbose", action = clap::ArgAction::Count)]
        verbose: u8,

        /// Write logs to a file instead of the default state-dir log
        #[arg(long)]
        log_file: Option<PathBuf>,
    },

    /// Listen for incoming file transfers
    Receive {
        /// Force the server to bind to a specific port
        #[arg(short, long, default_value_t = SERVER_PORT)]
        port: u16,

        /// Override the default save location
        #[arg(short, long)]
        output: Option<PathBuf>,

        /// Mode to handle file conflicts (unique, overwrite, sync)
        #[arg(long, value_enum)]
        mode: Option<Mode>,

        /// Accept all incoming transfers without prompting
        #[arg(short = 'y', long)]
        auto_accept: bool,

        #[command(flatten)]
        transfer_args: TransferArgs,

        /// Increase logging verbosity (repeat for more: -v, -vv, -vvv)
        #[arg(short = 'v', long = "verbose", action = clap::ArgAction::Count)]
        verbose: u8,

        /// Write logs to a file instead of the default state-dir log
        #[arg(long)]
        log_file: Option<PathBuf>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use tensou_core::config::Config;

    fn no_transfer_overrides() -> TransferArgs {
        TransferArgs {
            name: None,
            chunk_size: None,
            streams: None,
            receive_window: None,
            stream_window: None,
        }
    }

    #[test]
    fn apply_transport_overrides_leaves_config_unchanged_when_no_flags_are_set() {
        let mut config = Config::default();
        config.transport_config.chunk_size = 1234;
        config.transport_config.max_concurrent_streams = 7;
        config.transport_config.quic_receive_window = 5678;
        config.transport_config.quic_stream_receive_window = 90;

        apply_transport_overrides(&mut config, &no_transfer_overrides());

        assert_eq!(config.transport_config.chunk_size, 1234);
        assert_eq!(config.transport_config.max_concurrent_streams, 7);
        assert_eq!(config.transport_config.quic_receive_window, 5678);
        assert_eq!(config.transport_config.quic_stream_receive_window, 90);
    }

    #[test]
    fn apply_transport_overrides_updates_only_supplied_flags() {
        let mut config = Config::default();
        config.transport_config.chunk_size = 1234;
        config.transport_config.max_concurrent_streams = 7;
        config.transport_config.quic_receive_window = 5678;
        config.transport_config.quic_stream_receive_window = 90;

        let args = TransferArgs {
            chunk_size: Some(4096),
            receive_window: Some(8192),
            ..no_transfer_overrides()
        };
        apply_transport_overrides(&mut config, &args);

        assert_eq!(config.transport_config.chunk_size, 4096);
        assert_eq!(config.transport_config.max_concurrent_streams, 7);
        assert_eq!(config.transport_config.quic_receive_window, 8192);
        assert_eq!(config.transport_config.quic_stream_receive_window, 90);
    }
}
