use clap::{Args, Subcommand, ValueEnum};
use std::{net::IpAddr, path::PathBuf};
use tensou_core::{SERVER_PORT, protocol::TransferMode, transport};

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
    #[arg(long, default_value_t = transport().chunk_size)]
    pub chunk_size: usize,

    /// Max concurrent QUIC streams. Power-user/benchmarking only.
    #[arg(long, default_value_t = transport().max_concurrent_streams)]
    pub streams: u16,

    /// QUIC connection receive window in bytes.
    #[arg(long, default_value_t = transport().quic_receive_window)]
    pub receive_window: u32,

    /// QUIC per-stream receive window in bytes.
    #[arg(long, default_value_t = transport().quic_stream_receive_window)]
    pub stream_window: u32,
}

pub(crate) fn apply_transport_overrides(
    config: &mut tensou_core::config::Config,
    chunk_size: usize,
    streams: u16,
    receive_window: u32,
    stream_window: u32,
) {
    config.transport_config.chunk_size = chunk_size;
    config.transport_config.max_concurrent_streams = streams;
    config.transport_config.quic_receive_window = receive_window;
    config.transport_config.quic_stream_receive_window = stream_window;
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
