use clap::{Parser, Subcommand};
use indicatif::{ProgressBar, ProgressStyle};
use std::{net::IpAddr, path::PathBuf};
use tensou_core::{SERVER_PORT, protocol::TransferMode, transport};

mod recieve;
mod send;

#[derive(Parser)]
#[command(name = "Tensou")]
struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,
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

        /// Override display name for this session
        #[arg(short, long)]
        name: Option<String>,

        /// Override chunk size in bytes. Power-user/benchmarking only.
        #[arg(long, default_value_t = transport().chunk_size)]
        chunk_size: usize,

        /// Max concurrent QUIC streams. Power-user/benchmarking only.
        #[arg(long, default_value_t = transport().max_concurrent_streams)]
        streams: u16,

        /// QUIC connection receive window in bytes.
        #[arg(long, default_value_t = transport().quic_receive_window)]
        receive_window: u32,

        /// QUIC per-stream receive window in bytes.
        #[arg(long, default_value_t = transport().quic_stream_receive_window)]
        stream_window: u32,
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
        #[arg(long, value_parser = ["unique", "overwrite", "sync"])]
        mode: Option<String>,

        /// Accept all incoming transfers without prompting
        #[arg(short = 'y', long)]
        auto_accept: bool,

        /// Override display name for this session
        #[arg(short, long)]
        name: Option<String>,

        /// Override chunk size in bytes. Power-user/benchmarking only.
        #[arg(long, default_value_t = transport().chunk_size)]
        chunk_size: usize,

        /// Max concurrent QUIC streams. Power-user/benchmarking only.
        #[arg(long, default_value_t = transport().max_concurrent_streams)]
        streams: u16,

        /// QUIC connection receive window in bytes.
        #[arg(long, default_value_t = transport().quic_receive_window)]
        receive_window: u32,

        /// QUIC per-stream receive window in bytes.
        #[arg(long, default_value_t = transport().quic_stream_receive_window)]
        stream_window: u32,
    },
}

pub async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Some(Commands::Send {
            paths,
            ip,
            port,
            name,
            chunk_size,
            streams,
            receive_window,
            stream_window,
        }) => {
            send::run(
                paths,
                ip,
                port,
                name,
                chunk_size,
                streams,
                receive_window,
                stream_window,
            )
            .await
        }
        Some(Commands::Receive {
            port,
            output,
            mode,
            auto_accept,
            name,
            chunk_size,
            streams,
            receive_window,
            stream_window,
        }) => {
            let transfer_mode = mode.map(|s| match s.as_str() {
                "unique" => TransferMode::Unique,
                "overwrite" => TransferMode::Overwrite,
                "sync" => TransferMode::Sync,
                _ => unreachable!(),
            });
            recieve::run(
                port,
                output,
                transfer_mode,
                auto_accept,
                name,
                chunk_size,
                streams,
                receive_window,
                stream_window,
            )
            .await
        }
        None => {
            #[cfg(feature = "gui")]
            {
                tensou_gui::run()
            }
            #[cfg(not(feature = "gui"))]
            {
                anyhow::bail!("GUI not available in this build; use `tensou --help`")
            }
        }
    }
}

fn create_transfer_pb(total_bytes: u64, name: &str, is_sender: bool) -> ProgressBar {
    let pb = ProgressBar::new(total_bytes);

    let style = ProgressStyle::default_bar()
        .template(
            "{spinner:.green} {msg}\n{bytes:>10} / {total_bytes:10} [{bar:40.cyan/blue}] {percent}% {bytes_per_sec} | {eta}"
        )
        .unwrap()
        .progress_chars("━╾─");

    pb.set_style(style);

    let label = if is_sender { "Sending" } else { "Receiving" };
    if !name.is_empty() {
        pb.set_message(format!("{label}: {name}"));
    }

    pb
}
