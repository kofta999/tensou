use clap::{Parser, Subcommand, builder::Styles};
use indicatif::{ProgressBar, ProgressStyle};
use std::{net::IpAddr, path::PathBuf};
use tensou_core::{SERVER_PORT, protocol::TransferMode, transport};
use tracing_subscriber::{filter::LevelFilter, prelude::*};

use crate::{recieve::ReceiveOptions, send::SendOptions};
mod recieve;
mod send;

/// Tensou - fast, local file transfers.
#[derive(Parser)]
#[command(name = "Tensou")]
#[command(styles = cli_styles())]
struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,
}

fn cli_styles() -> Styles {
    Styles::styled()
        .header(
            anstyle::Style::new()
                .bold()
                .fg_color(Some(anstyle::Color::Ansi(anstyle::AnsiColor::Cyan))),
        )
        .literal(
            anstyle::Style::new().fg_color(Some(anstyle::Color::Ansi(anstyle::AnsiColor::Green))),
        )
        .placeholder(
            anstyle::Style::new().fg_color(Some(anstyle::Color::Ansi(anstyle::AnsiColor::Yellow))),
        )
        .error(
            anstyle::Style::new()
                .bold()
                .fg_color(Some(anstyle::Color::Ansi(anstyle::AnsiColor::Red))),
        )
        .valid(
            anstyle::Style::new().fg_color(Some(anstyle::Color::Ansi(anstyle::AnsiColor::Green))),
        )
        .invalid(
            anstyle::Style::new()
                .bold()
                .fg_color(Some(anstyle::Color::Ansi(anstyle::AnsiColor::Red))),
        )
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

        /// Increase logging verbosity (repeat for more: -v, -vv, -vvv)
        #[arg(short = 'v', long = "verbose", action = clap::ArgAction::Count)]
        verbose: u8,

        /// Write logs to a file instead of the default state-dir log
        #[arg(long)]
        log_file: Option<PathBuf>,
    },
}

pub async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match &cli.command {
        Some(Commands::Send {
            verbose, log_file, ..
        })
        | Some(Commands::Receive {
            verbose, log_file, ..
        }) => {
            init_tracing(*verbose, log_file.as_deref())?;
        }
        None => {
            init_tracing(0, None)?;
        }
    }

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
            ..
        }) => {
            send::run(SendOptions {
                paths,
                ip,
                port,
                name,
                chunk_size,
                streams,
                receive_window,
                stream_window,
            })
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
            ..
        }) => {
            let transfer_mode = mode.map(|s| match s.as_str() {
                "unique" => TransferMode::Unique,
                "overwrite" => TransferMode::Overwrite,
                "sync" => TransferMode::Sync,
                _ => unreachable!(),
            });
            recieve::run(ReceiveOptions {
                port,
                output_path: output,
                mode: transfer_mode,
                auto_accept,
                name,
                chunk_size,
                streams,
                receive_window,
                stream_window,
            })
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

fn init_tracing(verbose: u8, log_file: Option<&std::path::Path>) -> anyhow::Result<()> {
    let stderr_level = match verbose {
        0 => tracing::Level::WARN,
        1 => tracing::Level::INFO,
        2 => tracing::Level::DEBUG,
        _ => tracing::Level::TRACE,
    };

    let file_path = log_file.map(|p| p.to_path_buf()).unwrap_or_else(|| {
        dirs::data_dir()
            .unwrap_or_else(|| std::path::PathBuf::from("."))
            .join("tensou")
            .join("tensou.log")
    });

    if let Some(parent) = file_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }

    let file_appender = tracing_appender::rolling::never(
        file_path.parent().unwrap_or(std::path::Path::new(".")),
        file_path
            .file_name()
            .unwrap_or(std::ffi::OsStr::new("tensou.log")),
    );

    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);

    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(anstream::stderr)
        .with_ansi(true)
        .with_level(true)
        .with_target(false)
        .with_filter(LevelFilter::from_level(stderr_level));

    let file_layer = tracing_subscriber::fmt::layer()
        .with_writer(non_blocking)
        .with_ansi(false)
        .with_level(true)
        .with_target(true)
        .with_file(true)
        .with_line_number(true);

    tracing_subscriber::registry()
        .with(fmt_layer)
        .with(file_layer)
        .init();

    // Bridge core's `log!` calls into tracing so everything appears in the same
    // log file / stderr stream.
    let _ = tracing_log::LogTracer::init();

    Ok(())
}

fn create_transfer_pb(total_bytes: u64) -> ProgressBar {
    let pb = ProgressBar::new(total_bytes);

    let style = ProgressStyle::default_bar()
        .template(
            "{spinner:.green} {msg:.bold} [{bar:40.cyan/blue}] {binary_bytes} / {binary_total_bytes} ({percent}%) {binary_bytes_per_sec} | {eta}"
        )
        .unwrap()
        .progress_chars("━╾─");

    pb.set_style(style);

    pb
}
