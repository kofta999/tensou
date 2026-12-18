use clap::Parser;
use tracing_subscriber::{filter::LevelFilter, prelude::*};

use crate::{
    args::{Commands, TransferArgs},
    receive::ReceiveOptions,
    send::SendOptions,
};
mod args;
mod receive;
mod send;
mod ui;

/// Tensou - fast, local file transfers.
#[derive(Parser)]
#[command(name = "Tensou")]
#[command(styles = ui::style::cli_styles())]
struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,
}

pub async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();

    let _log_guard = match &cli.command {
        Some(Commands::Send {
            verbose, log_file, ..
        })
        | Some(Commands::Receive {
            verbose, log_file, ..
        }) => init_tracing(*verbose, log_file.as_deref())?,
        None => init_tracing(0, None)?,
    };

    match cli.command {
        Some(Commands::Send {
            paths,
            ip,
            port,
            transfer_args:
                TransferArgs {
                    name,
                    chunk_size,
                    stream_window,
                    streams,
                    receive_window,
                },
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
            transfer_args:
                TransferArgs {
                    name,
                    chunk_size,
                    stream_window,
                    streams,
                    receive_window,
                },
            ..
        }) => {
            receive::run(ReceiveOptions {
                port,
                output_path: output,
                mode: mode.map(Into::into),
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

fn init_tracing(
    verbose: u8,
    log_file: Option<&std::path::Path>,
) -> anyhow::Result<tracing_appender::non_blocking::WorkerGuard> {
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

    let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);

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

    Ok(guard)
}
