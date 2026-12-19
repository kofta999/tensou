use clap::Parser;

use crate::{args::Commands, receive::ReceiveOptions, send::SendOptions};
mod args;
mod logging;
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
        }) => logging::init(*verbose, log_file.as_deref())?,
        None => logging::init(0, None)?,
    };

    match cli.command {
        Some(Commands::Send {
            paths,
            ip,
            port,
            transfer_args,
            ..
        }) => {
            send::run(SendOptions {
                paths,
                ip,
                port,
                transfer: transfer_args,
            })
            .await
        }
        Some(Commands::Receive {
            port,
            output,
            mode,
            auto_accept,
            transfer_args,
            ..
        }) => {
            receive::run(ReceiveOptions {
                port,
                output_path: output,
                mode: mode.map(Into::into),
                auto_accept,
                transfer: transfer_args,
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
