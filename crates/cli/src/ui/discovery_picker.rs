use crate::ui::style::{CYAN, GREEN, RED, YELLOW, style_text};
use indicatif::{ProgressBar, ProgressStyle};
use std::net::SocketAddr;
use tensou_core::{
    config::Config,
    discovery::{self, DiscoveryEvent},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader as TokioBufReader},
    sync::mpsc,
};

pub async fn run(config: &Config) -> SocketAddr {
    let spinner = ProgressBar::new_spinner();
    spinner.set_style(
        ProgressStyle::default_spinner()
            .template("{spinner:.cyan} {msg}")
            .unwrap(),
    );
    spinner.set_message("Scanning for receivers on the local network...");
    spinner.enable_steady_tick(std::time::Duration::from_millis(80));

    let (tx, mut rx) = mpsc::channel::<DiscoveryEvent>(10);
    let config_clone = config.clone();

    tokio::spawn(async move {
        let _ = discovery::scan_for_receivers(tx, &config_clone.device_uuid).await;
    });

    let mut devices: Vec<(String, SocketAddr)> = Vec::new();
    let mut stdin = TokioBufReader::new(tokio::io::stdin()).lines();

    let selected_addr = loop {
        tokio::select! {
            Some(event) = rx.recv() => {
                if let DiscoveryEvent::DeviceFound(device) = event {
                    if devices.is_empty() {
                        spinner.finish_and_clear();
                        anstream::eprintln!(
                            "{}",
                            style_text(YELLOW, "Found receivers (type a number to connect):")
                        );
                        anstream::eprintln!();
                    }
                    devices.push((device.display_name.clone(), device.addr));
                    anstream::eprint!("  ");
                    anstream::eprint!("{}", style_text(GREEN, format!("[{}]", devices.len()).as_str()));
                    anstream::eprint!(" ");
                    anstream::eprint!("{}", style_text(CYAN, device.display_name.as_str()));
                    anstream::eprintln!(" ({})", device.addr);
                }
            }

            Ok(Some(line)) = stdin.next_line() => {
                let input = line.trim().to_string();

                if input.is_empty() {
                    continue;
                }

                if devices.is_empty() {
                    anstream::eprint!("  ");
                    anstream::eprintln!("{}", style_text(YELLOW, "No devices found yet, still scanning..."));
                    continue;
                }

                match input.parse::<usize>() {
                    Ok(index) if index > 0 && index <= devices.len() => {
                        break devices[index - 1].1;
                    }
                    Ok(_) => {
                        anstream::eprint!("  ");
                        anstream::eprintln!(
                            "{}",
                            style_text(
                                YELLOW,
                                format!(
                                    "Please enter a number between 1 and {}.",
                                    devices.len()
                                )
                                .as_str(),
                            )
                        );
                    }
                    Err(_) => {
                        anstream::eprint!("  ");
                        anstream::eprintln!(
                            "{}",
                            style_text(
                                RED,
                                "Invalid input. Enter a number to select a device.",
                            )
                        );
                    }
                }
            }
        }
    };

    spinner.finish_and_clear();

    selected_addr
}
