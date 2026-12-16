use crate::create_transfer_pb;
use indicatif::{ProgressBar, ProgressStyle};
use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
};
use tensou_core::{config::Config, net::SendType, util};
use tensou_core::{
    discovery::{self, DiscoveryEvent},
    net::Sender,
    protocol::TransferObserver,
};
use tokio::{
    io::{self, AsyncBufReadExt},
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct CliSendTransfer {
    pb: ProgressBar,
    job_name: String,
}

impl TransferObserver for CliSendTransfer {
    fn on_chunk_transferred(&self, _: Uuid, bytes: u64) {
        self.pb.inc(bytes);
    }

    fn on_reconnecting(&self, _transfer_uuid: Uuid, attempt: u32) {
        self.pb.set_message(format!(
            "⚠ Connection lost. Reconnecting (attempt {})...",
            attempt
        ));
    }

    fn on_reconnected(&self, _transfer_uuid: Uuid) {
        self.pb.set_message(format!("Sending: {}", self.job_name));
    }
}

pub async fn run(
    paths: Vec<PathBuf>,
    ip: Option<IpAddr>,
    port: u16,
    name: Option<String>,
    chunk_size: usize,
    streams: u16,
    receive_window: u32,
    stream_window: u32,
) -> anyhow::Result<()> {
    for path in &paths {
        if !path.exists() {
            anyhow::bail!("Path '{}' does not exist.", path.display());
        }
    }

    let mut config = Config::load_or_create();
    let mut sender_display_name = config.display_name.clone();

    config.transport_config.chunk_size = chunk_size;
    config.transport_config.max_concurrent_streams = streams;
    config.transport_config.quic_receive_window = receive_window;
    config.transport_config.quic_stream_receive_window = stream_window;

    if let Some(name) = &name {
        sender_display_name = name.clone();
    }
    let sender_info = tensou_core::protocol::SenderInfo {
        display_name: sender_display_name,
        device_uuid: config.device_uuid.clone(),
        os_type: config.os_type.clone(),
    };

    let display_name = util::generate_job_name(&paths);

    println!("Preparing to send: {display_name}");

    let selected_addr = match ip {
        Some(ip) => SocketAddr::new(ip, port),
        None => {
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

            let mut devices = Vec::new();
            let mut stdin = io::BufReader::new(io::stdin()).lines();

            let selected_addr = loop {
                tokio::select! {
                    Some(event) = rx.recv() => {
                        if let DiscoveryEvent::DeviceFound(device) = event {
                            if devices.is_empty() {
                                spinner.finish_and_clear();
                                println!("Found receivers (type a number to connect):\n");
                            }
                            devices.push(device.addr);
                            println!("  [{}] {} ({})", devices.len(), device.display_name, device.addr);
                        }
                    }

                    Ok(Some(line)) = stdin.next_line() => {
                        let input = line.trim().to_string();

                        if input.is_empty() {
                            continue;
                        }

                        if devices.is_empty() {
                            println!("  No devices found yet, still scanning...");
                            continue;
                        }

                        match input.parse::<usize>() {
                            Ok(index) if index > 0 && index <= devices.len() => {
                                break devices[index - 1];
                            }
                            Ok(_) => {
                                println!("  Please enter a number between 1 and {}.", devices.len());
                            }
                            Err(_) => {
                                println!("  Invalid input. Enter a number to select a device.");
                            }
                        }
                    }
                }
            };

            spinner.finish_and_clear();

            selected_addr
        }
    };

    println!("Connecting to {selected_addr}...");

    let cancel_token = CancellationToken::new();
    let cancel_clone = cancel_token.clone();

    tokio::spawn(async move {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to listen for Ctrl+C");
        cancel_clone.cancel();
    });

    let mut client = Sender::connect(
        selected_addr,
        SendType::Files(&paths),
        sender_info,
        cancel_token,
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    let total_bytes = client.get_total_bytes();
    let bytes_done = client.get_bytes_done();

    let pb = create_transfer_pb(total_bytes, &display_name, true);
    pb.set_position(bytes_done);

    let transfer_handle = tokio::spawn(async move {
        client
            .process_chunks(
                Arc::new(CliSendTransfer {
                    pb,
                    job_name: display_name.clone(),
                }),
                Arc::new(AtomicBool::new(false)),
            )
            .await
    });

    transfer_handle.await??;

    println!("\nTransfer complete!");

    Ok(())
}
