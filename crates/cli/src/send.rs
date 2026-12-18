use crate::create_transfer_pb;
use anstyle::{AnsiColor, Style};
use indicatif::{ProgressBar, ProgressStyle};
use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tensou_core::{config::Config, net::SendType, util};
use tensou_core::{
    discovery::{self, DiscoveryEvent},
    net::Sender,
    protocol::TransferObserver,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader as TokioBufReader},
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct SendOptions {
    pub paths: Vec<PathBuf>,
    pub ip: Option<IpAddr>,
    pub port: u16,
    pub name: Option<String>,
    pub chunk_size: usize,
    pub streams: u16,
    pub receive_window: u32,
    pub stream_window: u32,
}

fn style_text(style: Style, text: &str) -> String {
    format!("{}{}{}", style, text, style.render_reset())
}

struct CliSendTransfer {
    pb: ProgressBar,
    job_name: String,
    bytes_done: Arc<AtomicU64>,
    files_done: Arc<AtomicU64>,
    files_total: u64,
}

impl TransferObserver for CliSendTransfer {
    fn on_chunk_transferred(&self, _: Uuid, bytes: u64) {
        self.pb.inc(bytes);
        self.bytes_done.fetch_add(bytes, Ordering::Relaxed);
    }

    fn on_file_complete(&self, _: Uuid, _file_name: &str) {
        self.files_done.fetch_add(1, Ordering::Relaxed);
        let done = self.files_done.load(Ordering::Relaxed);
        self.pb.set_message(format!(
            "Sending: {} | files: {}/{}",
            self.job_name, done, self.files_total
        ));
    }

    fn on_reconnecting(&self, _transfer_uuid: Uuid, attempt: u32) {
        self.pb.set_message(format!(
            "⚠ Connection lost. Reconnecting (attempt {})...",
            attempt
        ));
    }

    fn on_reconnected(&self, _transfer_uuid: Uuid) {
        let done = self.files_done.load(Ordering::Relaxed);
        self.pb.set_message(format!(
            "Sending: {} | files: {}/{}",
            self.job_name, done, self.files_total
        ));
    }
}

pub async fn run(options: SendOptions) -> anyhow::Result<()> {
    for path in &options.paths {
        if !path.exists() {
            anyhow::bail!("Path '{}' does not exist.", path.display());
        }
    }

    let mut config = Config::load_or_create();
    let mut sender_display_name = config.display_name.clone();

    config.transport_config.chunk_size = options.chunk_size;
    config.transport_config.max_concurrent_streams = options.streams;
    config.transport_config.quic_receive_window = options.receive_window;
    config.transport_config.quic_stream_receive_window = options.stream_window;

    if let Some(name) = &options.name {
        sender_display_name = name.clone();
    }
    let sender_info = tensou_core::protocol::SenderInfo {
        display_name: sender_display_name.clone(),
        device_uuid: config.device_uuid.clone(),
        os_type: config.os_type.clone(),
    };

    let display_name = util::generate_job_name(&options.paths);

    let start = Instant::now();

    let green = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Green)));
    let cyan = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Cyan)));
    let yellow = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Yellow)));
    let red = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Red)));

    anstream::println!("{}", style_text(green, "Preparing to send:"));
    anstream::print!(" ");
    anstream::println!("{}", style_text(cyan, display_name.as_str()));
    tracing::info!(target: "tensou::cli", "Preparing to send: {}", display_name);
    tracing::debug!(
        target: "tensou::cli",
        paths = ?options.paths,
        port = options.port,
        name = sender_display_name.as_str(),
        "Send session starting"
    );

    let selected_addr = match options.ip {
        Some(ip) => SocketAddr::new(ip, options.port),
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
                                    style_text(yellow, "Found receivers (type a number to connect):")
                                );
                                anstream::eprintln!();
                            }
                            devices.push((device.display_name.clone(), device.addr));
                            anstream::eprint!("  ");
                            anstream::eprint!("{}", style_text(green, format!("[{}]", devices.len()).as_str()));
                            anstream::eprint!(" ");
                            anstream::eprint!("{}", style_text(cyan, device.display_name.as_str()));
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
                            anstream::eprintln!("{}", style_text(yellow, "No devices found yet, still scanning..."));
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
                                        yellow,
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
                                        red,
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
    };

    anstream::println!("{}", style_text(green, "Connecting to:"));
    anstream::print!(" ");
    anstream::println!("{}", style_text(cyan, selected_addr.to_string().as_str()));
    tracing::info!(target: "tensou::cli", "Connecting to {}", selected_addr);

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
        SendType::Files(&options.paths),
        sender_info,
        cancel_token,
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    let total_bytes = client.get_total_bytes();
    let bytes_done = client.get_bytes_done();
    let files_total = client.get_file_count();

    let files_done = Arc::new(AtomicU64::new(0));

    let pb = create_transfer_pb(total_bytes);
    pb.set_position(bytes_done);
    pb.set_message(format!(
        "Sending: {} | files: 0/{}",
        display_name, files_total
    ));

    let transfer_handle = tokio::spawn(async move {
        client
            .process_chunks(
                Arc::new(CliSendTransfer {
                    pb,
                    job_name: display_name.clone(),
                    bytes_done: Arc::new(AtomicU64::new(bytes_done)),
                    files_done,
                    files_total,
                }),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
            )
            .await
    });

    transfer_handle.await??;

    let elapsed = start.elapsed();
    let avg_speed = if elapsed.as_secs_f64() > 0.0 {
        total_bytes as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };

    anstream::println!(
        "\n{} {} files / {} in {:.1}s ({:.1} MiB/s)",
        style_text(green, "✓ Transfer complete:"),
        style_text(cyan, files_total.to_string().as_str()),
        style_text(cyan, humansize(total_bytes).as_str()),
        elapsed.as_secs_f64(),
        avg_speed / 1024.0 / 1024.0
    );

    tracing::info!(
        target: "tensou::cli",
        files = files_total,
        bytes = total_bytes,
        duration_secs = elapsed.as_secs_f64(),
        avg_speed_mbps = avg_speed / 1024.0 / 1024.0,
        "Send session completed"
    );

    Ok(())
}

fn humansize(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut size = bytes as f64;
    let mut unit_idx = 0;
    while size >= 1024.0 && unit_idx < UNITS.len() - 1 {
        size /= 1024.0;
        unit_idx += 1;
    }
    format!("{:.2} {}", size, UNITS[unit_idx])
}
