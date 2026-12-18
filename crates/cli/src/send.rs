use crate::ui::{
    discovery_picker, greet,
    progress::{self, create_transfer_pb},
};
use indicatif::ProgressBar;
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
use tensou_core::{net::Sender, protocol::TransferObserver};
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
            "Connection lost. Reconnecting (attempt {})...",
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

    greet::sender::prepare_connect(&display_name);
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
        None => discovery_picker::run(&config).await,
    };

    greet::sender::connecting(&selected_addr);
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
                    files_done: Arc::new(AtomicU64::new(0)),
                    files_total,
                }),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
            )
            .await
    });

    transfer_handle.await??;

    progress::display_sender_summary(files_total, total_bytes, start);

    Ok(())
}
