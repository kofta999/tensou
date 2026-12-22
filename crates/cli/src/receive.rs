use crate::args::{TransferArgs, apply_transport_overrides};
use crate::ui::{
    consent, greet,
    progress::{self, create_transfer_pb},
    style::{RED, style_text},
};
use async_trait::async_trait;
use indicatif::{MultiProgress, ProgressBar};
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tensou_core::{
    config::Config,
    net::ReceiverDaemon,
    protocol::{SenderInfo, TransferConsentHandler, TransferError, TransferMode, TransferObserver},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct ReceiveOptions {
    pub port: Option<u16>,
    pub output_path: Option<PathBuf>,
    pub mode: Option<TransferMode>,
    pub auto_accept: bool,
    pub transfer: TransferArgs,
}

struct ActiveReceive {
    job_name: String,
    pb: ProgressBar,
    files_total: u64,
    files_done: u64,
}

impl ActiveReceive {
    fn update_message(&self) {
        self.pb.set_message(format!(
            "Receiving: {} | files: {}/{}",
            self.job_name, self.files_done, self.files_total
        ));
    }
}

struct CliReceiveTransfer {
    multi_progress: MultiProgress,
    active: Mutex<HashMap<Uuid, ActiveReceive>>,
    files_completed: Arc<AtomicU64>,
    start: Instant,
}

impl ReceiveOptions {
    fn apply_transport(&self, config: &mut Config) {
        apply_transport_overrides(config, &self.transfer);
    }
}

impl CliReceiveTransfer {
    fn new() -> Self {
        Self {
            multi_progress: MultiProgress::new(),
            active: Mutex::new(HashMap::new()),
            files_completed: Arc::new(AtomicU64::new(0)),
            start: Instant::now(),
        }
    }
}

impl TransferObserver for CliReceiveTransfer {
    fn on_transfer_started(
        &self,
        transfer_id: Uuid,
        _peer: SocketAddr,
        total_bytes: u64,
        bytes_done: u64,
        job_name: &str,
        total_files: u64,
        files_done: u64,
        _cancel_token: CancellationToken,
    ) {
        // Only one active transfer bar at a time on the receiver. Clear any
        // leftover bars from aborted/reconnected attempts.
        let mut active = self.active.lock().unwrap();
        for (_id, entry) in active.drain() {
            entry.pb.finish_and_clear();
        }

        let pb = self.multi_progress.add(create_transfer_pb(total_bytes));
        let entry = ActiveReceive {
            job_name: job_name.to_string(),
            pb,
            files_total: total_files,
            files_done,
        };
        entry.update_message();
        entry.pb.set_position(bytes_done);
        active.insert(transfer_id, entry);
    }

    fn on_chunk_transferred(&self, transfer_id: Uuid, bytes: u64) {
        let active = self.active.lock().unwrap();
        if let Some(entry) = active.get(&transfer_id) {
            entry.pb.inc(bytes);
        }
    }

    fn on_file_complete(&self, transfer_id: Uuid, _file_name: &str) {
        self.files_completed.fetch_add(1, Ordering::Relaxed);
        // Update the active bar's message with new file count
        let mut active = self.active.lock().unwrap();
        if let Some(entry) = active.get_mut(&transfer_id) {
            entry.files_done += 1;
            entry.update_message();
        }
    }

    fn on_transfer_complete(&self, transfer_id: Uuid) {
        if let Some(entry) = self.active.lock().unwrap().remove(&transfer_id) {
            // finish_and_clear removes the bar entirely so it doesn't linger
            // and look like a duplicate bar next to the next transfer.
            entry.pb.finish_and_clear();
        }
    }

    fn on_transfer_paused(&self, transfer_id: Uuid) {
        if let Some(entry) = self.active.lock().unwrap().remove(&transfer_id) {
            entry.pb.finish_and_clear();
        }
    }

    fn on_transfer_failed(&self, transfer_id: Uuid, error: &TransferError) {
        if let Some(entry) = self.active.lock().unwrap().remove(&transfer_id) {
            entry.pb.finish_and_clear();
            anstream::println!("{}", style_text(RED, format!("Failed: {}", error)));
        }
    }
}

struct CliConsent {
    auto_accept: bool,
}

#[async_trait]
impl TransferConsentHandler for CliConsent {
    async fn request_consent(
        &self,
        peer: SocketAddr,
        sender_info: &SenderInfo,
        job_name: &str,
    ) -> bool {
        consent::display(self.auto_accept, sender_info, &peer, job_name).await
    }
}

pub async fn run(options: ReceiveOptions) -> anyhow::Result<()> {
    let cancel_token = CancellationToken::new();
    let cancel_clone = cancel_token.clone();

    tokio::spawn(async move {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to listen for Ctrl+C");
        cancel_clone.cancel();
    });

    let mut config = Config::load_or_create()?;

    if let Some(port) = options.port {
        config.listen_port = port;
    }

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), config.listen_port);
    options.apply_transport(&mut config);

    if let Some(path) = options.output_path {
        std::fs::create_dir_all(&path)?;
        config.target_dir = path.canonicalize()?;
    }

    if let Some(m) = options.mode {
        config.transfer_mode = m;
    }

    // CLI auto-accept must be opted into per invocation, even if config enables it.
    config.auto_accept = options.auto_accept;

    if let Some(name) = options.transfer.name {
        config.display_name = name;
    }

    tensou_core::init_transport(config.transport_config.clone());

    let target_path = config.target_dir.clone();
    let daemon = ReceiverDaemon::new(bind_addr, Arc::new(Mutex::new(config.clone())))?;

    let observer = CliReceiveTransfer::new();
    let files_completed = observer.files_completed.clone();
    let start = observer.start;

    greet::receiver::setup(
        config.auto_accept,
        &target_path.to_string_lossy(),
        daemon.local_addr()?.port(),
    );

    tracing::info!(
        port = config.listen_port,
        target_dir = ?target_path,
        auto_accept = config.auto_accept,
        "Receiver started"
    );

    let (_reload_tx, reload_rx) = tokio::sync::mpsc::channel::<()>(1);

    daemon
        .run(
            Arc::new(CliConsent {
                auto_accept: config.auto_accept,
            }),
            Arc::new(observer),
            cancel_token,
            reload_rx,
        )
        .await;

    let files_count = files_completed.load(Ordering::Relaxed);
    progress::display_receiver_summary(files_count, start);
    Ok(())
}
