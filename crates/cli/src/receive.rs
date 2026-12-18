use crate::create_transfer_pb;
use anstyle::{AnsiColor, Style};
use async_trait::async_trait;
use indicatif::{MultiProgress, ProgressBar};
use std::{
    collections::HashMap,
    io::Write,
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
    pub port: u16,
    pub output_path: Option<PathBuf>,
    pub mode: Option<TransferMode>,
    pub auto_accept: bool,
    pub name: Option<String>,
    pub chunk_size: usize,
    pub streams: u16,
    pub receive_window: u32,
    pub stream_window: u32,
}

fn style_text(style: Style, text: impl std::fmt::Display) -> String {
    format!("{}{}{}", style, text, style.render_reset())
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
            files_done: 0,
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

    fn on_transfer_failed(&self, transfer_id: Uuid, error: &TransferError) {
        if let Some(entry) = self.active.lock().unwrap().remove(&transfer_id) {
            entry.pb.finish_and_clear();
            let red = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Red)));
            anstream::println!("{}", style_text(red, format!("Failed: {}", error)));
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
        let green = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Green)));
        let cyan = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Cyan)));
        let yellow = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Yellow)));

        if self.auto_accept {
            tracing::info!(
                target: "tensou::cli",
                "Auto-accepting transfer from {} ({})",
                sender_info.display_name,
                peer
            );
            anstream::println!();
            anstream::print!("{}", style_text(green, "Incoming transfer from"));
            anstream::print!(" ");
            anstream::print!("{}", style_text(cyan, sender_info.display_name.as_str()));
            anstream::print!(" ({})", peer);
            anstream::print!(" ");
            anstream::println!("{}", style_text(yellow, "auto-accepting"));
            return true;
        }

        let job_name = job_name.to_string();
        let sender_info = sender_info.clone();
        let peer_str = peer.to_string();

        match tokio::task::spawn_blocking(move || {
            anstream::println!();
            anstream::print!("{}", style_text(green, "Incoming transfer from"));
            anstream::print!(" ");
            anstream::print!("{}", style_text(cyan, sender_info.display_name.as_str()));
            anstream::println!(" ({})", peer_str);
            anstream::stdout().flush()?;
            let prompt = format!(
                "{} {}?",
                style_text(green, "Accept"),
                style_text(cyan, format!("'{}'", job_name))
            );
            inquire::Confirm::new(&prompt).with_default(false).prompt()
        })
        .await
        {
            Ok(Ok(accepted)) => accepted,
            _ => false,
        }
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

    let mut config = Config::load_or_create();
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), options.port);
    let target_path = config.target_dir.clone();

    if let Some(path) = options.output_path {
        std::fs::create_dir_all(&path)?;
        config.target_dir = path.canonicalize()?;
    }

    if let Some(m) = options.mode {
        config.transfer_mode = m;
    }

    if let Some(name) = options.name {
        config.display_name = name;
    }

    config.transport_config.chunk_size = options.chunk_size;
    config.transport_config.max_concurrent_streams = options.streams;
    config.transport_config.quic_stream_receive_window = options.stream_window;
    config.transport_config.quic_receive_window = options.receive_window;

    let daemon = ReceiverDaemon::new(bind_addr, Arc::new(Mutex::new(config)))?;

    let observer = CliReceiveTransfer::new();
    let files_completed = observer.files_completed.clone();
    let start = observer.start;

    let green = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Green)));
    let cyan = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Cyan)));
    let yellow = Style::new().fg_color(Some(anstyle::Color::Ansi(AnsiColor::Yellow)));

    anstream::println!("{}", style_text(green, "Listening on port:"));
    anstream::print!(" ");
    anstream::println!(
        "{}",
        style_text(cyan, daemon.local_addr()?.port().to_string().as_str())
    );
    anstream::println!("{}", style_text(green, "Saving files to:"));
    anstream::print!(" ");
    anstream::println!(
        "{}",
        style_text(cyan, target_path.display().to_string().as_str())
    );
    if options.auto_accept {
        anstream::println!("{}", style_text(yellow, "Auto-accept:"));
        anstream::print!(" ");
        anstream::println!(
            "{}",
            style_text(cyan, "on (all incoming transfers will be accepted)")
        );
    }
    anstream::println!(
        "{}",
        style_text(yellow, "   Waiting for incoming transfers...")
    );
    anstream::println!();

    tracing::info!(
        target: "tensou::cli",
        port = options.port,
        target_dir = ?target_path,
        auto_accept = options.auto_accept,
        "Receiver started"
    );

    let (_reload_tx, reload_rx) = tokio::sync::mpsc::channel::<()>(1);

    daemon
        .run(
            Arc::new(CliConsent {
                auto_accept: options.auto_accept,
            }),
            Arc::new(observer),
            cancel_token,
            reload_rx,
        )
        .await;

    let elapsed = start.elapsed();
    let files_count = files_completed.load(Ordering::Relaxed);

    anstream::println!(
        "\n{} {} file(s) received in {:.1}s",
        style_text(green, "✓ Receiver session ended:"),
        style_text(cyan, files_count.to_string().as_str()),
        elapsed.as_secs_f64()
    );

    tracing::info!(
        target: "tensou::cli",
        files = files_count,
        duration_secs = elapsed.as_secs_f64(),
        "Receiver session ended"
    );

    Ok(())
}
