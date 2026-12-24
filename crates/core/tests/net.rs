use async_trait::async_trait;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use tensou_core::config::Config;
use tensou_core::net::ReceiverDaemon;
use tensou_core::net::SendType;
use tensou_core::net::Sender;
use tensou_core::protocol::SenderInfo;
use tensou_core::protocol::TransferConsentHandler;
use tensou_core::protocol::TransferObserver;
use tensou_core::protocol::TransferState;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rand::Rng;
use tempfile::tempdir;
use tokio::time::Duration;

struct AutoAccept;

#[async_trait]
impl TransferConsentHandler for AutoAccept {
    async fn request_consent(
        &self,
        _peer: SocketAddr,
        _sender_info: &SenderInfo,
        _job_name: &str,
    ) -> bool {
        true
    }
}

struct AutoReject;

#[async_trait]
impl TransferConsentHandler for AutoReject {
    async fn request_consent(
        &self,
        _peer: SocketAddr,
        _sender_info: &SenderInfo,
        _job_name: &str,
    ) -> bool {
        false
    }
}

fn make_sender_info() -> SenderInfo {
    SenderInfo {
        display_name: "TestSender".to_string(),
        device_uuid: "test-uuid-123".to_string(),
        os_type: "linux".to_string(),
    }
}

struct TestObserver;
impl TransferObserver for TestObserver {}

struct SignalObserver {
    done_tx: tokio::sync::mpsc::UnboundedSender<TransferState>,
}
impl TransferObserver for SignalObserver {
    fn on_transfer_finished(&self, _transfer_id: Uuid, state: TransferState) {
        let _ = self.done_tx.send(state);
    }
}

async fn wait_for_receiver(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<TransferState>,
) -> anyhow::Result<()> {
    match tokio::time::timeout(Duration::from_secs(60), rx.recv())
        .await
        .map_err(|_| anyhow::anyhow!("Receiver did not finish within 60s"))?
        .ok_or_else(|| anyhow::anyhow!("Receiver signal channel closed"))?
    {
        TransferState::Completed => Ok(()),
        TransferState::Paused => anyhow::bail!("Receiver transfer paused"),
        TransferState::Errored(e) => anyhow::bail!("Receiver transfer failed: {e}"),
    }
}

fn set_modified(path: &std::path::Path, modified: std::time::SystemTime) -> anyhow::Result<()> {
    // Windows requires a handle with write-attribute access; opening read-only
    // makes SetFileTime fail with "Access is denied".
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_modified(modified)?;
    Ok(())
}

fn make_config(dest: &std::path::Path, overwrite: bool) -> Arc<Mutex<Config>> {
    let mode = if overwrite {
        tensou_core::protocol::TransferMode::Overwrite
    } else {
        tensou_core::protocol::TransferMode::Unique
    };
    Arc::new(Mutex::new(Config {
        target_dir: dest.to_path_buf(),
        transfer_mode: mode,
        ..Default::default()
    }))
}

async fn spawn_daemon(
    config: Arc<Mutex<Config>>,
    consent: Arc<dyn TransferConsentHandler>,
    observer: Arc<dyn TransferObserver>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let daemon =
        ReceiverDaemon::new_without_discovery("127.0.0.1:0".parse().unwrap(), config).unwrap();
    let addr = daemon.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (_tx, rx) = tokio::sync::mpsc::channel::<()>(1);
        daemon
            .run(consent, observer, CancellationToken::new(), rx)
            .await;
    });
    tokio::task::yield_now().await;
    (addr, handle)
}

/// Verifies a successful, byte-perfect single file transfer over the loopback network.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_full_network_transfer() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("source.bin");

    let mut buffer = vec![0u8; 10 * 1024 * 1024];
    rand::rng().fill_bytes(&mut buffer);
    std::fs::write(&source_path, &buffer)?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_path)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    assert!(file_diff::diff(
        source_path.to_str().unwrap(),
        dest_dir.path().join("source.bin").to_str().unwrap()
    ));

    server_handle.abort();
    Ok(())
}

/// Verifies unique file name generation when a naming collision occurs at the receiver destination.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_unique_naming_transfer() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path_1 = source_dir.path().join("source.bin");
    let source_path_2 = source_dir.path().join("source_different.bin");

    let mut buffer_1 = vec![0u8; 1024 * 1024];
    rand::rng().fill_bytes(&mut buffer_1);
    std::fs::write(&source_path_1, &buffer_1)?;

    let mut buffer_2 = vec![0u8; 1024 * 1024];
    rand::rng().fill_bytes(&mut buffer_2);
    std::fs::write(&source_path_2, &buffer_2)?;

    let source_dir_2 = tempdir()?;
    let source_path_2_named_same = source_dir_2.path().join("source.bin");
    std::fs::copy(&source_path_2, &source_path_2_named_same)?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), false),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client_1 = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_path_1)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client_1
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    let mut client_2 = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_path_2_named_same)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client_2
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    assert!(file_diff::diff(
        source_path_1.to_str().unwrap(),
        dest_dir.path().join("source.bin").to_str().unwrap()
    ));
    assert!(file_diff::diff(
        source_path_2_named_same.to_str().unwrap(),
        dest_dir.path().join("source (1).bin").to_str().unwrap()
    ));

    server_handle.abort();
    Ok(())
}

/// Verifies unique mode renames colliding small files instead of overwriting
/// existing destination files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_unique_mode_small_file_does_not_overwrite_existing() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("note.bin");
    let new_content = b"new small file content";
    std::fs::write(&source_path, new_content)?;

    let existing_path = dest_dir.path().join("note.bin");
    let old_content = b"existing destination content";
    std::fs::write(&existing_path, old_content)?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), false),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_path)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    assert_eq!(std::fs::read(&existing_path)?, old_content);
    let renamed_path = dest_dir.path().join("note (1).bin");
    assert_eq!(std::fs::read(&renamed_path)?, new_content);

    server_handle.abort();
    Ok(())
}

/// Verifies resumed Unique-mode transfers remember receiver-renamed small files
/// and do not resend files that already completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_pause_resume_unique_small_files_keep_renamed_path() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicBool as StdAtomicBool, AtomicU64, Ordering};

    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let job_name = "unique_small_resume";
    let job_dir = source_dir.path().join(job_name);
    std::fs::create_dir_all(&job_dir)?;
    // Exceeds the QUIC receive window so the sender cannot finish all small
    // files before the receiver reports its first persisted file.
    let file_size = 60 * 1024usize;
    let file_count = 600usize;
    for i in 0..file_count {
        std::fs::write(
            job_dir.join(format!("small_{i}.bin")),
            vec![0x61u8 + (i % 20) as u8; file_size],
        )?;
    }

    let existing_dir = dest_dir.path().join(job_name);
    std::fs::create_dir_all(&existing_dir)?;
    std::fs::write(existing_dir.join("original.txt"), b"keep me")?;

    let transfer_id = Uuid::new_v4();
    let cancel = CancellationToken::new();
    let is_paused = Arc::new(StdAtomicBool::new(false));
    let completed_files = Arc::new(AtomicU64::new(0));
    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();

    struct PauseOnReceiverFileComplete {
        cancel: CancellationToken,
        is_paused: Arc<StdAtomicBool>,
        paused: StdAtomicBool,
        completed_files: Arc<AtomicU64>,
        done_tx: tokio::sync::mpsc::UnboundedSender<TransferState>,
    }
    impl TransferObserver for PauseOnReceiverFileComplete {
        fn on_file_complete(&self, _id: Uuid, _path: &str) {
            self.completed_files.fetch_add(1, Ordering::Relaxed);
            if !self.paused.swap(true, Ordering::Relaxed) {
                self.is_paused.store(true, Ordering::Relaxed);
                self.cancel.cancel();
            }
        }
        fn on_transfer_finished(&self, _transfer_id: Uuid, state: TransferState) {
            let _ = self.done_tx.send(state);
        }
    }

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), false),
        Arc::new(AutoAccept),
        Arc::new(PauseOnReceiverFileComplete {
            cancel: cancel.clone(),
            is_paused: is_paused.clone(),
            paused: StdAtomicBool::new(false),
            completed_files: completed_files.clone(),
            done_tx,
        }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        cancel,
        transfer_id,
    )
    .await?
    .unwrap();
    assert_eq!(
        client
            .process_chunks(Arc::new(TestObserver {}), is_paused)
            .await?,
        TransferState::Paused
    );

    let paused_event = tokio::time::timeout(Duration::from_secs(60), done_rx.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("Receiver channel closed during pause"))?;
    assert_eq!(paused_event, TransferState::Paused);

    let first_completed = completed_files.load(Ordering::Relaxed);
    assert!(
        first_completed > 0,
        "receiver should persist at least one small file before pausing"
    );

    let mut resumed = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        CancellationToken::new(),
        transfer_id,
    )
    .await?
    .unwrap();
    let resumed_files = resumed.get_files_done();
    assert!(
        resumed_files >= first_completed,
        "renamed small files completed before pause should be skipped on resume          (completed on first attempt: {first_completed}, skipped on resume: {resumed_files})"
    );
    assert_eq!(
        resumed
            .process_chunks(
                Arc::new(TestObserver {}),
                Arc::new(StdAtomicBool::new(false)),
            )
            .await?,
        TransferState::Completed
    );
    wait_for_receiver(&mut done_rx).await?;

    assert_eq!(
        std::fs::read(existing_dir.join("original.txt"))?,
        b"keep me"
    );
    let received_job = dest_dir.path().join(format!("{job_name} (1)"));
    for i in 0..file_count {
        let dest = received_job.join(format!("small_{i}.bin"));
        assert_eq!(
            std::fs::read(&dest)?,
            vec![0x61u8 + (i % 20) as u8; file_size],
            "missing or wrong resumed small file {}",
            dest.display()
        );
    }

    server_handle.abort();
    Ok(())
}

/// Verifies that a transfer is rejected properly by the receiver consent handler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_transfer_rejected() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("file.bin");
    std::fs::write(&source_path, b"hello")?;

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoReject),
        Arc::new(TestObserver),
    )
    .await;

    let result = Sender::connect(
        addr,
        SendType::Files(&[source_path]),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await;

    assert!(result.is_err(), "Sender should receive a rejection error");
    assert!(result.unwrap_err().to_string().contains("rejected"));

    assert!(dest_dir.path().read_dir()?.next().is_none());

    server_handle.abort();
    Ok(())
}

/// Verifies a complete directory transfer containing nested subdirectories and files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_directory_transfer() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;

    let job_dir = source_dir.path().join("job");
    std::fs::create_dir_all(job_dir.join("nested"))?;
    std::fs::write(job_dir.join("a.txt"), b"file A contents")?;
    std::fs::write(job_dir.join("nested/b.txt"), b"file B in nested dir")?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    let received_job = dest_dir.path().join("job");

    assert!(file_diff::diff(
        job_dir.join("a.txt").to_str().unwrap(),
        received_job.join("a.txt").to_str().unwrap(),
    ));
    assert!(file_diff::diff(
        job_dir.join("nested/b.txt").to_str().unwrap(),
        received_job.join("nested/b.txt").to_str().unwrap(),
    ));

    assert!(
        !received_job.join(".tensou").exists(),
        ".tensou should be removed after success"
    );

    server_handle.abort();
    Ok(())
}

/// Verifies that sender-side cancellation mid-transfer keeps partial staging files intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sender_cancel_leaves_partial_files() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("big.bin");
    std::fs::write(&source_path, vec![0xBBu8; 20 * 1024 * 1024])?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    struct CancelAfterFirstChunk(CancellationToken);
    impl TransferObserver for CancelAfterFirstChunk {
        fn on_chunk_transferred(&self, _id: Uuid, _bytes: u64) {
            self.0.cancel();
        }
    }

    let cancel = CancellationToken::new();
    let mut client = Sender::connect(
        addr,
        SendType::Files(&[source_path]),
        make_sender_info(),
        cancel.clone(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    let _ = client
        .process_chunks(
            Arc::new(CancelAfterFirstChunk(cancel)),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(60), done_rx.recv()).await?;

    let staging_dir = dest_dir.path().join(".tensou");
    assert!(
        staging_dir.exists(),
        ".tensou should survive a cancelled transfer"
    );

    server_handle.abort();
    Ok(())
}

/// Verifies that receiver-side cancellation mid-transfer keeps partial staging files intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_receiver_cancel_leaves_partial_files() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("big.bin");
    std::fs::write(&source_path, vec![0xCCu8; 20 * 1024 * 1024])?;

    let parent_cancel = CancellationToken::new();
    let daemon = ReceiverDaemon::new_without_discovery(
        "127.0.0.1:0".parse()?,
        make_config(dest_dir.path(), true),
    )?;
    let addr = daemon.local_addr()?;
    let parent_cancel_clone = parent_cancel.clone();

    struct ReceiverCancelObserver {
        cancel: CancellationToken,
        done_tx: tokio::sync::mpsc::UnboundedSender<()>,
    }
    impl TransferObserver for ReceiverCancelObserver {
        fn on_chunk_transferred(&self, _id: Uuid, _bytes: u64) {
            self.cancel.cancel();
        }
        fn on_transfer_finished(&self, _transfer_id: Uuid, _state: TransferState) {
            let _ = self.done_tx.send(());
        }
    }

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let observer = Arc::new(ReceiverCancelObserver {
        cancel: parent_cancel.clone(),
        done_tx,
    });

    let server_handle = tokio::spawn(async move {
        let (_tx, rx) = tokio::sync::mpsc::channel::<()>(1);
        daemon
            .run(Arc::new(AutoAccept), observer, parent_cancel_clone, rx)
            .await;
    });
    tokio::task::yield_now().await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(&[source_path]),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    let _ = client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(60), done_rx.recv()).await?;

    let staging_dir = dest_dir.path().join(".tensou");
    assert!(
        staging_dir.exists(),
        ".tensou should survive receiver-side cancellation"
    );

    server_handle.abort();
    Ok(())
}

/// Measures the performance of transferring many small files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_many_small_files_performance() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_folder = source_dir.path().join("small_files");
    std::fs::create_dir(&source_folder)?;

    let num_files = 500;
    let file_size = 10 * 1024; // 10 KB
    let content = vec![0xEEu8; file_size];
    for i in 0..num_files {
        let file_path = source_folder.join(format!("file_{}.bin", i));
        std::fs::write(&file_path, &content)?;
    }

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(TestObserver),
    )
    .await;

    let start = std::time::Instant::now();
    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_folder)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    let elapsed = start.elapsed();

    let total_size = num_files * file_size;
    let speed_mb_s = (total_size as f64 / 1024.0 / 1024.0) / elapsed.as_secs_f64();
    eprintln!(
        "=== PERF RESULT: Transferred {} small files ({:.2} MB total) in {:.2?} ({:.2} MB/s) ===",
        num_files,
        total_size as f64 / 1024.0 / 1024.0,
        elapsed,
        speed_mb_s
    );

    // Verify some files are present and match
    for i in [0, num_files / 2, num_files - 1] {
        let src = source_folder.join(format!("file_{}.bin", i));
        let dst = dest_dir
            .path()
            .join("small_files")
            .join(format!("file_{}.bin", i));
        assert!(
            dst.exists(),
            "Destination file {} should exist",
            dst.display()
        );
        assert!(
            file_diff::diff(src.to_str().unwrap(), dst.to_str().unwrap()),
            "File diff should match"
        );
    }

    server_handle.abort();
    Ok(())
}

/// Verifies that a connection drop during transfer is automatically recovered
/// by the auto-reconnect logic and the file completes successfully.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_reconnect_resumes_after_connection_drop() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("drop_source.bin");

    // Make a 15MB file so we have plenty of chunks to ensure we drop mid-transfer
    let mut buffer = vec![0u8; 15 * 1024 * 1024];
    rand::rng().fill_bytes(&mut buffer);
    std::fs::write(&source_path, &buffer)?;

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(TestObserver),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_path)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    struct ReconnectTestObserver {
        conn: Mutex<Option<quinn::Connection>>,
        dropped: Mutex<bool>,
    }

    impl TransferObserver for ReconnectTestObserver {
        fn on_chunk_transferred(&self, _id: Uuid, _bytes: u64) {
            let mut dropped = self.dropped.lock().unwrap();
            if !*dropped && let Some(conn) = self.conn.lock().unwrap().take() {
                tracing::warn!("TEST: Simulating connection drop by closing connection...");
                conn.close(0u32.into(), b"SimulatedNetworkDrop");
                *dropped = true;
            }
        }
    }

    let observer = Arc::new(ReconnectTestObserver {
        conn: Mutex::new(Some(client.get_connection())),
        dropped: Mutex::new(false),
    });

    client
        .process_chunks(observer, Arc::new(AtomicBool::new(false)))
        .await?;

    let dest_path = dest_dir.path().join("drop_source.bin");
    assert!(dest_path.exists(), "Destination file should exist");
    assert!(
        file_diff::diff(source_path.to_str().unwrap(), dest_path.to_str().unwrap()),
        "File diff should match after reconnect resume"
    );

    server_handle.abort();
    Ok(())
}

/// Verifies that network transfer of small files preserves metadata, byte content, and modification times (mtime).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_small_files_mtime_and_integrity() -> anyhow::Result<()> {
    use std::time::{Duration, SystemTime};

    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_folder = source_dir.path().join("small_tree");
    let sub_folder = source_folder.join("nested");
    std::fs::create_dir_all(&sub_folder)?;

    let file1_path = source_folder.join("a.txt");
    let file2_path = sub_folder.join("b.bin");

    std::fs::write(&file1_path, b"small file A content")?;
    std::fs::write(&file2_path, vec![0xCA, 0xFE, 0xBA, 0xBE])?;

    let mtime1 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_650_000_000);
    let mtime2 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);

    set_modified(&file1_path, mtime1)?;
    set_modified(&file2_path, mtime2)?;

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(TestObserver),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_folder)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;

    let dest_f1 = dest_dir.path().join("small_tree/a.txt");
    let dest_f2 = dest_dir.path().join("small_tree/nested/b.bin");

    assert_eq!(std::fs::read(&dest_f1)?, b"small file A content");
    assert_eq!(std::fs::read(&dest_f2)?, vec![0xCA, 0xFE, 0xBA, 0xBE]);

    let recv_mtime1 = std::fs::metadata(&dest_f1)?.modified()?;
    let recv_mtime2 = std::fs::metadata(&dest_f2)?.modified()?;

    assert_eq!(
        recv_mtime1
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_secs(),
        1_650_000_000
    );
    assert_eq!(
        recv_mtime2
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_secs(),
        1_700_000_000
    );

    server_handle.abort();
    Ok(())
}

/// Regression test (P0): `Sender::flatten()` must key `remote_large_file_states` by `FileId`,
/// not Vec position, when small files precede large files in the manifest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_mixed_small_and_large_files_state_indexing() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;

    let small_path = source_dir.path().join("0_small.txt");
    let large1_path = source_dir.path().join("1_large.bin");
    let large2_path = source_dir.path().join("2_large.bin");

    std::fs::write(&small_path, b"tiny")?;
    std::fs::write(&large1_path, vec![0x11u8; 12 * 1024 * 1024])?;
    std::fs::write(&large2_path, vec![0x22u8; 8 * 1024 * 1024])?;

    // Pre-populate 2_large.bin in dest_dir with matching size & mtime so Sync skips it
    let dest_large2 = dest_dir.path().join("2_large.bin");
    std::fs::copy(&large2_path, &dest_large2)?;
    let src_mtime = std::fs::metadata(&large2_path)?.modified()?;
    set_modified(&dest_large2, src_mtime)?;

    let config = Arc::new(Mutex::new(Config {
        target_dir: dest_dir.path().to_path_buf(),
        transfer_mode: tensou_core::protocol::TransferMode::Sync,
        ..Default::default()
    }));

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        config,
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(&[small_path, large1_path.clone(), large2_path]),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    let dest_large1 = dest_dir.path().join("1_large.bin");
    assert!(
        dest_large1.exists(),
        "1_large.bin should be committed to destination"
    );
    assert!(
        file_diff::diff(large1_path.to_str().unwrap(), dest_large1.to_str().unwrap()),
        "1_large.bin content must match source"
    );

    server_handle.abort();
    Ok(())
}

/// Regression test (P0): Stale `.part`/`.state` files from an earlier transfer of a different
/// file with the same name must not silently corrupt a new transfer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stale_staging_does_not_corrupt_new_transfer() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;

    // Simulate a leftover partial transfer of an old 10MB file (0xAA)
    let staging_dir = dest_dir.path().join(".tensou");
    std::fs::create_dir_all(&staging_dir)?;
    std::fs::write(
        staging_dir.join("payload.bin.part"),
        vec![0xAAu8; 10 * 1024 * 1024],
    )?;
    std::fs::write(staging_dir.join("payload.bin.state"), [0b0000_0001u8])?;

    // Now send a completely different 10MB payload.bin (0xBB)
    let source_path = source_dir.path().join("payload.bin");
    std::fs::write(&source_path, vec![0xBBu8; 10 * 1024 * 1024])?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), false),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_path)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    let dest_path = dest_dir.path().join("payload.bin");
    assert!(
        dest_path.exists(),
        "payload.bin should exist at destination"
    );
    assert!(
        file_diff::diff(source_path.to_str().unwrap(), dest_path.to_str().unwrap()),
        "Received payload.bin must match new source (0xBB), not stale .part bytes (0xAA)"
    );

    server_handle.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_immediate_sync_completion_no_deadlock() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;

    let small_path = source_dir.path().join("small.txt");
    let large_path = source_dir.path().join("large.bin");
    std::fs::write(&small_path, b"already synced small")?;
    std::fs::write(&large_path, vec![0x55u8; 6 * 1024 * 1024])?;

    for (src, name) in [(&small_path, "small.txt"), (&large_path, "large.bin")] {
        let dst = dest_dir.path().join(name);
        std::fs::copy(src, &dst)?;
        let mtime = std::fs::metadata(src)?.modified()?;
        set_modified(&dst, mtime)?;
    }

    let config = Arc::new(Mutex::new(Config {
        target_dir: dest_dir.path().to_path_buf(),
        transfer_mode: tensou_core::protocol::TransferMode::Sync,
        ..Default::default()
    }));

    let (addr, server_handle) =
        spawn_daemon(config, Arc::new(AutoAccept), Arc::new(TestObserver)).await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(&[small_path.clone(), large_path.clone()]),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    tokio::time::timeout(
        Duration::from_secs(5),
        client.process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false))),
    )
    .await
    .map_err(|_| anyhow::anyhow!("Immediate Sync completion deadlocked (>5s)"))??;

    assert!(file_diff::diff(
        large_path.to_str().unwrap(),
        dest_dir.path().join("large.bin").to_str().unwrap()
    ));

    server_handle.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_aborted_connection_classified_as_connection_loss() -> anyhow::Result<()> {
    use tensou_core::protocol::TransferError;

    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("abort.bin");
    std::fs::write(&source_path, vec![0x77u8; 24 * 1024 * 1024])?;

    struct FailureCaptureObserver {
        tx: tokio::sync::mpsc::UnboundedSender<TransferState>,
    }
    impl TransferObserver for FailureCaptureObserver {
        fn on_transfer_finished(&self, _transfer_id: Uuid, state: TransferState) {
            let _ = self.tx.send(state);
        }
    }

    let (fail_tx, mut fail_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(FailureCaptureObserver { tx: fail_tx }),
    )
    .await;

    // Simulate a sudden abort deterministically after the first chunk is sent
    struct AbortAfterFirstChunk {
        conn: Mutex<Option<quinn::Connection>>,
        cancel: CancellationToken,
    }
    impl TransferObserver for AbortAfterFirstChunk {
        fn on_chunk_transferred(&self, _id: Uuid, _bytes: u64) {
            if let Some(conn) = self.conn.lock().unwrap().take() {
                conn.close(0u32.into(), b"SimulatedAbort");
                self.cancel.cancel();
            }
        }
    }

    let sender_cancel = CancellationToken::new();
    let mut client = Sender::connect(
        addr,
        SendType::Files(&[source_path]),
        make_sender_info(),
        sender_cancel.clone(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    let abort_observer = Arc::new(AbortAfterFirstChunk {
        conn: Mutex::new(Some(client.get_connection())),
        cancel: sender_cancel,
    });

    let _ = client
        .process_chunks(abort_observer, Arc::new(AtomicBool::new(true)))
        .await;

    let err = tokio::time::timeout(Duration::from_secs(60), fail_rx.recv())
        .await
        .map_err(|_| anyhow::anyhow!("Receiver did not report failure within 60s"))?
        .ok_or_else(|| anyhow::anyhow!("Failure channel closed"))?;

    assert_eq!(
        err,
        TransferState::Errored(TransferError::ConnectionLoss),
        "Aborted connection should be classified as ConnectionLoss, got: {:?}",
        err
    );

    server_handle.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_rapid_pause_resume_no_race() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let source_path = source_dir.path().join("pause_resume.bin");
    let mut buf = vec![0u8; 24 * 1024 * 1024];
    rand::rng().fill_bytes(&mut buf);
    std::fs::write(&source_path, &buf)?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    struct PauseAfterFirstChunk {
        cancel: CancellationToken,
        is_paused: Arc<AtomicBool>,
    }
    impl TransferObserver for PauseAfterFirstChunk {
        fn on_chunk_transferred(&self, _id: Uuid, _bytes: u64) {
            self.is_paused
                .store(true, std::sync::atomic::Ordering::Relaxed);
            self.cancel.cancel();
        }
    }

    let transfer_id = Uuid::new_v4();

    // Perform 5 rapid pause cycles, then let the 6th resume finish
    for cycle in 0..6 {
        let cancel = CancellationToken::new();
        let is_paused = Arc::new(AtomicBool::new(false));
        let mut client = Sender::connect(
            addr,
            SendType::Files(std::slice::from_ref(&source_path)),
            make_sender_info(),
            cancel.clone(),
            transfer_id,
        )
        .await?
        .unwrap();

        if cycle < 5 {
            let pause_obs = Arc::new(PauseAfterFirstChunk {
                cancel,
                is_paused: is_paused.clone(),
            });
            let _ = client.process_chunks(pause_obs, is_paused).await;
            let _ = tokio::time::timeout(Duration::from_secs(60), done_rx.recv()).await?;
        } else {
            client
                .process_chunks(Arc::new(TestObserver {}), is_paused)
                .await?;
            wait_for_receiver(&mut done_rx).await?;
        }
    }
    let dest_path = dest_dir.path().join("pause_resume.bin");
    assert!(dest_path.exists(), "Final file should exist after resume");
    assert!(
        file_diff::diff(source_path.to_str().unwrap(), dest_path.to_str().unwrap()),
        "File must be byte-perfect after rapid pause/resume cycles"
    );

    server_handle.abort();
    Ok(())
}

/// Verifies that pausing and resuming a multi-file folder transfer in Overwrite
/// mode continues from the persisted receiver state instead of restarting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_overwrite_pause_resume_folder_continues() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicBool as StdAtomicBool, AtomicU64, Ordering};

    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let job_dir = source_dir.path().join("resume_overwrite");
    std::fs::create_dir_all(&job_dir)?;

    for i in 0..40 {
        std::fs::write(job_dir.join(format!("small_{i}.bin")), vec![0x31u8; 4096])?;
    }
    // Keep more chunks than the sender's concurrency window so pausing at 6 MiB
    // deterministically leaves unsent work instead of having every chunk
    // already in flight.
    for i in 0..40 {
        std::fs::write(
            job_dir.join(format!("medium_{i}.bin")),
            vec![0x52u8; 256 * 1024],
        )?;
    }
    for i in 0..2 {
        let mut large = vec![0u8; 10 * 1024 * 1024];
        rand::rng().fill_bytes(&mut large);
        std::fs::write(job_dir.join(format!("large_{i}.bin")), &large)?;
    }

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let transfer_id = Uuid::new_v4();

    struct PauseAfterBytes {
        cancel: CancellationToken,
        is_paused: Arc<StdAtomicBool>,
        seen: AtomicU64,
        threshold: u64,
    }
    impl TransferObserver for PauseAfterBytes {
        fn on_chunk_transferred(&self, _id: Uuid, bytes: u64) {
            if self.seen.fetch_add(bytes, Ordering::Relaxed) + bytes >= self.threshold {
                self.is_paused.store(true, Ordering::Relaxed);
                self.cancel.cancel();
            }
        }
    }

    let cancel = CancellationToken::new();
    let is_paused = Arc::new(StdAtomicBool::new(false));
    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        cancel.clone(),
        transfer_id,
    )
    .await?
    .unwrap();
    let observer = Arc::new(PauseAfterBytes {
        cancel,
        is_paused: is_paused.clone(),
        seen: AtomicU64::new(0),
        threshold: 6 * 1024 * 1024,
    });
    let sender_state = client.process_chunks(observer, is_paused).await?;
    assert_eq!(
        sender_state,
        TransferState::Paused,
        "Sender should report Paused after draining in-flight chunks"
    );
    let paused_event = tokio::time::timeout(Duration::from_secs(60), done_rx.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("Receiver channel closed during pause"))?;
    assert_eq!(
        paused_event,
        TransferState::Paused,
        "Pausing should suspend with Paused, not cancel"
    );

    // Resume with the same transfer id; this is how the GUI resumes a paused transfer.
    let mut resumed = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        CancellationToken::new(),
        transfer_id,
    )
    .await?
    .unwrap();
    let resumed_bytes = resumed.get_bytes_done();
    let resumed_files = resumed.get_files_done();
    assert!(
        resumed_bytes > 0,
        "Resumed transfer should keep previously received bytes (got {resumed_bytes})"
    );
    assert!(
        resumed_files > 0,
        "Resumed transfer should keep previously completed files (got {resumed_files})"
    );
    assert!(
        resumed_bytes < resumed.get_total_bytes(),
        "Resumed transfer should not restart with all bytes already done"
    );

    let resumed_state = resumed
        .process_chunks(
            Arc::new(TestObserver {}),
            Arc::new(StdAtomicBool::new(false)),
        )
        .await?;
    assert_eq!(resumed_state, TransferState::Completed);
    wait_for_receiver(&mut done_rx).await?;

    let received_job = dest_dir.path().join("resume_overwrite");
    assert!(received_job.join("large_0.bin").exists());
    assert!(received_job.join("large_1.bin").exists());
    assert!(received_job.join("small_39.bin").exists());
    assert!(received_job.join("medium_39.bin").exists());

    server_handle.abort();
    Ok(())
}

/// Verifies that pausing during the small-file phase reports a resumable
/// connection loss instead of an "unexpected end of file" transfer failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_pause_during_small_file_stream_is_connection_loss() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicBool as StdAtomicBool, Ordering};

    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let job_dir = source_dir.path().join("small_pause");
    std::fs::create_dir_all(&job_dir)?;

    for i in 0..120 {
        std::fs::write(job_dir.join(format!("small_{i}.bin")), vec![0x7Au8; 4096])?;
    }

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    struct PauseAfterFirstFile {
        cancel: CancellationToken,
        is_paused: Arc<StdAtomicBool>,
        paused: StdAtomicBool,
    }
    impl TransferObserver for PauseAfterFirstFile {
        fn on_file_complete(&self, _id: Uuid, _path: &str) {
            if !self.paused.swap(true, Ordering::Relaxed) {
                self.is_paused.store(true, Ordering::Relaxed);
                self.cancel.cancel();
            }
        }
    }

    let cancel = CancellationToken::new();
    let is_paused = Arc::new(StdAtomicBool::new(false));
    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        cancel.clone(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    let observer = Arc::new(PauseAfterFirstFile {
        cancel,
        is_paused: is_paused.clone(),
        paused: StdAtomicBool::new(false),
    });
    let sender_state = client.process_chunks(observer, is_paused).await?;
    assert_eq!(sender_state, TransferState::Paused);

    let paused_event = tokio::time::timeout(Duration::from_secs(60), done_rx.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("Receiver channel closed during pause"))?;
    assert_eq!(
        paused_event,
        TransferState::Paused,
        "Pausing during small files should suspend with Paused"
    );

    server_handle.abort();
    Ok(())
}

/// Perf fixture for the small-file pipeline (Step 0 of the small-file fixes).
///
/// Env knobs:
/// - `TENSOU_PERF_SRC`: base dir for the source fixture (default: system temp)
/// - `TENSOU_PERF_DEST`: base dir for the destination (default: system temp)
/// - `TENSOU_PERF_FILES`: file count (default: 5000)
/// - `TENSOU_PERF_SIZE`: bytes per file (default: 128, mimics League's tiny cache files)
/// - `TENSOU_PERF_LAYOUT`: `one-dir` (default) or `many-dirs`
/// - `TENSOU_PERF=1`: enables per-stage timing reports from tensou-core
///
/// Run with: `cargo test -p tensou-core --test net perf_small_files -- --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn perf_small_files() -> anyhow::Result<()> {
    let num_files: usize = std::env::var("TENSOU_PERF_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5_000);
    let file_size: usize = std::env::var("TENSOU_PERF_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(128);
    let many_dirs = std::env::var("TENSOU_PERF_LAYOUT").is_ok_and(|v| v == "many-dirs");

    let src_base = std::env::var("TENSOU_PERF_SRC")
        .ok()
        .map(std::path::PathBuf::from);
    let dest_base = std::env::var("TENSOU_PERF_DEST")
        .ok()
        .map(std::path::PathBuf::from);
    let source_dir = match &src_base {
        Some(base) => tempfile::tempdir_in(base)?,
        None => tempdir()?,
    };
    let dest_dir = match &dest_base {
        Some(base) => tempfile::tempdir_in(base)?,
        None => tempdir()?,
    };

    let source_folder = source_dir.path().join("fixture");
    std::fs::create_dir(&source_folder)?;
    let content = vec![0xEEu8; file_size];
    for i in 0..num_files {
        let path = if many_dirs {
            let sub = source_folder.join(format!("sub_{:03}", i % 200));
            std::fs::create_dir_all(&sub)?;
            sub.join(format!("file_{i}.bin"))
        } else {
            source_folder.join(format!("file_{i}.bin"))
        };
        std::fs::write(&path, &content)?;
    }

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(TestObserver),
    )
    .await;

    let start = std::time::Instant::now();
    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_folder)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    let elapsed = start.elapsed();

    let received = dest_dir.path().join("fixture");
    let count = walkdir_count(&received);
    assert_eq!(count, num_files, "received file count mismatch");

    let total_bytes = num_files * file_size;
    eprintln!(
        "=== PERF files={} size={}B layout={} src={} dest={} elapsed={:.3?} ({:.0} files/s, {:.2} MB/s) ===",
        num_files,
        file_size,
        if many_dirs { "many-dirs" } else { "one-dir" },
        src_base
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "temp".into()),
        dest_base
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "temp".into()),
        elapsed,
        num_files as f64 / elapsed.as_secs_f64(),
        (total_bytes as f64 / 1024.0 / 1024.0) / elapsed.as_secs_f64(),
    );

    server_handle.abort();
    Ok(())
}

fn walkdir_count(dir: &std::path::Path) -> usize {
    let mut n = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        if let Ok(entries) = std::fs::read_dir(&d) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    stack.push(p);
                } else {
                    n += 1;
                }
            }
        }
    }
    n
}

// ==== E2: GUI-mimicking observer (suspect: per-file on_chunk_transferred flood) ====

enum GuiLikeEvent {
    ChunkTransferred { transfer_id: String, bytes: u64 },
}

/// Mirrors `crates/gui/src/state.rs` GuiObserver::on_chunk_transferred:
/// allocates a String and sends on an unbounded channel, per file.
struct GuiLikeObserver {
    tx: tokio::sync::mpsc::UnboundedSender<GuiLikeEvent>,
    sent: Arc<std::sync::atomic::AtomicU64>,
}

impl TransferObserver for GuiLikeObserver {
    fn on_chunk_transferred(&self, transfer_id: Uuid, bytes: u64) {
        self.sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _ = self.tx.send(GuiLikeEvent::ChunkTransferred {
            transfer_id: transfer_id.to_string(),
            bytes,
        });
    }
}

/// Mirrors the consumer in `crates/gui/src/background.rs::spawn_transfers`:
/// one event at a time via select!, locks both transfer vecs per event,
/// finds the transfer, accumulates bytes, flushes on a 33ms tick when dirty.
/// (No Slint rendering — that part is already throttled to ~30fps there.)
fn spawn_gui_like_consumer(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<GuiLikeEvent>,
) -> (
    tokio::task::JoinHandle<()>,
    Arc<std::sync::atomic::AtomicU64>,
    Arc<std::sync::atomic::AtomicU64>,
) {
    let processed = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let flushes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let processed_c = processed.clone();
    let flushes_c = flushes.clone();
    let handle = tokio::spawn(async move {
        let transfers: Arc<Mutex<Vec<(String, u64)>>> = Arc::new(Mutex::new(Vec::new()));
        let completed: Arc<Mutex<Vec<(String, u64)>>> = Arc::new(Mutex::new(Vec::new()));
        let mut interval = tokio::time::interval(Duration::from_millis(33));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut active_dirty = false;
        let mut completed_dirty = false;
        loop {
            tokio::select! {
                maybe_event = rx.recv() => {
                    let Some(event) = maybe_event else { break };
                    // Lock both vecs per event, like background.rs:107-108
                    let mut active = transfers.lock().unwrap();
                    let _completed = completed.lock().unwrap();
                    match event {
                        GuiLikeEvent::ChunkTransferred { transfer_id, bytes } => {
                            if let Some(t) = active.iter_mut().find(|x| x.0 == transfer_id) {
                                t.1 += bytes;
                            } else {
                                active.push((transfer_id, bytes));
                            }
                        }
                    }
                    drop(active);
                    drop(_completed);
                    processed_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    active_dirty = true;
                    completed_dirty = true;
                }
                _ = interval.tick() => {
                    if active_dirty || completed_dirty {
                        flushes_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        active_dirty = false;
                        completed_dirty = false;
                    }
                }
            }
        }
    });
    (handle, processed, flushes)
}

fn create_tiny_fixture(
    base: &std::path::Path,
    num_files: usize,
    file_size: usize,
    many_dirs: bool,
) -> anyhow::Result<std::path::PathBuf> {
    let source_folder = base.join("fixture");
    std::fs::create_dir(&source_folder)?;
    let content = vec![0xEEu8; file_size];
    for i in 0..num_files {
        let path = if many_dirs {
            let sub = source_folder.join(format!("sub_{:03}", i % 200));
            std::fs::create_dir_all(&sub)?;
            sub.join(format!("file_{i}.bin"))
        } else {
            source_folder.join(format!("file_{i}.bin"))
        };
        std::fs::write(&path, &content)?;
    }
    Ok(source_folder)
}

/// E2 A/B: same fixture/transfer as `perf_small_files`, but both sides use the
/// GUI-mimicking observer + event consumer. Compare wall + stage times vs the
/// no-op-observer `perf_small_files` run to convict or exonerate the observer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn perf_small_files_gui_observer() -> anyhow::Result<()> {
    let num_files: usize = std::env::var("TENSOU_PERF_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5_000);
    let file_size: usize = std::env::var("TENSOU_PERF_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(128);
    let many_dirs = std::env::var("TENSOU_PERF_LAYOUT").is_ok_and(|v| v == "many-dirs");
    let src_base = std::env::var("TENSOU_PERF_SRC")
        .ok()
        .map(std::path::PathBuf::from);
    let dest_base = std::env::var("TENSOU_PERF_DEST")
        .ok()
        .map(std::path::PathBuf::from);
    let source_dir = match &src_base {
        Some(base) => tempfile::tempdir_in(base)?,
        None => tempdir()?,
    };
    let dest_dir = match &dest_base {
        Some(base) => tempfile::tempdir_in(base)?,
        None => tempdir()?,
    };
    let source_folder = create_tiny_fixture(source_dir.path(), num_files, file_size, many_dirs)?;

    let sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<GuiLikeEvent>();
    let (consumer_handle, processed, flushes) = spawn_gui_like_consumer(rx);
    let receiver_observer: Arc<dyn TransferObserver> = Arc::new(GuiLikeObserver {
        tx: tx.clone(),
        sent: sent.clone(),
    });
    let sender_observer: Arc<dyn TransferObserver> = Arc::new(GuiLikeObserver {
        tx,
        sent: sent.clone(),
    });

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        receiver_observer,
    )
    .await;

    let start = std::time::Instant::now();
    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&source_folder)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();
    client
        .process_chunks(sender_observer, Arc::new(AtomicBool::new(false)))
        .await?;
    let elapsed = start.elapsed();

    // How far behind is the GUI-like consumer when the transfer ends?
    let sent_at_end = sent.load(std::sync::atomic::Ordering::Relaxed);
    let processed_at_end = processed.load(std::sync::atomic::Ordering::Relaxed);
    let drain_start = std::time::Instant::now();
    while processed.load(std::sync::atomic::Ordering::Relaxed) < sent_at_end
        && drain_start.elapsed() < Duration::from_secs(10)
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let drained = processed.load(std::sync::atomic::Ordering::Relaxed) >= sent_at_end;

    let received = dest_dir.path().join("fixture");
    assert_eq!(
        walkdir_count(&received),
        num_files,
        "received count mismatch"
    );

    eprintln!(
        "=== PERF-GUI files={} size={}B layout={} elapsed={:.3?} ({:.0} files/s) observer: sent={} processed_at_end={} backlog_at_end={} drained={} catchup={:.1?} flushes={} ===",
        num_files,
        file_size,
        if many_dirs { "many-dirs" } else { "one-dir" },
        elapsed,
        num_files as f64 / elapsed.as_secs_f64(),
        sent_at_end,
        processed_at_end,
        sent_at_end - processed_at_end,
        drained,
        drain_start.elapsed(),
        flushes.load(std::sync::atomic::Ordering::Relaxed),
    );

    server_handle.abort();
    consumer_handle.abort();
    Ok(())
}

/// Overlap test (a): 2,000 small files + multi-chunk large files transferred concurrently
/// over loopback must arrive byte-perfect with `.tensou` cleaned up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_mixed_overlap_byte_perfect() -> anyhow::Result<()> {
    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let job_dir = source_dir.path().join("mixed_job");
    std::fs::create_dir_all(job_dir.join("sub"))?;

    let small_count = 2_000usize;
    let small_payload = vec![0x42u8; 4096];
    for i in 0..small_count {
        std::fs::write(job_dir.join(format!("sub/s_{i}.bin")), &small_payload)?;
    }

    let mut large_a = vec![0u8; 12 * 1024 * 1024];
    let mut large_b = vec![0u8; 10 * 1024 * 1024];
    rand::rng().fill_bytes(&mut large_a);
    rand::rng().fill_bytes(&mut large_b);
    std::fs::write(job_dir.join("large_a.bin"), &large_a)?;
    std::fs::write(job_dir.join("large_b.bin"), &large_b)?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    let recv_job = dest_dir.path().join("mixed_job");
    assert!(!recv_job.join(".tensou").exists());
    assert!(file_diff::diff(
        job_dir.join("large_a.bin").to_str().unwrap(),
        recv_job.join("large_a.bin").to_str().unwrap(),
    ));
    assert!(file_diff::diff(
        job_dir.join("large_b.bin").to_str().unwrap(),
        recv_job.join("large_b.bin").to_str().unwrap(),
    ));
    for i in [0, 500, 1500, small_count - 1] {
        assert_eq!(
            std::fs::read(recv_job.join(format!("sub/s_{i}.bin")))?,
            small_payload
        );
    }

    server_handle.abort();
    Ok(())
}

/// Overlap test (b): Slow small-file disk writes on the receiver must not block
/// large-chunk streaming — large chunks must arrive before all small files finish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_overlap_slow_small_writer_does_not_block_large_phase() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tensou_core::SMALL_FILE_THRESHOLD;

    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let job_dir = source_dir.path().join("slow_small_job");
    std::fs::create_dir_all(&job_dir)?;

    let small_count = 400usize;
    let small_payload = vec![0x33u8; 4096];
    for i in 0..small_count {
        std::fs::write(job_dir.join(format!("s_{i}.bin")), &small_payload)?;
    }

    let mut large_buf = vec![0u8; 16 * 1024 * 1024];
    rand::rng().fill_bytes(&mut large_buf);
    std::fs::write(job_dir.join("big.bin"), &large_buf)?;

    struct SlowSmallObserver {
        small_done: AtomicUsize,
        large_before_all_small: AtomicBool,
        small_total: usize,
        done_tx: tokio::sync::mpsc::UnboundedSender<TransferState>,
    }
    impl TransferObserver for SlowSmallObserver {
        fn on_chunk_transferred(&self, _id: Uuid, bytes: u64) {
            if bytes <= SMALL_FILE_THRESHOLD {
                std::thread::sleep(Duration::from_millis(8));
                self.small_done.fetch_add(1, Ordering::Relaxed);
            } else if self.small_done.load(Ordering::Relaxed) < self.small_total {
                self.large_before_all_small.store(true, Ordering::Relaxed);
            }
        }
        fn on_transfer_finished(&self, _transfer_id: Uuid, state: TransferState) {
            let _ = self.done_tx.send(state);
        }
    }

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let observer = Arc::new(SlowSmallObserver {
        small_done: AtomicUsize::new(0),
        large_before_all_small: AtomicBool::new(false),
        small_total: small_count,
        done_tx,
    });

    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        observer.clone(),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    client
        .process_chunks(Arc::new(TestObserver {}), Arc::new(AtomicBool::new(false)))
        .await?;
    wait_for_receiver(&mut done_rx).await?;

    assert!(
        observer.large_before_all_small.load(Ordering::Relaxed),
        "Large chunks should arrive while small files are still writing"
    );
    assert!(file_diff::diff(
        job_dir.join("big.bin").to_str().unwrap(),
        dest_dir
            .path()
            .join("slow_small_job/big.bin")
            .to_str()
            .unwrap(),
    ));

    server_handle.abort();
    Ok(())
}

/// Overlap test (c): Dropping the connection mid-overlap must reconnect and resume
/// both small and large files byte-perfectly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_overlap_reconnect_mid_transfer_resumes_byte_perfect() -> anyhow::Result<()> {
    use tensou_core::SMALL_FILE_THRESHOLD;

    let source_dir = tempdir()?;
    let dest_dir = tempdir()?;
    let job_dir = source_dir.path().join("reconnect_overlap");
    std::fs::create_dir_all(&job_dir)?;

    let small_count = 500usize;
    let small_payload = vec![0x5Au8; 4096];
    for i in 0..small_count {
        std::fs::write(job_dir.join(format!("s_{i}.bin")), &small_payload)?;
    }

    let mut large_buf = vec![0u8; 16 * 1024 * 1024];
    rand::rng().fill_bytes(&mut large_buf);
    std::fs::write(job_dir.join("big.bin"), &large_buf)?;

    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (addr, server_handle) = spawn_daemon(
        make_config(dest_dir.path(), true),
        Arc::new(AutoAccept),
        Arc::new(SignalObserver { done_tx }),
    )
    .await;

    let mut client = Sender::connect(
        addr,
        SendType::Files(std::slice::from_ref(&job_dir)),
        make_sender_info(),
        CancellationToken::new(),
        Uuid::new_v4(),
    )
    .await?
    .unwrap();

    struct DropOnFirstLargeChunk {
        conn: Mutex<Option<quinn::Connection>>,
    }
    impl TransferObserver for DropOnFirstLargeChunk {
        fn on_chunk_transferred(&self, _id: Uuid, bytes: u64) {
            if bytes > SMALL_FILE_THRESHOLD
                && let Some(conn) = self.conn.lock().unwrap().take()
            {
                conn.close(0u32.into(), b"SimulatedOverlapDrop");
            }
        }
    }

    let drop_obs = Arc::new(DropOnFirstLargeChunk {
        conn: Mutex::new(Some(client.get_connection())),
    });

    client
        .process_chunks(drop_obs, Arc::new(AtomicBool::new(false)))
        .await?;

    // Drain the failure notification from the dropped connection, then wait for completion
    loop {
        match tokio::time::timeout(Duration::from_secs(15), done_rx.recv()).await? {
            Some(TransferState::Completed) => break,
            Some(_) => continue,
            None => anyhow::bail!("Receiver channel closed before completion"),
        }
    }

    let recv_job = dest_dir.path().join("reconnect_overlap");
    assert!(file_diff::diff(
        job_dir.join("big.bin").to_str().unwrap(),
        recv_job.join("big.bin").to_str().unwrap(),
    ));
    for i in [0, 250, small_count - 1] {
        assert_eq!(
            std::fs::read(recv_job.join(format!("s_{i}.bin")))?,
            small_payload
        );
    }

    server_handle.abort();
    Ok(())
}
