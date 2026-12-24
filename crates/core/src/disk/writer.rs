use crate::{
    STATE_HEADER_LEN,
    disk::TransferStaging,
    protocol::{
        ChunkHeader, ChunkPacket, ChunkPacketReceiver, ChunkPacketSender, JobInstruction, Metadata,
        State, TransferError, TransferObserver,
    },
};
use std::collections::HashSet;
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
    task,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct SmallFilePayload {
    pub relative_path: String,
    pub modified: u64,
    pub data: Vec<u8>,
}

fn write_one_small_file(
    payload: &SmallFilePayload,
    staging: &TransferStaging,
    created_dirs: &mut HashSet<std::path::PathBuf>,
    created_staging_dirs: &mut HashSet<std::path::PathBuf>,
) -> anyhow::Result<()> {
    let final_path = staging.final_path(&payload.relative_path);
    if let Some(parent) = final_path.parent()
        && !created_dirs.contains(parent)
    {
        staging.create_file_destination_dir(&payload.relative_path)?;
        created_dirs.insert(parent.to_path_buf());
    }

    let temp_path = staging.small_file_temp_path(&payload.relative_path);
    if let Some(parent) = temp_path.parent()
        && !created_staging_dirs.contains(parent)
    {
        std::fs::create_dir_all(parent)?;
        created_staging_dirs.insert(parent.to_path_buf());
    }

    {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)?;
        file.write_all(&payload.data)?;
        let _ = file.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(payload.modified));
    }
    std::fs::rename(&temp_path, &final_path)?;
    Ok(())
}

pub fn write_small_files_to_disk(
    rx: std::sync::mpsc::Receiver<SmallFilePayload>,
    staging: Arc<TransferStaging>,
    observer: Arc<dyn TransferObserver>,
    transfer_id: Uuid,
) -> anyhow::Result<()> {
    // Cache parent dirs already created so redundant create_dir_all syscalls
    // don't multiply filesystem/antivirus filter work across thousands of files.
    let mut created_dirs = HashSet::new();
    let mut created_staging_dirs = HashSet::new();

    while let Ok(payload) = rx.recv() {
        let file_name = payload.relative_path.as_str();
        let data_len = payload.data.len() as u64;
        write_one_small_file(
            &payload,
            &staging,
            &mut created_dirs,
            &mut created_staging_dirs,
        )?;
        observer.on_file_complete(transfer_id, file_name);
        observer.on_chunk_transferred(transfer_id, data_len);
    }

    Ok(())
}

struct ReceiveSessionInner {
    metadata: Metadata,
    state: Mutex<State>,
    staging: Arc<TransferStaging>,
    is_resumed: AtomicBool,
    file: tokio::sync::Mutex<Option<File>>,
    transfer_id: Uuid,
    observer: Arc<dyn TransferObserver>,
    cancel_token: CancellationToken,
}

impl ReceiveSessionInner {
    async fn run_writer_loop(&self, mut rx: ChunkPacketReceiver) -> anyhow::Result<()> {
        let mut chunks_since_save: u32 = 0;
        const SAVE_INTERVAL: u32 = 16;

        loop {
            tokio::select! {
                _ = self.cancel_token.cancelled() => {
                    if !self.is_complete() && self.is_resumed.load(Ordering::Relaxed) {
                        self.save_state().await?;
                    }
                    return Ok(());
                }

                maybe_packet = rx.recv() => {
                    match maybe_packet {
                        Some(packet) => {
                            let size = packet.bytes.len() as u64;

                            if !self.write_chunk_internal(&packet).await? {
                                anyhow::bail!("Chunk integrity check failed — retry the transfer");
                            } else {
                                chunks_since_save += 1;

                                self.observer
                                    .on_chunk_transferred(self.transfer_id, size);

                                if self.is_complete() {
                                    self.commit().await?;
                                    break;
                                }

                                if chunks_since_save >= SAVE_INTERVAL {
                                    self.save_state().await?;
                                    chunks_since_save = 0;
                                }
                            }
                        }
                        None => break,
                    }
                }
            }
        }

        if !self.is_complete() && chunks_since_save > 0 {
            self.save_state().await?;
        }

        Ok(())
    }

    async fn save_state(&self) -> anyhow::Result<()> {
        if self.metadata.size <= self.metadata.chunk_size {
            return Ok(());
        }

        // Persisted chunk bits must never outrun the partial file contents.
        if let Some(file) = self.file.lock().await.as_ref() {
            file.sync_all().await?;
        }

        let buf = {
            let state = self.state.lock().unwrap();
            let raw = state.0.as_raw_slice();
            let mut buf = Vec::with_capacity(STATE_HEADER_LEN + raw.len());
            buf.extend_from_slice(&self.metadata.size.to_le_bytes());
            buf.extend_from_slice(&self.metadata.modified.to_le_bytes());
            buf.extend_from_slice(raw);
            buf
        };

        let state_path = self.staging.state_path(&self.metadata.relative_path);
        let tmp_path = state_path.with_added_extension("tmp");

        tokio::fs::write(&tmp_path, &buf).await?;
        tokio::fs::rename(&tmp_path, &state_path).await?;
        Ok(())
    }

    async fn write_chunk_internal(&self, packet: &ChunkPacket) -> anyhow::Result<bool> {
        if packet.header.hash == ChunkHeader::hash_chunk(&packet.bytes) {
            let offset = packet.header.index * self.metadata.chunk_size;
            let part_path = self.staging.part_path(&self.metadata.relative_path);
            let final_path = self.staging.final_path(&self.metadata.relative_path);
            let is_small = self.metadata.size <= self.metadata.chunk_size;

            let write_path = if is_small { &final_path } else { &part_path };

            let mut file_guard = self.file.lock().await;

            if file_guard.is_none() {
                if is_small {
                    self.staging
                        .create_file_destination_dir(&self.metadata.relative_path)?;
                } else {
                    self.staging
                        .create_file_staging_dir(&self.metadata.relative_path)?;
                }
                let is_resumed = self.is_resumed.load(Ordering::Relaxed);

                let f = tokio::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(!is_resumed)
                    .open(write_path)
                    .await?;

                if !is_resumed {
                    if !is_small {
                        f.set_len(self.metadata.size).await?;
                    }
                    self.is_resumed.store(true, Ordering::Relaxed);
                }

                *file_guard = Some(f);
            }

            let file_fd = file_guard.as_mut().unwrap();

            file_fd.seek(std::io::SeekFrom::Start(offset)).await?;
            file_fd.write_all(&packet.bytes).await?;

            self.state
                .lock()
                .unwrap()
                .0
                .set(packet.header.index as usize, true);

            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn is_complete(&self) -> bool {
        self.state.lock().unwrap().0.all()
    }

    async fn commit(&self) -> anyhow::Result<()> {
        if let Some(f) = self.file.lock().await.take() {
            f.into_std().await.set_modified(
                SystemTime::UNIX_EPOCH + Duration::from_secs(self.metadata.modified),
            )?;
        }

        let state_path = self.staging.state_path(&self.metadata.relative_path);
        if state_path.exists() {
            std::fs::remove_file(state_path)?;
        }

        let is_small = self.metadata.size <= self.metadata.chunk_size;
        let final_path = self.staging.final_path(&self.metadata.relative_path);
        if !is_small {
            self.staging
                .create_file_destination_dir(&self.metadata.relative_path)?;

            let part_path = self.staging.part_path(&self.metadata.relative_path);
            tracing::debug!(
                "Renaming completed file from {:?} to {:?}",
                part_path,
                final_path
            );
            std::fs::rename(part_path, &final_path)?;
        } else {
            tracing::debug!(
                "File {:?} is small, already written to final path",
                final_path
            );
        }

        let file_name = self.metadata.relative_path.as_str();
        self.observer.on_file_complete(self.transfer_id, file_name);

        Ok(())
    }
}

pub struct ReceiveSession {
    tx: ChunkPacketSender,
    rx: Mutex<Option<ChunkPacketReceiver>>,
    inner: Arc<ReceiveSessionInner>,
    pub(crate) writer_handle: Mutex<Option<task::JoinHandle<anyhow::Result<()>>>>,
}

impl ReceiveSession {
    pub fn new(
        ins: JobInstruction,
        transfer_id: Uuid,
        observer: Arc<dyn TransferObserver>,
        cancel_token: CancellationToken,
        staging: Arc<TransferStaging>,
    ) -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel::<ChunkPacket>(
            crate::transport().max_concurrent_streams.into(),
        );
        let inner = Arc::new(ReceiveSessionInner {
            metadata: ins.metadata,
            state: Mutex::new(ins.state),
            staging,
            is_resumed: AtomicBool::new(ins.is_resumed),
            file: tokio::sync::Mutex::new(None),
            transfer_id,
            observer,
            cancel_token,
        });

        Self {
            tx,
            rx: Mutex::new(Some(rx)),
            inner,
            writer_handle: Mutex::new(None),
        }
    }

    pub async fn write_chunk(&self, header: ChunkHeader, bytes: Vec<u8>) -> anyhow::Result<()> {
        let expected_len = self
            .inner
            .metadata
            .expected_chunk_size(header.index)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid chunk index {} for {:?}",
                    header.index,
                    self.inner.metadata.relative_path
                )
            })?;
        let actual_len = bytes.len() as u64;
        if actual_len != expected_len {
            let err = anyhow::Error::new(TransferError::ConnectionLoss);
            return Err(err.context(format!(
                "Truncated chunk {} for {:?}: got {} bytes, expected {}",
                header.index, self.inner.metadata.relative_path, actual_len, expected_len
            )));
        }

        let maybe_rx = self.rx.lock().unwrap().take();
        if let Some(rx) = maybe_rx {
            let inner = self.inner.clone();
            let handle = tokio::spawn(async move { inner.run_writer_loop(rx).await });
            *self.writer_handle.lock().unwrap() = Some(handle);
        }

        if self.tx.send(ChunkPacket { header, bytes }).await.is_err() {
            return Ok(());
        }
        Ok(())
    }

    /// Wait for the background writing task to finish and commit.
    pub async fn join_writer(&self) -> anyhow::Result<()> {
        let handle = self.writer_handle.lock().unwrap().take();
        if let Some(h) = handle {
            h.await??;
        }
        Ok(())
    }
}
