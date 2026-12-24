use crate::{
    FileId,
    disk::{ReceiveSession, SmallFilePayload, TransferStaging},
    net::error,
    protocol::{Metadata, TransferError, TransferObserver, TransferState, wire},
};
use std::{collections::HashMap, sync::Arc};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct Receiver {
    pub(super) connection: quinn::Connection,
    pub(super) total_size: u64,
    pub(super) total_full_size: u64,
    pub(super) job_name: String,
    pub(super) transfer_id: Uuid,
    pub(super) sessions: Arc<HashMap<FileId, Arc<ReceiveSession>>>,
    pub(super) small_files: Arc<HashMap<FileId, Metadata>>,
    pub(super) staging: Arc<TransferStaging>,
    pub(super) total_files: u64,
    pub(super) files_done: u64,
    pub(super) unique_mappings: HashMap<String, String>,
}

impl Receiver {
    async fn read_small_files_from_stream<R: tokio::io::AsyncRead + Unpin>(
        reader: &mut R,
        file_count: u64,
        small_files: &HashMap<FileId, Metadata>,
        tx: std::sync::mpsc::SyncSender<SmallFilePayload>,
        cancel_token: CancellationToken,
    ) -> anyhow::Result<()> {
        for _ in 0..file_count {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    return anyhow::Ok(());
                }

                res = async {
                    let (metadata, data) = wire::read_small_file(reader, small_files).await?;

                    if tx
                        .send(SmallFilePayload {
                            relative_path: metadata.relative_path,
                            modified: metadata.modified,
                            data,
                        })
                        .is_err()
                    {
                        anyhow::bail!("Disk writer worker disconnected prematurely");
                    }

                    anyhow::Ok(())
                } => res?
            }
        }

        // The sender keeps the small-file stream open until the whole transfer
        // finishes. A clean FIN means the large-file phase also completed;
        // a RESET delivers the sender's pause/cancel state.
        let mut trailing = [0u8; 1];
        if reader.read(&mut trailing).await? != 0 {
            anyhow::bail!("Unexpected data after end of small-files stream");
        }
        Ok(())
    }

    async fn process_small_files(
        mut recv: quinn::RecvStream,
        staging: Arc<TransferStaging>,
        small_files: Arc<HashMap<FileId, Metadata>>,
        transfer_id: Uuid,
        cancel_token: CancellationToken,
        observer: Arc<dyn TransferObserver>,
    ) -> anyhow::Result<()> {
        let file_count = recv.read_u64().await.map_err(|e| {
            let err = anyhow::Error::from(e);
            if error::is_interrupted_stream_error(&err) {
                let context = format!("Small-file stream interrupted: {err}");
                error::interrupted_stream_error(err, context)
            } else {
                err
            }
        })?;

        let tc = crate::transport();
        let mut reader =
            tokio::io::BufReader::with_capacity(tc.small_files_network_buffer_size, recv);

        let (tx, rx) =
            std::sync::mpsc::sync_channel::<SmallFilePayload>(tc.small_file_channel_capacity);

        let disk_handle = std::thread::spawn(move || {
            crate::disk::write_small_files_to_disk(rx, staging, observer, transfer_id)
        });

        let net_res = Self::read_small_files_from_stream(
            &mut reader,
            file_count,
            &small_files,
            tx.clone(),
            cancel_token,
        )
        .await
        .map_err(|e| {
            if error::is_interrupted_stream_error(&e) {
                let context = format!("Small-file stream interrupted: {e}");
                error::interrupted_stream_error(e, context)
            } else {
                e
            }
        });
        drop(tx);

        let disk_res = tokio::task::spawn_blocking(move || {
            disk_handle
                .join()
                .map_err(|_| anyhow::anyhow!("Disk writer thread panicked"))
        })
        .await??;

        disk_res?;
        net_res?;

        Ok(())
    }

    pub async fn process_chunks(
        self,
        cancel_token: CancellationToken,
        observer: &Arc<dyn TransferObserver>,
    ) -> anyhow::Result<()> {
        let small_recv = self.connection.accept_uni().await?;
        let staging = self.staging.clone();
        let small_files = self.small_files.clone();
        let connection = self.connection.clone();

        let small_fut = Self::process_small_files(
            small_recv,
            staging.clone(),
            small_files,
            self.transfer_id,
            cancel_token.clone(),
            observer.clone(),
        );
        let large_fut = self.process_large_files(cancel_token);
        // Wait for both halves to finish even when one fails. The large-file
        // future is responsible for flushing writer state to disk; cancelling it
        // early here would drop partially received large files and race with the
        // sender reconnecting to resume the transfer.
        let (small_res, large_res) = tokio::join!(small_fut, large_fut);
        small_res?;
        large_res?;

        tokio::task::spawn_blocking(move || {
            let _ = staging.cleanup();
        })
        .await?;

        connection.close(TransferState::Completed.to_code().into(), b"");

        Ok(())
    }

    async fn process_large_files(self, cancel_token: CancellationToken) -> anyhow::Result<()> {
        tracing::info!("Receiver: starting process_chunks");
        let mut join_set = tokio::task::JoinSet::new();
        let semaphore = Arc::new(tokio::sync::Semaphore::new(
            crate::transport().max_concurrent_streams.into(),
        ));

        tracing::debug!("Receiver: waiting to accept uni stream for chunk count");
        let mut recv = self.connection.accept_uni().await?;
        let buf = recv.read_to_end(64).await?;
        let chunk_count: usize = rmp_serde::from_slice(&buf)?;
        tracing::info!("Receiver: expects to receive {} chunks", chunk_count);

        let mut first_error: Option<anyhow::Error> = None;

        for _ in 0..chunk_count {
            let mut chunk_stream = match self.connection.accept_uni().await {
                Ok(stream) => stream,
                Err(e) => {
                    first_error = Some(e.into());
                    break;
                }
            };
            let sessions_clone = self.sessions.clone();
            let permit = match semaphore.clone().acquire_owned().await {
                Ok(p) => p,
                Err(e) => {
                    first_error = Some(e.into());
                    break;
                }
            };
            let cancel_clone = cancel_token.clone();

            join_set.spawn(async move {
                // To capture ownership and drop on task finish (to decrease semaphore count)
                let _permit = permit;

                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        return anyhow::Ok(());
                    }
                    res = async {
                        let (header, data_buf) = match wire::read_large_file(&mut chunk_stream).await
                        {
                            Ok(chunk) => chunk,
                            Err(e) if error::is_interrupted_stream_error(&e) => {
                                let context = format!("Chunk stream interrupted: {e}");
                                return Err(error::interrupted_stream_error(e, context));
                            }
                            Err(e) => return Err(e),
                        };
                        let session = sessions_clone
                            .get(&header.file_id)
                            .ok_or_else(|| anyhow::anyhow!("Invalid file_id from client"))?;

                        session.write_chunk(header, data_buf).await?;

                        anyhow::Ok(())
                    } => res?
                };

                anyhow::Ok(())
            });
        }

        // Handle Network errors
        while let Some(res) = join_set.join_next().await {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if !cancel_token.is_cancelled() {
                        tracing::error!("Chunk error: {e:?}");
                        if first_error.is_none() {
                            first_error = Some(e);
                        }
                    }
                }
                Err(e) => {
                    if !cancel_token.is_cancelled() {
                        tracing::error!("Task panic: {e:?}");
                        if first_error.is_none() {
                            first_error = Some(anyhow::anyhow!("chunk task panicked: {e}"));
                        }
                    }
                }
            }
        }

        let handles: Vec<_> = self
            .sessions
            .values()
            .filter_map(|s| s.writer_handle.lock().unwrap().take())
            .collect();

        // To close each tx associated with session
        drop(self.sessions);

        // Handle Disk errors
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if !cancel_token.is_cancelled() {
                        tracing::error!("Writer failed: {e:?}");
                        if first_error.is_none() {
                            first_error = Some(e);
                        }
                    }
                }
                Err(e) => {
                    if !cancel_token.is_cancelled() {
                        tracing::error!("Writer task panicked: {e:?}");
                        if first_error.is_none() {
                            first_error = Some(anyhow::anyhow!("writer task panicked: {e}"));
                        }
                    }
                }
            }
        }

        if cancel_token.is_cancelled() {
            return Err(anyhow::Error::new(TransferError::Cancelled));
        }

        if let Some(e) = first_error {
            return Err(e);
        }

        anyhow::Ok(())
    }
}
