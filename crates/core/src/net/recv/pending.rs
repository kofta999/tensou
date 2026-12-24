use crate::{
    disk::ReceiveSession,
    net::recv::session::Receiver,
    protocol::{
        self, TransferError, TransferMode, TransferObserver, TransferPayload, TransferRequest,
        TransferState,
    },
};
use std::{collections::HashMap, path::Path, sync::Arc};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub enum AcceptResult {
    File(Receiver),
    Text,
}

pub(super) struct AcceptOptions {
    pub(super) mode: TransferMode,
    pub(super) is_resume: bool,
    pub(super) existing_unique_mappings: Option<HashMap<String, String>>,
}

pub(super) struct PendingTransfer {
    pub(super) connection: quinn::Connection,
    pub(super) send_stream: quinn::SendStream,
    pub(super) request: TransferRequest,
}

impl PendingTransfer {
    pub async fn read_request(connection: quinn::Connection) -> anyhow::Result<Self> {
        tracing::debug!(
            "Receiving handshake request from {}...",
            connection.remote_address()
        );
        let (send_stream, mut recv_stream) = connection.accept_bi().await?;

        let buf = recv_stream
            .read_to_end(crate::transport().max_request_size)
            .await?;
        let request: TransferRequest = rmp_serde::from_slice(&buf)?;

        Ok(Self {
            connection,
            request,
            send_stream,
        })
    }

    async fn is_space_available(remaining_size: u64, path: &Path) -> bool {
        let path_clone = path.to_path_buf();

        tokio::task::spawn_blocking(move || {
            // Resolve nearest existing ancestor if the destination directory doesn't exist yet
            let check_path = path_clone
                .ancestors()
                .find(|p| p.exists())
                .unwrap_or(&path_clone);
            // Fail open (if can't check then just gamble on space)
            let available_size = fs4::available_space(check_path).unwrap_or(u64::MAX);
            remaining_size <= available_size
        })
        .await
        .unwrap_or(true)
    }

    pub async fn accept(
        mut self,
        target_dir: &Path,
        observer: Arc<dyn TransferObserver>,
        transfer_id: Uuid,
        cancel_token: CancellationToken,
        options: AcceptOptions,
    ) -> anyhow::Result<AcceptResult> {
        let AcceptOptions {
            mode,
            is_resume,
            existing_unique_mappings,
        } = options;
        match self.request.payload {
            TransferPayload::Files(manifest) => {
                let job_name = manifest.job_name.clone();
                let total_files = (manifest.small_files.len() + manifest.large_files.len()) as u64;
                let small_sizes: Vec<u64> = manifest.small_files.iter().map(|f| f.size).collect();
                let small_full_size: u64 = small_sizes.iter().sum();

                let target_dir_clone = target_dir.to_path_buf();
                let parsed = tokio::task::spawn_blocking(move || {
                    protocol::manifest::parse(
                        manifest,
                        &target_dir_clone,
                        mode,
                        is_resume,
                        existing_unique_mappings,
                    )
                })
                .await??;
                let protocol::manifest::ParsedManifest {
                    instructions,
                    staging,
                    small_files_state,
                    small_files,
                    unique_mappings,
                } = parsed;

                staging.clone().prepare_destination(&instructions).await?;

                let small_remaining_size: u64 = small_sizes
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &sz)| {
                        (!small_files_state.0.get(i).is_some_and(|v| *v)).then_some(sz)
                    })
                    .sum();

                let (large_remaining_size, large_full_size, large_file_states) =
                    instructions.iter().fold(
                        (0, 0, HashMap::new()),
                        |(remaining, full, mut states), ins| {
                            states.insert(ins.metadata.file_id, &ins.state);
                            (
                                remaining + ins.remaining_bytes,
                                full + ins.metadata.size,
                                states,
                            )
                        },
                    );
                let total_remaining_size = large_remaining_size + small_remaining_size;
                let total_full_size = large_full_size + small_full_size;
                let small_files_done =
                    small_files_state.0.iter().filter(|done| **done).count() as u64;
                let large_files_done = instructions
                    .iter()
                    .filter(|instruction| instruction.state.0.all())
                    .count() as u64;
                let files_done = small_files_done + large_files_done;

                if !Self::is_space_available(total_remaining_size, target_dir).await {
                    let _ = staging.cleanup();
                    let _ = self.send_stream.write_u8(0).await;
                    let _ = self.send_stream.finish();
                    self.connection.close(
                        TransferState::Errored(TransferError::DiskFull)
                            .to_code()
                            .into(),
                        b"DiskFull",
                    );
                    return Err(TransferError::DiskFull.into());
                }

                self.send_stream.write_u8(1).await?;

                let state_buf = rmp_serde::to_vec(&(large_file_states, small_files_state))?;

                self.send_stream.write_all(&state_buf).await?;
                self.send_stream.finish()?;

                let mut sessions = HashMap::new();

                for ins in instructions.into_iter() {
                    let file_id = ins.metadata.file_id;
                    let session = ReceiveSession::new(
                        ins,
                        transfer_id,
                        observer.clone(),
                        cancel_token.clone(),
                        staging.clone(),
                    );
                    sessions.insert(file_id, Arc::new(session));
                }

                Ok(AcceptResult::File(Receiver {
                    connection: self.connection,
                    total_size: total_remaining_size,
                    total_full_size,
                    job_name,
                    transfer_id,
                    sessions: Arc::new(sessions),
                    small_files: Arc::new(small_files),
                    staging: staging.clone(),
                    total_files,
                    files_done,
                    unique_mappings,
                }))
            }
            TransferPayload::Text(content) => {
                self.send_stream.write_u8(1).await?;
                self.send_stream.finish()?;
                observer.on_text_received(
                    self.connection.remote_address(),
                    self.request.sender.display_name,
                    content,
                );
                Ok(AcceptResult::Text)
            }
        }
    }

    pub async fn reject(mut self) -> anyhow::Result<()> {
        self.send_stream.write_u8(0).await?;
        self.send_stream.finish()?;
        self.connection.close(
            TransferState::Errored(TransferError::Rejected)
                .to_code()
                .into(),
            b"",
        );
        Ok(())
    }
}
