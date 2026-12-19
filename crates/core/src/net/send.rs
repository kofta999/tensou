use crate::{
    ChunkIndex, FileId,
    disk::{SendSession, SmallFileSendTask},
    net::{classify_transfer_error, connection_manager::ConnectionManager},
    protocol::{
        self, Manifest, Metadata, SenderInfo, State, TransferError, TransferObserver,
        TransferPayload, TransferRequest,
    },
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug)]
pub struct Sender {
    connection_manager: ConnectionManager,
    sessions: HashMap<FileId, Arc<SendSession>>,
    small_files_paths: HashMap<FileId, PathBuf>,
    remote_large_file_states: HashMap<FileId, State>,
    remote_small_files_state: State,
    is_small_files_done: bool,
    request: TransferRequest,
    pub transfer_id: Uuid,
    pub cancel_token: CancellationToken,
}

#[derive(Debug)]
pub enum SendType<'a> {
    Files(&'a [PathBuf]),
    Text(String),
}

impl Sender {
    pub async fn connect(
        server_addr: SocketAddr,
        send_type: SendType<'_>,
        sender_info: SenderInfo,
        cancel_token: CancellationToken,
        transfer_id: uuid::Uuid,
    ) -> anyhow::Result<Option<Self>> {
        tracing::info!("Preparing transfer manifest for: {:?}", send_type);

        let (request, sessions, small_files_paths) = match send_type {
            SendType::Files(paths) => {
                let res = protocol::manifest::build(paths)?;
                (
                    TransferRequest {
                        transfer_id,
                        payload: TransferPayload::Files(res.0),
                        sender: sender_info,
                    },
                    Some(res.1),
                    Some(res.2),
                )
            }
            SendType::Text(content) => (
                TransferRequest {
                    transfer_id,
                    payload: TransferPayload::Text(content),
                    sender: sender_info,
                },
                None,
                None,
            ),
        };

        let connection_manager = ConnectionManager::connect(server_addr).await?;
        let (mut send, mut recv) = connection_manager.open_bi().await?;
        let buf = rmp_serde::to_vec(&request)?;

        tracing::debug!("Sending manifest metadata...");
        send.write_all(&buf).await?;
        send.finish()?;

        tracing::debug!("Waiting for transfer consent response...");
        let is_accepted = match recv.read_u8().await {
            Ok(val) => val,
            Err(e) => {
                if let Some(quinn::ConnectionError::ApplicationClosed(app_close)) =
                    connection_manager.connection.close_reason()
                {
                    let reason = String::from_utf8_lossy(&app_close.reason);
                    tracing::warn!("Transfer request rejected by remote: {}", reason);
                    anyhow::bail!("The receiver rejected your transfer request: {}", reason);
                }
                return Err(e.into());
            }
        };

        if is_accepted == 0 {
            tracing::warn!("Transfer request rejected by remote user.");
            anyhow::bail!("The receiver rejected your transfer request.");
        }

        let Some(sessions) = sessions else {
            return Ok(None);
        };

        let Some(small_files_paths) = small_files_paths else {
            return Ok(None);
        };

        tracing::info!("Transfer accepted. Reading remote states...");
        let buf = recv
            .read_to_end(crate::transport().max_request_size)
            .await?;
        let (remote_large_file_states, remote_small_files_state): (HashMap<FileId, State>, State) =
            rmp_serde::from_slice(&buf)?;
        tracing::debug!("Successfully loaded remote transfer state.");

        Ok(Some(Self {
            connection_manager,
            sessions,
            small_files_paths,
            remote_large_file_states,
            remote_small_files_state,
            is_small_files_done: false,
            request,
            cancel_token,
            transfer_id,
        }))
    }

    pub fn get_remaining_bytes(&self) -> u64 {
        let mut total = 0;
        for (file_id, chunk_idx) in self.flatten() {
            if let Some(session) = self.sessions.get(&file_id) {
                total += session.get_chunk_size(chunk_idx);
            }
        }
        if !self.is_small_files_done
            && let TransferPayload::Files(Manifest { small_files, .. }) = &self.request.payload
        {
            total += small_files
                .iter()
                .enumerate()
                .filter_map(|(i, f)| {
                    (!self.remote_small_files_state.0.get(i).is_some_and(|v| *v)).then_some(f.size)
                })
                .sum::<u64>();
        }
        total
    }

    pub fn get_total_bytes(&self) -> u64 {
        let large_bytes: u64 = self.sessions.values().map(|s| s.get_metadata().size).sum();
        let small_bytes: u64 =
            if let TransferPayload::Files(Manifest { small_files, .. }) = &self.request.payload {
                small_files.iter().map(|f| f.size).sum()
            } else {
                0
            };
        large_bytes + small_bytes
    }

    pub fn get_file_count(&self) -> u64 {
        let large_count = self.sessions.len() as u64;
        let small_count =
            if let TransferPayload::Files(Manifest { small_files, .. }) = &self.request.payload {
                small_files.len() as u64
            } else {
                0
            };
        large_count + small_count
    }

    pub fn get_bytes_done(&self) -> u64 {
        self.get_total_bytes()
            .saturating_sub(self.get_remaining_bytes())
    }

    pub fn get_connection(&self) -> quinn::Connection {
        self.connection_manager.connection()
    }

    pub fn close_with_error(&self, err: &protocol::TransferError) {
        self.connection_manager.close_with(err.to_code(), b"");
    }

    pub fn close_successfully(&self) {
        self.connection_manager.close_with(0, b"");
    }

    /// Outer loop: stream chunks, reconnect on connection loss, re-derive remaining work.
    pub async fn process_chunks(
        &mut self,
        observer: Arc<dyn TransferObserver>,
        is_paused: Arc<AtomicBool>,
    ) -> anyhow::Result<()> {
        tracing::info!("Sender: starting process_chunks loop");
        loop {
            tracing::info!("Sender: starting concurrent small + large transfer");
            let small_done = Arc::new(AtomicBool::new(false));
            let res: anyhow::Result<()> = async {
                let small_stream = self.open_small_stream().await?;
                let task_list = self.flatten();
                tracing::info!(
                    "Sender: flatten() returned {} chunks to transfer",
                    task_list.len()
                );

                let small_done_c = small_done.clone();
                let cancel_token = self.cancel_token.clone();
                let transfer_id = self.transfer_id;
                let observer_c = observer.clone();

                let small_fut = async move {
                    if let Some((stream, targets)) = small_stream {
                        Self::stream_small_files_on(
                            stream,
                            targets,
                            cancel_token,
                            transfer_id,
                            observer_c,
                        )
                        .await?;
                    }
                    small_done_c.store(true, std::sync::atomic::Ordering::Relaxed);
                    anyhow::Ok(())
                };

                let large_fut = self.stream_chunks(task_list, &observer);
                tokio::try_join!(small_fut, large_fut)?;
                Ok(())
            }
            .await;

            if small_done.load(std::sync::atomic::Ordering::Relaxed) {
                self.is_small_files_done = true;
            }

            match res {
                Ok(()) => {
                    tracing::info!("Sender: stream_chunks completed successfully, breaking loop");
                    break;
                }
                Err(e) if self.cancel_token.is_cancelled() => {
                    let err = if is_paused.load(std::sync::atomic::Ordering::Relaxed) {
                        tracing::info!("Sender: transfer paused (connection loss)");
                        protocol::TransferError::ConnectionLoss
                    } else {
                        tracing::info!("Sender: transfer cancelled");
                        protocol::TransferError::Cancelled
                    };
                    self.close_with_error(&err);
                    return Err(e);
                }
                Err(e) if matches!(classify_transfer_error(&e), TransferError::ConnectionLoss) => {
                    tracing::warn!(
                        "Sender: connection error encountered: {:?}. Attempting reconnect...",
                        e
                    );
                    self.reconnect_and_resync(&observer).await?;
                }
                Err(e) => {
                    tracing::error!("Sender: fatal error in stream_chunks: {:?}", e);
                    return Err(e);
                }
            }
        }

        tracing::info!("Sender: closing connection gracefully");
        self.connection_manager.close_gracefully().await;
        tracing::info!("Sender: process_chunks finished successfully");
        Ok(())
    }

    async fn open_small_stream(
        &self,
    ) -> anyhow::Result<Option<(quinn::SendStream, Vec<(Metadata, PathBuf)>)>> {
        let TransferPayload::Files(Manifest { small_files, .. }) = &self.request.payload else {
            return Ok(None);
        };

        let files_to_send: Vec<&Metadata> = if self.is_small_files_done {
            Vec::new()
        } else {
            small_files
                .iter()
                .enumerate()
                .filter_map(|(i, f)| (!self.remote_small_files_state.0[i]).then_some(f))
                .collect()
        };

        let mut sender = self.connection_manager.open_uni().await?;
        sender.write_u64(files_to_send.len() as u64).await?;

        let small_files_paths = self.small_files_paths.clone();
        let targets: Vec<(Metadata, PathBuf)> = files_to_send
            .into_iter()
            .map(|f| {
                let path = small_files_paths
                    .get(&f.file_id)
                    .expect("Small FileId must be there")
                    .clone();
                (f.clone(), path)
            })
            .collect();

        Ok(Some((sender, targets)))
    }

    async fn stream_small_files_on(
        mut sender: quinn::SendStream,
        targets: Vec<(Metadata, PathBuf)>,
        cancel_token: CancellationToken,
        transfer_id: Uuid,
        observer: Arc<dyn TransferObserver>,
    ) -> anyhow::Result<()> {
        let (tx, rx) = tokio::sync::mpsc::channel::<anyhow::Result<SmallFileSendTask>>(
            crate::transport().small_file_channel_capacity,
        );
        crate::disk::spawn_parallel_small_file_readers(targets, cancel_token, tx);

        Self::write_small_files_to_stream(&mut sender, rx, &observer, transfer_id).await?;

        Ok(())
    }

    /// Inner dispatch: sends chunk count header, then slides a fixed-size JoinSet window.
    async fn stream_chunks(
        &self,
        tasks: Vec<(FileId, ChunkIndex)>,
        observer: &Arc<dyn TransferObserver>,
    ) -> anyhow::Result<()> {
        // Tell receiver how many chunks to expect in this batch
        tracing::info!(
            "Sender: opening uni stream to send chunk count ({})",
            tasks.len()
        );
        let mut header = self.connection_manager.open_uni().await?;
        header.write_all(&rmp_serde::to_vec(&tasks.len())?).await?;
        header.finish()?;
        tracing::debug!("Sender: chunk count header sent successfully");

        let mut tasks = tasks.into_iter();
        let mut in_flight = JoinSet::new();

        // Fill initial window
        for _ in 0..crate::transport().max_concurrent_streams {
            if let Some((fid, cid)) = tasks.next() {
                self.spawn_chunk(&mut in_flight, fid, cid, observer);
            }
        }

        // Slide: as each completes, spawn its replacement
        while let Some(result) = in_flight.join_next().await {
            result??; // JoinError or chunk error → propagate
            if self.cancel_token.is_cancelled() {
                anyhow::bail!("Transfer cancelled or paused");
            }
            if let Some((fid, cid)) = tasks.next() {
                self.spawn_chunk(&mut in_flight, fid, cid, observer);
            }
        }

        Ok(())
    }

    /// Clones Arc'd/Copy data and spawns a single chunk send task.
    fn spawn_chunk(
        &self,
        join_set: &mut JoinSet<anyhow::Result<()>>,
        file_id: FileId,
        chunk_id: ChunkIndex,
        observer: &Arc<dyn TransferObserver>,
    ) {
        let conn = self.connection_manager.connection();
        let session = self.sessions[&file_id].clone();
        let observer = observer.clone();
        let transfer_id = self.transfer_id;
        let cancel = self.cancel_token.clone();

        join_set.spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => Ok(()),
                result = Self::send_chunk(&conn, &session, transfer_id, chunk_id, &observer) => result,
            }
        });
    }

    async fn send_chunk(
        conn: &quinn::Connection,
        session: &SendSession,
        transfer_id: Uuid,
        chunk_id: ChunkIndex,
        observer: &Arc<dyn TransferObserver>,
    ) -> anyhow::Result<()> {
        let mut stream = conn.open_uni().await?;
        let (header, buf) = session.get_chunk(chunk_id).await?;
        let buf_len = buf.len() as u64;

        let header_bytes = rmp_serde::to_vec(&header)?;
        stream.write_u32(header_bytes.len() as u32).await?;
        stream.write_all(&header_bytes).await?;
        stream.write_all(&buf).await?;
        stream.finish()?;

        observer.on_chunk_transferred(transfer_id, buf_len);
        Ok(())
    }

    /// Reconnect and re-handshake, getting fresh remote bitvec state.
    async fn reconnect_and_resync(
        &mut self,
        observer: &Arc<dyn TransferObserver>,
    ) -> anyhow::Result<()> {
        self.connection_manager
            .reconnect(self.transfer_id, observer.as_ref(), &self.cancel_token)
            .await?;
        (self.remote_large_file_states, self.remote_small_files_state) =
            self.resend_manifest().await?;
        Ok(())
    }

    /// Re-sends the stored TransferRequest (same UUID) and reads fresh bitvec from receiver.
    async fn resend_manifest(&self) -> anyhow::Result<(HashMap<FileId, State>, State)> {
        let (mut send, mut recv) = self.connection_manager.open_bi().await?;
        let buf = rmp_serde::to_vec(&self.request)?;
        send.write_all(&buf).await?;
        send.finish()?;

        // Read consent byte (receiver auto-accepts on UUID match)
        let accepted = recv.read_u8().await?;
        if accepted == 0 {
            anyhow::bail!("Receiver rejected reconnect");
        }

        let buf = recv
            .read_to_end(crate::transport().max_request_size)
            .await?;
        Ok(rmp_serde::from_slice(&buf)?)
    }

    fn flatten(&self) -> Vec<(FileId, ChunkIndex)> {
        let mut arr = Vec::new();

        for (file_id, session) in &self.sessions {
            for chunk_idx in 0..session.get_total_chunks() {
                if self
                    .remote_large_file_states
                    .get(file_id)
                    .and_then(|s| s.0.get(chunk_idx))
                    .is_some_and(|v| *v)
                {
                    continue;
                }

                arr.push((*file_id, chunk_idx as u64));
            }
        }

        arr
    }

    async fn write_small_files_to_stream(
        sender: &mut quinn::SendStream,
        mut rx: tokio::sync::mpsc::Receiver<anyhow::Result<SmallFileSendTask>>,
        observer: &Arc<dyn TransferObserver>,
        transfer_id: Uuid,
    ) -> anyhow::Result<()> {
        while let Some(res) = rx.recv().await {
            let task = res?;
            let file_name = task.metadata.relative_path.as_str();

            let path_bytes = task.metadata.relative_path.as_bytes();
            let total_size = std::mem::size_of::<u64>() * 3 + path_bytes.len() + task.data.len();

            let mut buf = Vec::<u8>::with_capacity(total_size);
            buf.extend_from_slice(&(task.metadata.relative_path.len() as u64).to_be_bytes());
            buf.extend_from_slice(path_bytes);
            buf.extend_from_slice(&task.metadata.modified.to_be_bytes());
            buf.extend_from_slice(&task.metadata.size.to_be_bytes());
            buf.extend_from_slice(&task.data);

            sender.write_all(&buf).await?;

            observer.on_file_complete(transfer_id, file_name);
            observer.on_chunk_transferred(transfer_id, task.metadata.size);
        }
        sender.finish()?;
        Ok(())
    }
}
